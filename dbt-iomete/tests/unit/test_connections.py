import base64
import multiprocessing
import socket
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

from dbt.adapters.exceptions import FailedToConnectError
from dbt_common.dataclass_schema import ValidationError
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.iomete.connections import (
    HttpStatusError,
    IometeHttpClient,
    PyhiveConnectionWrapper,
    SparkConnectionManager,
    SparkCredentials,
)


def _credentials(**overrides):
    values = dict(
        host='127.0.0.1', port=1, https=False, dataplane='dp', lakehouse='lh',
        user='user1', token='abc123', schema='analytics',
    )
    values.update(overrides)
    return SparkCredentials(**values)


def _serve(test, server, handle):
    clients = []

    def serve():
        while True:
            try:
                client = server.accept()[0]
            except OSError:
                return
            clients.append(client)
            handle(client)

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()

    def stop():
        server.close()
        thread.join(1)
        for client in clients:
            client.close()

    test.addCleanup(stop)
    return server.getsockname()[1]


def _listener():
    server = socket.socket()
    server.bind(('127.0.0.1', 0))
    server.listen()
    return server


def _silent_server(test):
    return _serve(test, _listener(), lambda client: None)


def _closing_server(test, reply):
    def handle(client):
        client.recv(65536)
        client.sendall(reply)
        client.close()

    return _serve(test, _listener(), handle)


def _transport(test, url, request_timeout=5, fetch_timeout=5):
    transport = IometeHttpClient(url, request_timeout, fetch_timeout)
    test.addCleanup(lambda: transport.isOpen() and transport.close())
    return transport


def _http_server(test, status, body=b'error page'):
    requests = []

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            requests.append(self.path)
            self.rfile.read(int(self.headers['Content-Length']))
            self.send_response(status)
            self.send_header('Content-Length', str(len(body)))
            self.end_headers()
            self.wfile.write(body)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    thread = threading.Thread(target=server.serve_forever, daemon=True)
    thread.start()

    def stop():
        server.shutdown()
        server.server_close()
        thread.join(1)

    test.addCleanup(stop)
    return server.server_port, requests


class TestSparkCredentials(unittest.TestCase):

    def test_timeouts_default(self):
        creds = _credentials()
        self.assertEqual(creds.request_timeout, 120)
        self.assertEqual(creds.fetch_timeout, 3600)
        self.assertEqual(creds.connect_timeout, 120)

    def test_timeouts_reject_non_positive(self):
        for name in ('request_timeout', 'fetch_timeout'):
            with self.subTest(name=name), self.assertRaises(ValidationError):
                _credentials(**{name: 0})

    def test_lakehouse_url(self):
        self.assertEqual(
            _credentials(https=True, host='h', port=443).lakehouse_url,
            'https://h:443/data-plane/dp/lakehouse/lh',
        )
        self.assertEqual(
            _credentials(https=True, host='h', port=443, dataplane='').lakehouse_url,
            'https://h:443/lakehouse/lh',
        )


class TestIometeHttpClient(unittest.TestCase):

    def test_silent_server_times_out_with_request_timeout(self):
        transport = _transport(self, f"http://127.0.0.1:{_silent_server(self)}/x", request_timeout=0.2)
        transport.open()
        transport.write(b'payload')

        start = time.monotonic()
        with self.assertRaisesRegex(TimeoutError, r'request_timeout \(0.2s\)'):
            transport.flush()
        self.assertLess(time.monotonic() - start, 2)

    def test_non_200_raises_status_reason_and_body_excerpt(self):
        port, _ = _http_server(self, 502, b'<html>\n<b>Bad   Gateway</b>\n</html>' + b'x' * 5000)
        transport = _transport(self, f"http://127.0.0.1:{port}/x")
        transport.open()
        transport.write(b'payload')

        with self.assertRaises(HttpStatusError) as ctx:
            transport.flush()
        self.assertEqual(ctx.exception.status, 502)
        self.assertTrue(str(ctx.exception).startswith('HTTP 502 Bad Gateway: <html> <b>Bad Gateway</b> </html>xxx'))
        self.assertLess(len(str(ctx.exception)), 1100)

    def test_fetchall_uses_fetch_timeout_and_restores_request_timeout(self):
        transport = IometeHttpClient('https://h:443/x', 120, 3600)
        seen = []
        cursor = mock.Mock()
        cursor.fetchall.side_effect = lambda: seen.append(transport._timeout_name) or [(1,)]
        wrapper = PyhiveConnectionWrapper(mock.Mock(cursor=mock.Mock(return_value=cursor)), transport)
        wrapper.cursor()

        self.assertEqual(wrapper.fetchall(), [(1,)])
        self.assertEqual(seen, ['fetch_timeout'])
        self.assertEqual(transport._timeout_name, 'request_timeout')

        cursor.fetchall.side_effect = EOFError
        with self.assertRaises(EOFError):
            wrapper.fetchall()
        self.assertEqual(transport._timeout_name, 'request_timeout')


class TestPyhiveConnectionWrapperClose(unittest.TestCase):

    def test_close_is_best_effort_after_transport_errors(self):
        errors = [EOFError(), HttpStatusError(502, 'Bad Gateway', ''), TimeoutError('No reply')]
        for error in errors:
            with self.subTest(error=error):
                transport = mock.Mock()
                cursor = mock.Mock(close=mock.Mock(side_effect=error))
                handle = mock.Mock(cursor=mock.Mock(return_value=cursor), close=mock.Mock(side_effect=error))
                wrapper = PyhiveConnectionWrapper(handle, transport)
                wrapper.cursor()

                wrapper.close()

                handle.close.assert_called_once_with()
                transport.close.assert_called_once_with()


class TestOpen(unittest.TestCase):

    def test_open_passes_own_transport_with_auth_header(self):
        creds = _credentials(https=True, host='h', port=443)
        connection = mock.Mock(state='init', credentials=creds)

        with mock.patch('dbt.adapters.iomete.connections.hive.connect') as connect:
            SparkConnectionManager.open(connection)

        transport = connect.call_args.kwargs['thrift_transport']
        self.assertIsInstance(transport, IometeHttpClient)
        self.assertEqual((transport.host, transport.path), ('h', '/data-plane/dp/lakehouse/lh'))
        self.assertEqual(
            transport._THttpClient__custom_headers['Authorization'],
            'Basic ' + base64.b64encode(b'user1:abc123').decode(),
        )
        self.assertIs(connection.handle._transport, transport)

    def _open(self, port, **overrides):
        creds = _credentials(port=port, **overrides)
        with mock.patch('dbt.adapters.iomete.connections.time.sleep') as sleep:
            with self.assertRaises(FailedToConnectError) as ctx:
                SparkConnectionManager.open(mock.Mock(state='init', credentials=creds))
        return str(ctx.exception), sleep.call_count

    def test_open_http_errors(self):
        url = 'http://127.0.0.1:{}/data-plane/dp/lakehouse/lh'
        cases = [
            (401, r'Authentication failed for {} \(HTTP 401\)\. Check user and token', 1),
            (403, r'Authentication failed for {} \(HTTP 403\)\. Check user and token', 1),
            (404, r'Lakehouse not found at {} \(HTTP 404\)\. Check lakehouse and dataplane', 1),
            (500, r'Failed to connect to {}: HTTP 500 Internal Server Error: error page', 1),
            (502, r'Lakehouse at {} is not ready or unreachable \(HTTP 502\)', 3),
            (503, r'Lakehouse at {} is not ready or unreachable \(HTTP 503\)', 3),
            (504, r'Lakehouse at {} is not ready or unreachable \(HTTP 504\)', 3),
        ]
        for status, pattern, attempts in cases:
            with self.subTest(status=status):
                port, requests = _http_server(self, status)
                message, sleeps = self._open(port, connect_retries=2, retry_all=True)
                self.assertRegex(message, pattern.format(url.format(port)))
                self.assertEqual((len(requests), sleeps), (attempts, attempts - 1))

    def test_open_without_retries_fails_on_first_502(self):
        port, requests = _http_server(self, 502)
        message, sleeps = self._open(port)
        self.assertIn('is not ready or unreachable (HTTP 502)', message)
        self.assertEqual((len(requests), sleeps), (1, 0))

    def test_open_silent_server_is_retried_and_names_the_timeout(self):
        message, sleeps = self._open(_silent_server(self), connect_retries=1, request_timeout=1)
        self.assertIn('No response from http://127.0.0.1', message)
        self.assertIn('TimeoutError: No reply within request_timeout', message)
        self.assertEqual(sleeps, 1)

    def test_open_server_closing_mid_reply(self):
        replies = [
            b'',
            b'HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nabc',
        ]
        for reply in replies:
            with self.subTest(reply=reply):
                message, _ = self._open(_closing_server(self, reply))
                self.assertRegex(message, r'No response from http://127\.0\.0\.1:\d+/data-plane/dp/lakehouse/lh \(\w+')


class TestExceptionHandler(unittest.TestCase):

    def setUp(self):
        self.manager = SparkConnectionManager(
            mock.Mock(credentials=_credentials()), multiprocessing.get_context('spawn')
        )

    def _message(self, exc):
        with self.assertRaises(DbtRuntimeError) as ctx:
            with self.manager.exception_handler('select 1'):
                raise exc
        return ctx.exception.msg

    def test_transport_errors_report_lost_connection(self):
        cases = [
            (EOFError(), 'EOFError'),
            (TimeoutError('No reply within fetch_timeout (3600s)'), 'TimeoutError: No reply within fetch_timeout (3600s)'),
            (ConnectionResetError('reset'), 'ConnectionResetError: reset'),
            (HttpStatusError(502, 'Bad Gateway', 'nginx'), 'HttpStatusError: HTTP 502 Bad Gateway: nginx'),
        ]
        for exc, detail in cases:
            with self.subTest(exc=exc):
                self.assertEqual(
                    self._message(exc),
                    f"Lost connection to lakehouse lh while running a query ({detail}). "
                    "The driver may have restarted or run out of memory.",
                )

    def test_result_fetch_errors_report_lost_connection(self):
        for attribute in ('description', 'fetchall'):
            with self.subTest(attribute=attribute):
                cursor = mock.Mock(description=[('id', 'int')], fetchall=mock.Mock(return_value=[]))
                if attribute == 'description':
                    type(cursor).description = mock.PropertyMock(side_effect=EOFError)
                else:
                    cursor.fetchall.side_effect = EOFError
                with mock.patch.object(self.manager, 'add_query', return_value=(None, cursor)), \
                        mock.patch.object(self.manager, '_add_query_comment', side_effect=lambda sql: sql), \
                        self.assertRaises(DbtRuntimeError) as ctx:
                    self.manager.execute('select 1', fetch=True)
                self.assertEqual(
                    ctx.exception.msg,
                    "Lost connection to lakehouse lh while running a query (EOFError). "
                    "The driver may have restarted or run out of memory.",
                )

    def test_message_is_never_empty(self):
        self.assertEqual(self._message(ValueError()), 'ValueError')
        self.assertEqual(self._message(ValueError('')), 'ValueError')
        thrift_resp = mock.Mock(status=mock.Mock(errorMessage=None))
        self.assertEqual(self._message(ValueError(thrift_resp)), f'ValueError: {thrift_resp}')

    def test_thrift_error_message_is_kept(self):
        thrift_resp = mock.Mock(status=mock.Mock(errorMessage='Table not found'))
        self.assertEqual(self._message(ValueError(thrift_resp)), 'Table not found')
