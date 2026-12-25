import base64
import errno
import http.client
import multiprocessing
import os
import socket
import ssl
import subprocess
import tempfile
import threading
import time
import unittest
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest import mock

from dbt.adapters.exceptions import FailedToConnectError
from pyhive.exc import OperationalError
from TCLIService import TCLIService, ttypes
from thrift.protocol.TBinaryProtocol import TBinaryProtocol
from thrift.Thrift import TMessageType
from thrift.transport.TTransport import TMemoryBuffer
from urllib3.util import wait_for_read
from dbt_common.dataclass_schema import ValidationError
from dbt_common.exceptions import DbtRuntimeError

from dbt.adapters.iomete.connections import (
    HttpStatusError,
    IometeHttpClient,
    ReplyTimeoutError,
    PyhiveConnectionWrapper,
    SparkConnectionManager,
    SparkCredentials,
)


def _thrift_reply(name, result):
    buffer = TMemoryBuffer()
    protocol = TBinaryProtocol(buffer)
    protocol.writeMessageBegin(name, TMessageType.REPLY, 0)
    result.write(protocol)
    protocol.writeMessageEnd()
    return buffer.getvalue()


HANDLE_ID = ttypes.THandleIdentifier(guid=b'g' * 16, secret=b's' * 16)
SUCCESS = ttypes.TStatus(statusCode=ttypes.TStatusCode.SUCCESS_STATUS)
OPEN_SESSION_REPLY = _thrift_reply('OpenSession', TCLIService.OpenSession_result(success=ttypes.TOpenSessionResp(
    status=SUCCESS,
    serverProtocolVersion=ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
    sessionHandle=ttypes.TSessionHandle(sessionId=HANDLE_ID),
)))
OPEN_SESSION_REJECTED_REPLY = _thrift_reply('OpenSession', TCLIService.OpenSession_result(success=ttypes.TOpenSessionResp(
    status=ttypes.TStatus(statusCode=ttypes.TStatusCode.ERROR_STATUS, errorMessage='temporarily unavailable'),
    serverProtocolVersion=ttypes.TProtocolVersion.HIVE_CLI_SERVICE_PROTOCOL_V6,
)))
CANCEL_REPLY = _thrift_reply(
    'CancelOperation', TCLIService.CancelOperation_result(success=ttypes.TCancelOperationResp(status=SUCCESS)))
OPERATION_HANDLE = ttypes.TOperationHandle(
    operationId=HANDLE_ID, operationType=ttypes.TOperationType.EXECUTE_STATEMENT, hasResultSet=True)
EXECUTE_REPLY = _thrift_reply('ExecuteStatement', TCLIService.ExecuteStatement_result(
    success=ttypes.TExecuteStatementResp(status=SUCCESS, operationHandle=OPERATION_HANDLE)))
POLL_REPLY = _thrift_reply('GetOperationStatus', TCLIService.GetOperationStatus_result(
    success=ttypes.TGetOperationStatusResp(status=SUCCESS, operationState=ttypes.TOperationState.FINISHED_STATE)))
CLOSE_OPERATION_REPLY = _thrift_reply(
    'CloseOperation', TCLIService.CloseOperation_result(success=ttypes.TCloseOperationResp(status=SUCCESS)))
CLOSE_SESSION_REPLY = _thrift_reply(
    'CloseSession', TCLIService.CloseSession_result(success=ttypes.TCloseSessionResp(status=SUCCESS)))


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
    transport = IometeHttpClient(url, 'user1', 'abc123', request_timeout, fetch_timeout)
    test.addCleanup(lambda: transport.isOpen() and transport.close())
    return transport


def _http_server(test, status, body=b'error page'):
    requests = []
    reply = status if callable(status) else lambda request: (status, body)

    class Handler(BaseHTTPRequestHandler):
        def do_POST(self):
            request = self.rfile.read(int(self.headers['Content-Length']))
            requests.append((request, self.headers))
            reply_status, reply_body = reply(request)
            self.send_response(reply_status)
            self.send_header('Content-Length', str(len(reply_body)))
            self.end_headers()
            self.wfile.write(reply_body)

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


def _chunked(body, headers=b''):
    chunks = [body[i:i + 65536] for i in range(0, len(body), 65536)]
    return (
        b'HTTP/1.1 200 OK\r\nTransfer-Encoding: chunked\r\n' + headers + b'\r\n'
        + b''.join(b'%x\r\n%s\r\n' % (len(chunk), chunk) for chunk in chunks) + b'0\r\n\r\n'
    )


def _with_length(body):
    return b'HTTP/1.1 200 OK\r\nContent-Length: %d\r\n\r\n%s' % (len(body), body)


def _server_tls_context():
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    with tempfile.TemporaryDirectory() as directory:
        cert, key = os.path.join(directory, 'cert.pem'), os.path.join(directory, 'key.pem')
        subprocess.run(
            ['openssl', 'req', '-x509', '-newkey', 'rsa:2048', '-nodes', '-subj', '/CN=localhost',
             '-keyout', key, '-out', cert],
            check=True, capture_output=True,
        )
        context.load_cert_chain(cert, key)
    return context


def _keep_alive_server(test, *replies, tls=False):
    """Sends the replies in order and repeats the last one. A reply is raw bytes, or a function of the handler."""
    connections = []
    requests = []

    class Handler(BaseHTTPRequestHandler):
        protocol_version = 'HTTP/1.1'

        def setup(self):
            super().setup()
            connections.append(self)

        def do_POST(self):
            self.request_body = self.rfile.read(int(self.headers['Content-Length']))
            requests.append((connections.index(self) + 1, self.request_body))
            reply = replies[min(len(requests), len(replies)) - 1]
            if callable(reply):
                reply(self)
            else:
                self.wfile.write(reply)

        def log_message(self, *args):
            pass

    server = ThreadingHTTPServer(('127.0.0.1', 0), Handler)
    if tls:
        server.socket = _server_tls_context().wrap_socket(server.socket, server_side=True)
    thread = threading.Thread(target=server.serve_forever, args=(0.01,), daemon=True)
    thread.start()

    def stop():
        server.shutdown()
        server.server_close()
        thread.join(1)

    test.addCleanup(stop)
    return f"{'https' if tls else 'http'}://127.0.0.1:{server.server_port}/x", requests


def _then_close(reply):
    def send(handler):
        handler.wfile.write(reply)
        handler.close_connection = True

    return send


def _cancel_reply(size):
    def reply(padding):
        status = ttypes.TStatus(statusCode=ttypes.TStatusCode.SUCCESS_STATUS, errorMessage='x' * padding)
        return _thrift_reply(
            'CancelOperation', TCLIService.CancelOperation_result(success=ttypes.TCancelOperationResp(status=status)))

    return reply(size - len(reply(0)))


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

    def test_os_timeout_is_not_reported_as_the_configured_timeout(self):
        port, _ = _http_server(self, 200, b'reply')

        for target in ('HTTPConnection.getresponse', 'HTTPResponse.read'):
            with self.subTest(target=target):
                transport = _transport(self, f"http://127.0.0.1:{port}/x")
                transport.open()
                transport.write(b'payload')
                os_timeout = OSError(errno.ETIMEDOUT, os.strerror(errno.ETIMEDOUT))

                with mock.patch(f'http.client.{target}', side_effect=os_timeout):
                    with self.assertRaises(TimeoutError) as ctx:
                        transport.flush()
                        transport.read(1)
                self.assertIs(ctx.exception, os_timeout)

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
        transport = IometeHttpClient('https://h:443/x', 'user1', 'abc123', 120, 3600)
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


class TestConnectionReuse(unittest.TestCase):

    def _client(self, *replies, tls=False):
        url, requests = _keep_alive_server(self, *replies, tls=tls)
        transport = _transport(self, url, request_timeout=30, fetch_timeout=0.2)
        return transport, TCLIService.Client(TBinaryProtocol(transport)), requests

    def _cancel(self, client):
        return client.CancelOperation(ttypes.TCancelOperationReq(operationHandle=OPERATION_HANDLE)).status

    def _execute(self, client, statement):
        request = ttypes.TExecuteStatementReq(
            sessionHandle=ttypes.TSessionHandle(sessionId=HANDLE_ID), statement=statement, queryTimeout=1)
        return client.ExecuteStatement(request)

    def _connections(self, requests):
        return [connection for connection, _ in requests]

    def _wait_for_requests(self, requests, count):
        deadline = time.monotonic() + 30
        while len(requests) < count:
            self.assertLess(time.monotonic(), deadline, f'the server received {len(requests)} of {count} requests')
            time.sleep(0.001)

    def _fail_second_request(self, transport, client, requests, error):
        if error is TimeoutError:
            transport.use_timeout('fetch_timeout')
        with self.assertRaises(error):
            self._cancel(client)
        transport.use_timeout('request_timeout')
        self._wait_for_requests(requests, 2)

    def _assert_one_message_each(self, requests):
        for _, body in requests:
            self.assertEqual(body.count(b'\x80\x01\x00\x01'), 1, body)

    def test_a_session_uses_one_connection_from_open_to_close(self):
        replies = {
            b'OpenSession': OPEN_SESSION_REPLY,
            b'ExecuteStatement': EXECUTE_REPLY,
            b'GetOperationStatus': POLL_REPLY,
            b'CloseOperation': CLOSE_OPERATION_REPLY,
            b'CloseSession': CLOSE_SESSION_REPLY,
        }

        def reply(handler):
            handler.wfile.write(_chunked(next(r for name, r in replies.items() if name in handler.request_body)))

        for tls in (False, True):
            with self.subTest(tls=tls):
                url, requests = _keep_alive_server(self, reply, tls=tls)
                creds = _credentials(port=int(url.split(':')[2].split('/')[0]), https=tls)
                connection = mock.Mock(state='init', credentials=creds)
                SparkConnectionManager.open(connection)
                for statement in ('select 1', 'select 2'):
                    connection.handle.cursor()
                    connection.handle.execute(statement)
                connection.handle.close()

                self.assertIn(b'CloseSession', requests[-1][1])
                self.assertEqual(self._connections(requests), [1] * 9)
                self.assertFalse(connection.handle._transport.isOpen())

    def test_replies_with_a_content_length_reuse_the_connection(self):
        _, client, requests = self._client(_with_length(CANCEL_REPLY))
        self._cancel(client)
        self._cancel(client)
        self.assertEqual(self._connections(requests), [1, 1])

    def test_the_current_timeout_applies_to_an_open_connection(self):
        def reply(handler):
            timeouts.append(transport._THttpClient__http.sock.gettimeout())
            handler.wfile.write(_chunked(CANCEL_REPLY))

        for tls in (False, True):
            with self.subTest(tls=tls):
                timeouts = []
                url, requests = _keep_alive_server(self, reply, tls=tls)
                transport = _transport(self, url, request_timeout=30, fetch_timeout=60)
                client = TCLIService.Client(TBinaryProtocol(transport))
                for name in ('request_timeout', 'fetch_timeout', 'request_timeout'):
                    transport.use_timeout(name)
                    self._cancel(client)

                self.assertEqual(timeouts, [30, 60, 30])
                self.assertEqual(self._connections(requests), [1, 1, 1])

    def test_an_idle_connection_is_replaced_after_25_seconds(self):
        now = time.time()
        cases = [
            ('just within the limit', 24.9, [1, 1]),
            ('over the limit', 25.1, [1, 2]),
            ('laptop slept', 8 * 3600, [1, 2]),
            ('clock moved backwards', -1, [1, 2]),
        ]
        for name, elapsed, connections in cases:
            with self.subTest(name):
                _, client, requests = self._client(_chunked(CANCEL_REPLY))
                with mock.patch('dbt.adapters.iomete.connections.time.time', return_value=now) as clock:
                    self._cancel(client)
                    clock.return_value = now + elapsed
                    self._cancel(client)
                self.assertEqual(self._connections(requests), connections)

    def test_a_connection_closed_by_the_server_is_replaced_before_sending(self):
        for tls in (False, True):
            with self.subTest(tls=tls):
                transport, client, requests = self._client(
                    _then_close(_chunked(CANCEL_REPLY)), _chunked(CANCEL_REPLY), tls=tls)
                self._cancel(client)
                self.assertTrue(wait_for_read(transport._THttpClient__http.sock, timeout=30))

                self._cancel(client)
                self._cancel(client)
                self.assertEqual(self._connections(requests), [1, 2, 2])

    def test_a_connection_close_header_is_honoured(self):
        _, client, requests = self._client(
            _then_close(_chunked(CANCEL_REPLY, b'Connection: close\r\n')), _chunked(CANCEL_REPLY))
        for _ in range(3):
            self._cancel(client)
        self.assertEqual(self._connections(requests), [1, 2, 2])

    def test_a_dropped_request_is_sent_once(self):
        for tls in (False, True):
            with self.subTest(tls=tls):
                _, client, requests = self._client(
                    _chunked(CANCEL_REPLY), _then_close(b''), _chunked(CANCEL_REPLY), tls=tls)
                self._cancel(client)
                with self.assertRaises(http.client.RemoteDisconnected):
                    self._execute(client, 'insert into t values (1)')
                self._cancel(client)

                self.assertEqual(self._connections(requests), [1, 1, 2])
                self.assertEqual([b'insert into t' in body for _, body in requests], [False, True, False])

    def test_a_failed_request_is_followed_by_a_new_connection(self):
        cases = [
            ('timeout', lambda handler: None, TimeoutError),
            ('HTTP error', b'HTTP/1.1 502 Bad Gateway\r\nContent-Length: 3\r\n\r\nbad', HttpStatusError),
            ('chunked reply without its end', _then_close(_chunked(CANCEL_REPLY)[:-5]), http.client.IncompleteRead),
            ('short reply', _then_close(b'HTTP/1.1 200 OK\r\nContent-Length: 100\r\n\r\nabc'), EOFError),
            ('short Thrift message in a complete reply', _chunked(CANCEL_REPLY[:-1]), EOFError),
            ('extra bytes after the Thrift message', _chunked(CANCEL_REPLY + b'x'), None),
        ]
        for name, reply, error in cases:
            with self.subTest(name):
                transport, client, requests = self._client(_chunked(CANCEL_REPLY), reply, _chunked(CANCEL_REPLY))
                self._cancel(client)
                if error:
                    self._fail_second_request(transport, client, requests, error)
                else:
                    self._cancel(client)
                self._cancel(client)
                self._cancel(client)
                self.assertEqual(self._connections(requests), [1, 1, 2, 2])
                self._assert_one_message_each(requests)

    def test_a_request_interrupted_before_it_is_sent_is_never_sent(self):
        interrupts = [
            ('while the request is written', TBinaryProtocol, 'writeI64'),
            ('before the request is flushed', IometeHttpClient, 'flush'),
            ('before the HTTP headers are sent', http.client.HTTPConnection, 'endheaders'),
        ]
        for name, target, method in interrupts:
            with self.subTest(name):
                _, client, requests = self._client(_chunked(CANCEL_REPLY))
                self._cancel(client)
                with mock.patch.object(target, method, side_effect=KeyboardInterrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        self._execute(client, 'insert into t values (1)')
                for _ in range(2):
                    self._cancel(client)

                self.assertEqual(self._connections(requests), [1, 2, 2])
                self._assert_one_message_each(requests)
                self.assertFalse([body for _, body in requests if b'insert' in body])

    def test_a_request_interrupted_after_it_is_sent_is_followed_by_a_new_connection(self):
        interrupts = [
            ('while waiting for the reply', http.client.HTTPConnection, 'getresponse'),
            ('while reading the reply', http.client.HTTPResponse, 'read'),
            ('while parsing the reply', ttypes.TStatus, 'read'),
        ]
        for name, target, method in interrupts:
            with self.subTest(name):
                _, client, requests = self._client(_chunked(CANCEL_REPLY))
                self._cancel(client)

                def interrupt(*args):
                    self._wait_for_requests(requests, 2)
                    raise KeyboardInterrupt

                with mock.patch.object(target, method, side_effect=interrupt):
                    with self.assertRaises(KeyboardInterrupt):
                        self._cancel(client)
                for _ in range(2):
                    self._cancel(client)
                self.assertEqual(self._connections(requests), [1, 1, 2, 2])
                self._assert_one_message_each(requests)

    def test_a_network_drop_reported_by_the_os_is_followed_by_a_new_connection(self):
        for target, method in ((http.client.HTTPConnection, 'getresponse'), (http.client.HTTPResponse, 'read')):
            with self.subTest(method):
                _, client, requests = self._client(_chunked(CANCEL_REPLY))
                self._cancel(client)
                os_timeout = OSError(errno.ETIMEDOUT, os.strerror(errno.ETIMEDOUT))

                def drop(*args):
                    self._wait_for_requests(requests, 2)
                    raise os_timeout

                with mock.patch.object(target, method, side_effect=drop):
                    with self.assertRaises(TimeoutError) as ctx:
                        self._cancel(client)
                self.assertIs(ctx.exception, os_timeout)
                for _ in range(2):
                    self._cancel(client)
                self.assertEqual(self._connections(requests), [1, 1, 2, 2])

    def test_replies_up_to_1_mib_reuse_the_connection(self):
        mib = 1024 * 1024
        for size, connections in ((mib - 1, [1, 1, 1]), (mib, [1, 1, 1]), (mib + 1, [1, 2, 2]), (3 * mib, [1, 2, 2])):
            body = _cancel_reply(size)
            self.assertEqual(len(body), size)
            for framing in (_chunked, _with_length):
                with self.subTest(size=size, framing=framing.__name__):
                    _, client, requests = self._client(framing(body), _chunked(CANCEL_REPLY))
                    self.assertEqual(self._cancel(client).errorMessage, 'x' * (size - len(_cancel_reply(0))))
                    self._cancel(client)
                    self._cancel(client)
                    self.assertEqual(self._connections(requests), connections)

    def test_a_large_reply_that_fails_midway_is_followed_by_a_new_connection(self):
        body = _chunked(_cancel_reply(3 * 1024 * 1024))
        half = body[:len(body) // 2]
        cases = [
            ('server closes', _then_close(half), (EOFError, http.client.IncompleteRead)),
            ('server stops sending', half, TimeoutError),
        ]
        for name, reply, error in cases:
            with self.subTest(name):
                transport, client, requests = self._client(_chunked(CANCEL_REPLY), reply, _chunked(CANCEL_REPLY))
                self._cancel(client)
                self._fail_second_request(transport, client, requests, error)
                self._cancel(client)
                self._cancel(client)
                self.assertEqual(self._connections(requests), [1, 1, 2, 2])

    def test_cancel_does_not_touch_the_connection_of_the_running_query(self):
        transport, client, requests = self._client(_chunked(CANCEL_REPLY))
        wrapper = PyhiveConnectionWrapper(mock.Mock(), transport)
        wrapper.cursor()
        wrapper._cursor._operationHandle = OPERATION_HANDLE

        self._cancel(client)
        wrapper.cancel()
        self._cancel(client)
        self.assertEqual(self._connections(requests), [1, 2, 1])


class TestPyhiveConnectionWrapperCleanup(unittest.TestCase):

    def _wrapper(self, test_transport):
        cursor = mock.Mock(_operationHandle=OPERATION_HANDLE)
        wrapper = PyhiveConnectionWrapper(mock.Mock(cursor=mock.Mock(return_value=cursor)), test_transport)
        wrapper.cursor()
        return wrapper, cursor

    def test_cancel_uses_its_own_transport(self):
        port, requests = _http_server(self, 200, CANCEL_REPLY)
        transport = _transport(self, f"http://127.0.0.1:{port}/x")
        wrapper, cursor = self._wrapper(transport)

        wrapper.cancel()

        cursor.cancel.assert_not_called()
        self.assertFalse(transport.isOpen())
        [(request, headers)] = requests
        self.assertIn(b'CancelOperation', request)
        self.assertEqual(headers['Authorization'], 'Basic ' + base64.b64encode(b'user1:abc123').decode())

    def test_cancel_during_fetch_uses_request_timeout(self):
        transport = _transport(self, f"http://127.0.0.1:{_silent_server(self)}/x", request_timeout=0.2)
        transport.use_timeout('fetch_timeout')
        wrapper, _ = self._wrapper(transport)

        start = time.monotonic()
        wrapper.cancel()
        self.assertLess(time.monotonic() - start, 2)
        self.assertEqual(transport._timeout_name, 'fetch_timeout')

    def test_close_is_best_effort_after_transport_errors(self):
        errors = [
            EOFError(), HttpStatusError(502, 'Bad Gateway', ''), TimeoutError('No reply'),
            OperationalError('Invalid OperationHandle'),
        ]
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

    def test_open_does_not_retry_once_a_session_may_be_open(self):
        def reply(request):
            return (200, OPEN_SESSION_REPLY) if b'OpenSession' in request else (502, b'bad gateway')

        port, requests = _http_server(self, reply)
        message, sleeps = self._open(port, connect_retries=2, retry_all=True)
        self.assertIn('is not ready or unreachable (HTTP 502)', message)
        self.assertEqual((len(requests), sleeps), (2, 0))

    def test_open_retries_a_rejected_open_session_under_retry_all(self):
        port, requests = _http_server(self, 200, OPEN_SESSION_REJECTED_REPLY)
        message, sleeps = self._open(port, connect_retries=2, retry_all=True)
        self.assertIn('Failed to connect: temporarily unavailable', message)
        self.assertEqual((len(requests), sleeps), (3, 2))

    def test_open_keeps_the_cause_of_an_unknown_error_after_retries(self):
        with mock.patch('dbt.adapters.iomete.connections.hive.connect', side_effect=OSError('No route to host')):
            message, sleeps = self._open(1, connect_retries=1, retry_all=True)
        self.assertEqual(sleeps, 1)
        self.assertIn(
            'Failed to connect to http://127.0.0.1:1/data-plane/dp/lakehouse/lh (OSError: No route to host). '
            'Make sure host, port, protocol (https/http) is correct!',
            message,
        )

    def test_open_without_retries_fails_on_first_502(self):
        port, requests = _http_server(self, 502)
        message, sleeps = self._open(port)
        self.assertIn('is not ready or unreachable (HTTP 502)', message)
        self.assertEqual((len(requests), sleeps), (1, 0))

    def test_open_silent_server_is_retried_and_names_the_timeout(self):
        message, sleeps = self._open(_silent_server(self), connect_retries=1, request_timeout=1)
        self.assertIn('No response from http://127.0.0.1', message)
        self.assertIn('TimeoutError: No reply within request_timeout', message)
        self.assertIn('Check that the lakehouse is running and that your network connection is stable.', message)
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

    def test_reply_timeout_names_the_setting(self):
        self.assertEqual(
            self._message(ReplyTimeoutError('fetch_timeout', 60)),
            "No reply from lakehouse lh within fetch_timeout (60s) while running a query. "
            "Increase fetch_timeout in the profile if the lakehouse needs longer to answer, "
            "or check that the lakehouse is running.",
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
            (OSError('Network is unreachable'), 'OSError: Network is unreachable'),
            (HttpStatusError(502, 'Bad Gateway', 'nginx'), 'HttpStatusError: HTTP 502 Bad Gateway: nginx'),
        ]
        for exc, detail in cases:
            with self.subTest(exc=exc):
                self.assertEqual(
                    self._message(exc),
                    f"Lost connection to lakehouse lh while running a query ({detail}). "
                    "The driver may have restarted or run out of memory, or the network connection may have dropped.",
                )

    def test_result_fetch_errors_report_lost_connection(self):
        errors = [(EOFError(), 'EOFError'), (OSError('Network is unreachable'), 'OSError: Network is unreachable')]
        for attribute in ('description', 'fetchall'):
            for error, detail in errors:
                with self.subTest(attribute=attribute, error=error):
                    cursor = mock.Mock(description=[('id', 'int')], fetchall=mock.Mock(return_value=[]))
                    if attribute == 'description':
                        type(cursor).description = mock.PropertyMock(side_effect=error)
                    else:
                        cursor.fetchall.side_effect = error
                    with mock.patch.object(self.manager, 'add_query', return_value=(None, cursor)), \
                            mock.patch.object(self.manager, '_add_query_comment', side_effect=lambda sql: sql), \
                            self.assertRaises(DbtRuntimeError) as ctx:
                        self.manager.execute('select 1', fetch=True)
                    self.assertEqual(
                        ctx.exception.msg,
                        f"Lost connection to lakehouse lh while running a query ({detail}). "
                        "The driver may have restarted or run out of memory, or the network connection may have dropped.",
                    )

    def test_message_is_never_empty(self):
        self.assertEqual(self._message(ValueError()), 'ValueError')
        self.assertEqual(self._message(ValueError('')), 'ValueError')
        thrift_resp = mock.Mock(status=mock.Mock(errorMessage=None))
        self.assertEqual(self._message(ValueError(thrift_resp)), f'ValueError: {thrift_resp}')

    def test_thrift_error_message_is_kept(self):
        thrift_resp = mock.Mock(status=mock.Mock(errorMessage='Table not found'))
        self.assertEqual(self._message(ValueError(thrift_resp)), 'Table not found')
