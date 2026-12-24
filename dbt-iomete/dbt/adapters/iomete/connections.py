from contextlib import contextmanager

from dbt.adapters.contracts.connection import Credentials, ConnectionState, AdapterResponse
from dbt.adapters.sql import SQLConnectionManager
from dbt.adapters.events.logging import AdapterLogger
from dbt.adapters.exceptions import FailedToConnectError
from dbt.exceptions import DbtProfileError
from dbt_common.exceptions import DbtRuntimeError, DbtDatabaseError
from dbt_common.dataclass_schema import ValidationError
from dbt_common.utils.encoding import DECIMALS

from TCLIService import TCLIService, ttypes
from TCLIService.ttypes import TOperationState as ThriftState
from pyhive import hive
from thrift.protocol.TBinaryProtocol import TBinaryProtocol
from thrift.Thrift import TMessageType
from thrift.transport.THttpClient import THttpClient
from urllib3.util import wait_for_read

from datetime import datetime

from dataclasses import dataclass, field
from io import BytesIO
from typing import Any, Dict, Optional, Tuple

import http.client
import ssl
import struct
import time

logger = AdapterLogger("Spark")

NUMBERS = DECIMALS + (int, float)
IOMETE_DEFAULT_CATALOG_NAME = "spark_catalog"
# Incremental collect defers a SELECT's last stage to FetchResults, which dbt
# skips for hooks, so runtime errors there would never surface.
DEFAULT_SERVER_SIDE_PARAMETERS = {"spark.sql.thriftServer.incrementalCollect": "false"}


@dataclass
class SparkCredentials(Credentials):
    database: Optional[str] = None  # type: ignore
    schema: Optional[str] = None  # type: ignore
    https: bool = True
    host: Optional[str] = None
    port: int = 443
    dataplane: Optional[str] = None
    domain: Optional[str] = None
    lakehouse: Optional[str] = None
    user: Optional[str] = None
    token: Optional[str] = None
    connect_retries: int = 0
    connect_timeout: int = 120
    server_side_parameters: Dict[str, Any] = field(default_factory=dict)
    retry_all: bool = False
    request_timeout: int = 120
    fetch_timeout: int = 3600

    _ALIASES = {
        'catalog': 'database',
    }

    def __post_init__(self):
        if self.database is not None and not self.database.strip():
            raise ValidationError(f"Invalid catalog name : {self.database}.")

        for name in ('request_timeout', 'fetch_timeout'):
            if getattr(self, name) < 1:
                raise ValidationError(f"{name} must be a positive integer, got: {getattr(self, name)}.")
        if self.database is None:
            self.database = IOMETE_DEFAULT_CATALOG_NAME

        if "." in (self.schema or ""):
            raise DbtRuntimeError(
                f"The schema should not contain '.': {self.schema}\n"
                "If you are trying to set a catalog, please use `catalog` instead.\n"
            )
        return

    @property
    def type(self):
        return 'iomete'

    @property
    def scheme(self):
        return 'https' if self.https else 'http'

    @property
    def unique_field(self):
        return f"{self.scheme}://{self.host}:{self.port}/dataplane/{self.dataplane}/lakehouse/{self.lakehouse}"

    @property
    def lakehouse_url(self):
        base = f"{self.scheme}://{self.host}:{self.port}"
        if self.dataplane:
            base += f"/data-plane/{self.dataplane}"
        return f"{base}/lakehouse/{self.lakehouse}"

    def _connection_keys(self):
        return 'host', 'port','dataplane', 'lakehouse', 'database', 'schema'


class HttpStatusError(Exception):
    def __init__(self, status, reason, body):
        super().__init__(f"HTTP {status} {reason}: {body}")
        self.status = status


class ReplyTimeoutError(TimeoutError):
    def __init__(self, setting, seconds):
        super().__init__(f"No reply within {setting} ({seconds}s)")
        self.setting = setting
        self.seconds = seconds


TRANSPORT_ERRORS = (EOFError, TimeoutError, ConnectionError, http.client.HTTPException, HttpStatusError)
# At connect time a plain OSError (e.g. DNS) usually means a wrong host, so only queries treat it as a lost connection.
QUERY_TRANSPORT_ERRORS = TRANSPORT_ERRORS + (OSError,)

# Below the shortest default idle timeout of common cloud load balancers (30 seconds).
IDLE_LIMIT_SECONDS = 25
# Larger replies are parsed while they arrive, to keep memory use low.
MAX_BUFFERED_REPLY_BYTES = 1024 * 1024
# TBinaryProtocol writes these bytes in one call at the start of every request.
REQUEST_START = struct.pack('!i', TBinaryProtocol.VERSION_1 | TMessageType.CALL)


class IometeHttpClient(THttpClient):
    def __init__(self, url, user, token, request_timeout, fetch_timeout):
        ssl_context = None
        if url.startswith('https:'):
            ssl_context = ssl.create_default_context()
            ssl_context.check_hostname = False
            ssl_context.verify_mode = ssl.CERT_NONE
        super().__init__(url, ssl_context=ssl_context)
        self._args = (url, user, token, request_timeout, fetch_timeout)
        hive.Connection._set_authorization_header(self, user, token)
        self._timeouts = {'request_timeout': request_timeout, 'fetch_timeout': fetch_timeout}
        self.use_timeout('request_timeout')
        self.got_ok_reply = False
        self._reply = BytesIO()
        self._reusing = False
        self._idle_since = None

    def clone(self):
        return IometeHttpClient(*self._args)

    def use_timeout(self, name):
        self._timeout_name = name
        self.setTimeout(self._timeouts[name] * 1000)

    def _raise_timeout(self, exc):
        # Only an OS-level timeout carries an errno: the network dropped before our own timeout ran out.
        if exc.errno is not None:
            raise exc

        raise ReplyTimeoutError(self._timeout_name, self._timeouts[self._timeout_name]) from exc

    # THttpClient.flush() closes and reopens the connection before every request.
    def open(self):
        if not self._reusing:
            super().open()

    def close(self):
        if not self._reusing:
            self._idle_since = None
            super().close()

    def _can_reuse_connection(self):
        if self._idle_since is None or self._reply.read(1):
            return False

        sock = self._THttpClient__http.sock
        # time.monotonic() stops while a Mac sleeps.
        idle = time.time() - self._idle_since

        return sock is not None and 0 <= idle <= IDLE_LIMIT_SECONDS and not wait_for_read(sock, timeout=0)

    def write(self, buf):
        if buf == REQUEST_START and self._THttpClient__wbuf.tell():
            # Ctrl+C stopped the previous request before it was sent; it must not go out with this one.
            self._THttpClient__wbuf = BytesIO()
            self._idle_since = None

        super().write(buf)

    def flush(self):
        try:
            self._reusing = self._can_reuse_connection()
            self._idle_since = None
            self._reply = BytesIO()
            if self._reusing:
                self._THttpClient__http.sock.settimeout(self._timeouts[self._timeout_name])
            super().flush()
        except TimeoutError as e:
            self._raise_timeout(e)
        finally:
            self._reusing = False

        if self.code != 200:
            try:
                body = self.read(1024).decode(errors='replace')
            except (OSError, http.client.HTTPException):
                body = ''
            raise HttpStatusError(self.code, self.message, ' '.join(body.split()))
        self.got_ok_reply = True

        response = self._THttpClient__http_response
        if (response.length or 0) > MAX_BUFFERED_REPLY_BYTES:
            return

        # One byte over the limit, so that a reply of exactly that size is read to its end.
        self._reply = BytesIO(self.read(MAX_BUFFERED_REPLY_BYTES + 1))
        if response.isclosed():
            self._idle_since = time.time()

    def read(self, sz):
        data = self._reply.read(sz)
        if data:
            return data

        # The parser needs more than was buffered: the reply is large or was cut short.
        self._idle_since = None
        try:
            return super().read(sz)
        except TimeoutError as e:
            self._raise_timeout(e)


class PyhiveConnectionWrapper(object):
    """Wrap a Spark connection in a way that no-ops transactions"""

    # https://forums.databricks.com/questions/2157/in-apache-spark-sql-can-we-roll-back-the-transacti.html  # noqa

    def __init__(self, handle, transport):
        self.handle = handle
        self._transport = transport
        self._cursor = None

    def cursor(self):
        self._cursor = self.handle.cursor()
        return self

    def cancel(self):
        if self._cursor is None or self._cursor._operationHandle is None:
            return
        # Runs on another thread while the worker may be mid-request on self._transport.
        transport = self._transport.clone()
        client = TCLIService.Client(TBinaryProtocol(transport))
        try:
            transport.open()
            request = ttypes.TCancelOperationReq(operationHandle=self._cursor._operationHandle)
            hive._check_status(client.CancelOperation(request))
        except Exception as exc:
            logger.debug("Exception while cancelling query: {}".format(exc))
        finally:
            transport.close()

    def close(self):
        if self._cursor:
            # Handle bad response in the pyhive lib when
            # the connection is cancelled
            try:
                self._cursor.close()
            except Exception as exc:
                logger.debug(
                    "Exception while closing cursor: {}".format(exc)
                )
        try:
            self.handle.close()
        except Exception as exc:
            logger.debug("Exception while closing session: {}".format(exc))
            if self._transport.isOpen():
                self._transport.close()

    def rollback(self, *args, **kwargs):
        pass

    def fetchall(self):
        # With incrementalCollect a SELECT runs during FetchResults, so a fetch can last as long as the query.
        self._transport.use_timeout('fetch_timeout')
        try:
            return self._cursor.fetchall()
        finally:
            self._transport.use_timeout('request_timeout')

    def execute(self, sql, bindings=None):
        sql = sql.strip().rstrip(";\n")

        # Reaching into the private enumeration here is bad form,
        # but there doesn't appear to be any way to determine that
        # a query has completed executing from the pyhive public API.
        # We need to use an async query + poll here, otherwise our
        # request may be dropped after ~5 minutes by the thrift server
        STATE_PENDING = [
            ThriftState.INITIALIZED_STATE,
            ThriftState.RUNNING_STATE,
            ThriftState.PENDING_STATE,
        ]

        STATE_SUCCESS = [
            ThriftState.FINISHED_STATE,
        ]

        if bindings is not None:
            bindings = [self._fix_binding(binding) for binding in bindings]

        self._cursor.execute(sql, bindings, async_=True)
        poll_state = self._cursor.poll()
        state = poll_state.operationState

        while state in STATE_PENDING:
            logger.debug("Poll status: {}, sleeping".format(state))

            poll_state = self._cursor.poll()
            state = poll_state.operationState

        # If an errorMessage is present, then raise a database exception
        # with that exact message. If no errorMessage is present, the
        # query did not necessarily succeed: check the state against the
        # known successful states, raising an error if the query did not
        # complete in a known good state. This can happen when queries are
        # cancelled, for instance. The errorMessage will be None, but the
        # state of the query will be "cancelled". By raising an exception
        # here, we prevent dbt from showing a status of OK when the query
        # has in fact failed.
        if poll_state.errorMessage:
            logger.debug("Poll response: {}".format(poll_state))
            logger.debug("Poll status: {}".format(state))
            raise DbtDatabaseError(poll_state.errorMessage)

        elif state not in STATE_SUCCESS:
            status_type = ThriftState._VALUES_TO_NAMES.get(
                state,
                'Unknown<{!r}>'.format(state))

            raise DbtDatabaseError(
                "Query failed with status: {}".format(status_type))

        logger.debug("Poll status: {}, query complete".format(state))

    @classmethod
    def _fix_binding(cls, value):
        """Convert complex datatypes to primitives that can be loaded by
           the Spark driver"""
        if isinstance(value, NUMBERS):
            return float(value)
        elif isinstance(value, datetime):
            return value.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]
        else:
            return value

    @property
    def description(self):
        return self._cursor.description


class SparkConnectionManager(SQLConnectionManager):
    TYPE = 'iomete'

    @contextmanager
    def exception_handler(self, sql):
        try:
            yield

        except Exception as exc:
            logger.debug("Error while running:\n{}".format(sql))
            logger.debug(exc)
            if isinstance(exc, QUERY_TRANSPORT_ERRORS):
                raise self._lost_connection(exc) from exc
            if len(exc.args) == 0 and str(exc):
                raise

            thrift_resp = exc.args[0] if exc.args else None
            if hasattr(thrift_resp, 'status'):
                msg = thrift_resp.status.errorMessage
                raise DbtRuntimeError(msg or _describe(exc))
            else:
                raise DbtRuntimeError(str(exc) or _describe(exc))

    def _lost_connection(self, exc):
        lakehouse = self.profile.credentials.lakehouse

        if isinstance(exc, ReplyTimeoutError):
            return DbtRuntimeError(
                f"No reply from lakehouse {lakehouse} within {exc.setting} ({exc.seconds}s) while running a query. "
                f"Increase {exc.setting} in the profile if the lakehouse needs longer to answer, "
                f"or check that the lakehouse is running."
            )

        return DbtRuntimeError(
            f"Lost connection to lakehouse {lakehouse} while running a query "
            f"({_describe(exc)}). "
            "The driver may have restarted or run out of memory, or the network connection may have dropped."
        )

    def execute(self, sql, auto_begin=False, fetch=False, limit=None):
        try:
            return super().execute(sql, auto_begin=auto_begin, fetch=fetch, limit=limit)
        except QUERY_TRANSPORT_ERRORS as exc:
            raise self._lost_connection(exc) from exc

    def cancel(self, connection):
        connection.handle.cancel()

    @classmethod
    def get_response(cls, cursor) -> AdapterResponse:
        # https://github.com/dbt-labs/dbt-spark/issues/142
        message = 'OK'
        return AdapterResponse(
            _message=message
        )

    # No transactions on Spark....
    def add_begin_query(self, *args, **kwargs):
        pass

    def add_commit_query(self, *args, **kwargs):
        pass

    def commit(self, *args, **kwargs):
        pass

    def rollback(self, *args, **kwargs):
        pass

    @classmethod
    def validate_creds(cls, creds, required):
        for key in required:
            if not hasattr(creds, key):
                raise DbtProfileError(f"The config '{key}' is required to connect to iomete")

            if creds.__dict__[key] is None:
                raise DbtProfileError(
                    f"The config '{key}' is set to none! This config is required to connect to iomete")

    @classmethod
    def open(cls, connection):
        if connection.state == ConnectionState.OPEN:
            logger.debug('Connection is already open, skipping open.')
            return connection

        creds = connection.credentials

        for i in range(1 + creds.connect_retries):
            transport = None

            try:
                cls.validate_creds(creds, ['host', 'port', 'user', 'token', 'lakehouse', 'dataplane'])
                transport = IometeHttpClient(
                    creds.lakehouse_url, creds.user, creds.token, creds.request_timeout, creds.fetch_timeout)
                conn = hive.connect(
                    database=creds.database,
                    username=creds.user,
                    configuration=_session_configuration(creds.server_side_parameters),
                    thrift_transport=transport,
                )
                handle = PyhiveConnectionWrapper(conn, transport)
                break
            except Exception as e:
                exc = e
                error_msg, retryable = _connect_error(e, creds.lakehouse_url)

                if error_msg and not retryable:
                    raise FailedToConnectError(error_msg) from e

                session_rejected = bool(e.args) and isinstance(e.args[0], ttypes.TOpenSessionResp)
                session_may_exist = transport is not None and transport.got_ok_reply and not session_rejected
                can_retry = i < creds.connect_retries and not session_may_exist
                retryable_message = error_msg or _is_retryable_error(e)

                if retryable_message and can_retry:
                    msg = (
                        f"Warning: {retryable_message}\n\tRetrying in "
                        f"{creds.connect_timeout} seconds "
                        f"({i} of {creds.connect_retries})"
                    )
                    logger.warning(msg)
                    time.sleep(creds.connect_timeout)
                elif creds.retry_all and can_retry:
                    msg = (
                        f"Warning: {getattr(exc, 'message', 'No message')}, "
                        f"retrying due to 'retry_all' configuration "
                        f"set to true.\n\tRetrying in "
                        f"{creds.connect_timeout} seconds "
                        f"({i} of {creds.connect_retries})"
                    )
                    logger.warning(msg)
                    time.sleep(creds.connect_timeout)
                else:
                    raise FailedToConnectError(
                        error_msg
                        or _server_error_message(e)
                        or f"Failed to connect to {creds.lakehouse_url} ({_describe(e)}). "
                        "Make sure host, port, protocol (https/http) is correct!"
                    ) from e

        connection.handle = handle
        connection.state = ConnectionState.OPEN
        return connection


def _session_configuration(server_side_parameters: Dict[str, Any]) -> Dict[str, str]:
    params = {**DEFAULT_SERVER_SIDE_PARAMETERS, **server_side_parameters}
    # The Thrift server applies only `set:`-prefixed OpenSession keys to the Spark session.
    return {f"set:hiveconf:{k}": str(v).lower() if isinstance(v, bool) else str(v) for k, v in params.items()}


def _server_error_message(exc: Exception) -> Optional[str]:
    status = getattr(exc.args[0], 'status', None) if exc.args else None
    message = getattr(status, 'errorMessage', None)
    return f'Failed to connect: {message}' if message else None


def _describe(exc: Exception) -> str:
    return f"{type(exc).__name__}: {exc}" if str(exc) else type(exc).__name__


def _connect_error(exc: Exception, url: str) -> Tuple[Optional[str], bool]:
    if isinstance(exc, HttpStatusError):
        if exc.status in (401, 403):
            return f"Authentication failed for {url} (HTTP {exc.status}). Check user and token.", False
        if exc.status == 404:
            return f"Lakehouse not found at {url} (HTTP 404). Check lakehouse and dataplane.", False
        if exc.status in (502, 503, 504):
            return (
                f"Lakehouse at {url} is not ready or unreachable (HTTP {exc.status}), "
                f"for example still starting."
            ), True
        return f"Failed to connect to {url}: {exc}", False
    if isinstance(exc, TRANSPORT_ERRORS):
        return (
            f"No response from {url} ({_describe(exc)}). "
            "Check that the lakehouse is running and that your network connection is stable."
        ), True
    return None, False


def _is_retryable_error(exc: Exception) -> Optional[str]:
    message = getattr(exc, 'message', None)
    if message is None:
        return None
    message = message.lower()
    if 'pending' in message:
        return exc.message
    if 'temporarily_unavailable' in message:
        return exc.message
    return None
