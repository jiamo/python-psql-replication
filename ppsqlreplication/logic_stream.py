# -*- coding: utf-8 -*-
"""Blocking logical-replication client built on the sans-I/O :mod:`pgwire` core.

It uses standard-library sockets (and :mod:`ssl` when TLS is negotiated), so
it needs no third-party package.  :mod:`ppsqlreplication.aio` is the asyncio
driver of the same core.
"""

import logging
import socket
import time

from . import pgwire
from . import wal2json
from .aio import RETRYABLE_SQLSTATE_CLASSES, ConnectionSettings, _tls_context
from .packet import EventWrapper
from .wal2json import WalJsonError  # noqa: F401  (public name kept here)

logger = logging.getLogger(__name__)

_READ_CHUNK = 65536

try:
    import ssl
    _WOULD_BLOCK = (socket.timeout, BlockingIOError, ssl.SSLWantReadError)
except ImportError:  # Python built without ssl
    _WOULD_BLOCK = (socket.timeout, BlockingIOError)


def _recv_exactly(sock, size):
    data = b""
    while len(data) < size:
        chunk = sock.recv(size - len(data))
        if not chunk:
            raise ConnectionError("server closed the connection")
        data += chunk
    return data


def _negotiate_tls(sock, settings, ssl_context):
    sock.sendall(pgwire.ssl_request())
    answer = _recv_exactly(sock, 1)
    if answer == b"N":
        if settings.sslmode != "prefer":
            raise ConnectionError(
                "server does not support SSL, but sslmode=%s" % settings.sslmode)
        return sock
    if answer != b"S":
        raise pgwire.ProtocolError("unexpected SSLRequest answer %r" % answer)
    # Bytes after 'S' but before the TLS handshake must not be read as if
    # they were encrypted (CVE-2021-23222); refuse them.
    previous = sock.gettimeout()
    sock.settimeout(0.0)
    try:
        pending = sock.recv(1, socket.MSG_PEEK)
    except BlockingIOError:
        pending = b""
    finally:
        sock.settimeout(previous)
    if pending:
        raise pgwire.ProtocolError("server sent unencrypted data after accepting SSL")
    context = ssl_context if ssl_context is not None else _tls_context(settings)
    return context.wrap_socket(sock, server_hostname=settings.host)


def open_socket(settings, ssl_context=None):
    """Open a TCP socket and negotiate TLS according to ``settings.sslmode``."""
    sock = socket.create_connection(
        (settings.host, settings.port), timeout=settings.connect_timeout)
    try:
        if settings.sslmode != "disable":
            sock = _negotiate_tls(sock, settings, ssl_context)
    except BaseException:
        sock.close()
        raise
    return sock


class PgConnection(object):
    """A minimal blocking PostgreSQL connection: startup, simple queries and COPY BOTH."""

    def __init__(self, sock):
        self._sock = sock
        self._decoder = pgwire.MessageDecoder()
        self.parameters = {}
        self.backend_key = None
        self.auth_method = None
        self.in_copy_both = False
        self.closed = False

    @classmethod
    def connect(cls, settings, replication=None, ssl_context=None):
        if not isinstance(settings, ConnectionSettings):
            settings = ConnectionSettings(settings)
        deadline = None
        if settings.connect_timeout:
            deadline = time.monotonic() + settings.connect_timeout
        connection = cls(open_socket(settings, ssl_context))
        try:
            connection._startup(settings, replication, deadline)
        except BaseException:
            connection.abort()
            raise
        return connection

    def _startup(self, settings, replication, deadline):
        handshake = pgwire.StartupHandshake(
            settings.user, database=settings.dbname, password=settings.password,
            replication=replication, application_name=settings.application_name)
        self.send(handshake.initial())
        while not handshake.done:
            timeout = None if deadline is None else max(0.0, deadline - time.monotonic())
            message = self.read_message(timeout)
            if message is None:
                raise socket.timeout("timed out connecting to the server")
            reply = handshake.receive(message)
            if reply:
                self.send(reply)
        self.parameters = handshake.parameters
        self.backend_key = handshake.backend_key
        self.auth_method = handshake.auth_method

    def send(self, data):
        self._sock.settimeout(None)
        self._sock.sendall(data)

    def read_message(self, timeout=None):
        """Return the next backend message.

        With ``timeout`` (seconds), return None if no complete message arrives
        in time; ``timeout=0`` only takes what is already waiting.
        """
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            message = self._decoder.next_message()
            if message is not None:
                return message
            if deadline is None:
                self._sock.settimeout(None)
            else:
                self._sock.settimeout(max(0.0, deadline - time.monotonic()))
            try:
                data = self._sock.recv(_READ_CHUNK)
            except _WOULD_BLOCK:
                return None
            if not data:
                raise ConnectionError("server closed the connection")
            self._decoder.feed(data)

    def _run_query(self, sql):
        if self.in_copy_both:
            raise pgwire.ProtocolError("connection is streaming replication")
        query = pgwire.SimpleQuery(sql)
        self.send(query.initial())
        while not query.receive(self.read_message()):
            pass
        return query

    def query(self, sql):
        """Run one simple-protocol statement; return its list of QueryResult."""
        query = self._run_query(sql)
        if query.copy_both:
            self.in_copy_both = True
            raise pgwire.ProtocolError("use start_replication for %r" % sql)
        return query.results

    def start_replication(self, slot_name, start_lsn=0, options=None):
        query = self._run_query(
            pgwire.start_replication_sql(slot_name, start_lsn, options))
        if not query.copy_both:
            raise pgwire.ProtocolError("server did not start streaming")
        self.in_copy_both = True

    def send_status(self, write_lsn, flush_lsn, apply_lsn, reply=False):
        payload = pgwire.standby_status_update(
            write_lsn, flush_lsn, apply_lsn, pgwire.pg_timestamp(time.time()), reply)
        self.send(pgwire.copy_data_message(payload))

    def abort(self):
        if not self.closed:
            self.closed = True
            self._sock.close()

    def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            self.send(pgwire.terminate_message())
        except Exception:
            pass
        self._sock.close()


def _is_retryable(error):
    if isinstance(error, pgwire.ServerError):
        return (error.sqlstate or "")[:2] in RETRYABLE_SQLSTATE_CLASSES
    return isinstance(error, OSError)


class LogicStreamReader(object):
    """Blocking logical-replication reader over the :mod:`pgwire` core.

    ``fetchone()`` returns the next non-empty list of row events.  By default
    it returns None as soon as no complete message is waiting, so iteration
    stops when the stream is idle; with ``blocking=True`` it waits on the
    socket until events arrive.  ``fetchone(timeout=...)`` waits at most that
    long.  While it is being called the reader answers server keepalives and
    sends flush feedback every ``status_interval`` seconds.  Connection
    failures reconnect with exponential backoff and resume from the last
    flushed LSN.
    """

    def __init__(self,
                 connection_settings,
                 only_events=None,
                 ignored_events=None,
                 only_tables=None,
                 ignored_tables=None,
                 only_schemas=None,
                 ignored_schemas=None,
                 start_lsn=0,
                 slot_name=None,
                 use_add_table_option=True,
                 blocking=False,
                 status_interval=10.0,
                 ssl_context=None,
                 ):
        if not slot_name:
            raise ValueError("slot_name is required")
        self.connection_settings = connection_settings
        self.settings = ConnectionSettings(connection_settings)
        self.slot_name = slot_name
        self.blocking = blocking
        self.only_tables = only_tables
        self.ignored_tables = ignored_tables
        self.only_schemas = only_schemas
        self.ignored_schemas = ignored_schemas
        self.allowed_events = self.allowed_event_list(only_events, ignored_events)
        self.add_table_str = wal2json.add_tables_option(only_schemas, only_tables)
        self.use_add_table_option = use_add_table_option
        self.status_interval = status_interval
        self.ssl_context = ssl_context
        self.start_lsn = start_lsn
        self.flush_lsn = start_lsn
        self.last_flush_lsn = start_lsn
        self.next_lsn = start_lsn
        self.stream_errors = 0  # consecutive failures; drives backoff
        self.connection = None
        self.closed = False
        self._stream = None
        self._sent = [0, 0, 0]  # write, flush, apply already reported
        self._next_status = 0.0

    def allowed_event_list(self, only_events, ignored_events):
        return wal2json.allowed_event_list(only_events, ignored_events)

    def replication_options(self):
        options = {"include-lsn": True}
        if self.use_add_table_option and self.add_table_str:
            options["add-tables"] = self.add_table_str
        return options

    def connect_to_stream(self):
        connection = PgConnection.connect(
            self.settings, replication="database", ssl_context=self.ssl_context)
        try:
            connection.start_replication(
                self.slot_name, self.flush_lsn, self.replication_options())
        except BaseException:
            connection.abort()
            raise
        self.connection = connection
        self._stream = pgwire.ReplicationStream()
        self._next_status = time.monotonic() + self.status_interval

    def close(self):
        self.closed = True
        connection = self.connection
        self.connection = None
        if connection is not None:
            connection.close()

    def __enter__(self):
        return self

    def __exit__(self, exc_type, exc, tb):
        self.close()

    def __iter__(self):
        return iter(self.fetchone, None)

    def _send_status(self, reply=False):
        self.connection.send_status(
            self._sent[0], self._sent[1], self._sent[2], reply)
        self._next_status = time.monotonic() + self.status_interval

    def send_feedback(self, lsn=None, keep_live=False):
        """Confirm ``lsn`` (default: the current flush position) to the server."""
        if self.connection is None:
            self.connect_to_stream()
        if keep_live:
            self._send_status(reply=True)
            return
        if lsn is None:
            lsn = self.flush_lsn
        if lsn < self.last_flush_lsn:
            self._send_status(reply=True)
            return
        if lsn > self._sent[0]:
            self._sent[0] = lsn
        if lsn > self._sent[1]:
            self._sent[1] = lsn
        self._send_status()
        self.last_flush_lsn = lsn
        self.flush_lsn = lsn

    def _recover(self, error):
        if self.closed or not _is_retryable(error):
            raise error
        self.stream_errors += 1
        delay = min(30.0, float(2 ** self.stream_errors))
        logger.warning("replication stream error: %s; reconnecting in %.1fs", error, delay)
        connection = self.connection
        self.connection = None
        if connection is not None:
            connection.abort()
        time.sleep(delay)

    def fetchone(self, timeout=None):
        """Return the next list of row events, or None when none arrived in time."""
        if timeout is None and not self.blocking:
            timeout = 0.0
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self.closed:
                return None
            try:
                if self.connection is None:
                    self.connect_to_stream()
                    self.stream_errors = 0
                events, received = self._step(deadline)
            except Exception as error:
                self._recover(error)
                continue
            if events is not None:
                return events
            if not received and deadline is not None and time.monotonic() >= deadline:
                return None

    def _step(self, deadline):
        """Handle at most one backend message.

        Return the row events it produced (or None) and whether a message
        arrived.
        """
        now = time.monotonic()
        if now >= self._next_status:
            # Periodic feedback; while idle this advances the slot to the end
            # of the last decoded transaction.
            self.send_feedback(max(self.next_lsn, self.flush_lsn))
            now = time.monotonic()
        wait = self._next_status - now
        if deadline is not None:
            wait = min(wait, deadline - now)
        message = self.connection.read_message(max(0.0, wait))
        if message is None:
            return None, False
        record = self._stream.receive(message)
        if self._stream.ended:
            raise ConnectionError("server ended the replication stream")
        if isinstance(record, pgwire.PrimaryKeepalive):
            if record.reply_requested:
                self._send_status()
            return None, True
        if isinstance(record, pgwire.XLogData):
            return self._handle_xlog(record), True
        return None, True

    def _handle_xlog(self, record):
        if record.data_start > self.flush_lsn:
            self.flush_lsn = record.data_start
        self.next_lsn, changes = wal2json.decode_payload(record.data)
        if not changes:
            # the transaction carried no row changes; confirm its position
            self.send_feedback(self.flush_lsn)
            return None
        wrapper = EventWrapper(
            changes,
            self.allowed_events,
            self.only_tables,
            self.ignored_tables,
            self.only_schemas,
            self.ignored_schemas)
        if not wrapper.events:
            return None
        return wrapper.events
