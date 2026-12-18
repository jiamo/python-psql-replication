# -*- coding: utf-8 -*-
"""asyncio logical-replication client built on the sans-I/O :mod:`pgwire` core.

It needs only ``asyncio.open_connection`` streams, so the same code runs on
CPython's asyncio and on pcc's native asyncio.  psycopg2 is not used.
"""

import asyncio
import logging
import time

from . import pgwire
from . import wal2json
from .packet import EventWrapper

logger = logging.getLogger(__name__)

SSL_MODES = ("disable", "prefer", "require", "verify-ca", "verify-full")

# SQLSTATE classes worth reconnecting for: connection exceptions, insufficient
# resources, object in use (e.g. 55006 replication slot is active) and
# operator intervention (e.g. 57P01 admin shutdown).
RETRYABLE_SQLSTATE_CLASSES = ("08", "53", "55", "57")

_READ_CHUNK = 65536


def parse_dsn(dsn):
    """Parse a libpq keyword/value string such as ``"host=h port=5432 user=u"``.

    Values may be single-quoted; backslash escapes a quote or a backslash.
    A dict is returned unchanged (copied).
    """
    if isinstance(dsn, dict):
        return dict(dsn)
    result = {}
    i = 0
    n = len(dsn)
    while i < n:
        while i < n and dsn[i].isspace():
            i += 1
        if i >= n:
            break
        start = i
        while i < n and dsn[i] != "=" and not dsn[i].isspace():
            i += 1
        key = dsn[start:i]
        while i < n and dsn[i].isspace():
            i += 1
        if i >= n or dsn[i] != "=" or not key:
            raise ValueError("invalid connection string near %r" % dsn[start:])
        i += 1
        while i < n and dsn[i].isspace():
            i += 1
        chars = []
        if i < n and dsn[i] == "'":
            i += 1
            while True:
                if i >= n:
                    raise ValueError("unterminated quoted value for %r" % key)
                ch = dsn[i]
                if ch == "\\" and i + 1 < n:
                    chars.append(dsn[i + 1])
                    i += 2
                elif ch == "'":
                    i += 1
                    break
                else:
                    chars.append(ch)
                    i += 1
        else:
            while i < n and not dsn[i].isspace():
                if dsn[i] == "\\" and i + 1 < n:
                    chars.append(dsn[i + 1])
                    i += 2
                else:
                    chars.append(dsn[i])
                    i += 1
        result[key] = "".join(chars)
    return result


class ConnectionSettings(object):
    """Normalized libpq-style settings (TCP only)."""

    def __init__(self, settings):
        values = parse_dsn(settings)
        self.host = values.get("host") or "localhost"
        self.port = int(values.get("port") or 5432)
        self.user = values.get("user")
        if not self.user:
            raise ValueError("connection settings need a user")
        self.password = values.get("password")
        self.dbname = values.get("dbname") or self.user
        self.application_name = values.get("application_name")
        self.sslmode = values.get("sslmode") or "prefer"
        if self.sslmode not in SSL_MODES:
            raise ValueError("unsupported sslmode %r" % self.sslmode)
        self.sslrootcert = values.get("sslrootcert")
        timeout = values.get("connect_timeout")
        self.connect_timeout = float(timeout) if timeout else None


def _tls_context(settings):
    import ssl  # only needed when TLS is negotiated

    if settings.sslmode in ("verify-ca", "verify-full"):
        context = ssl.create_default_context(cafile=settings.sslrootcert)
        context.check_hostname = settings.sslmode == "verify-full"
        return context
    # libpq's prefer/require encrypt without verifying the certificate.
    context = ssl.create_default_context()
    context.check_hostname = False
    context.verify_mode = ssl.CERT_NONE
    return context


async def _negotiate_tls(reader, writer, settings, ssl_context):
    writer.write(pgwire.ssl_request())
    await writer.drain()
    answer = await reader.readexactly(1)
    if answer == b"N":
        if settings.sslmode != "prefer":
            raise ConnectionError(
                "server does not support SSL, but sslmode=%s" % settings.sslmode)
        return
    if answer != b"S":
        raise pgwire.ProtocolError("unexpected SSLRequest answer %r" % answer)
    # Bytes after 'S' but before the TLS handshake would be read later as if
    # they were encrypted (CVE-2021-23222); refuse them.
    if getattr(reader, "_buffer", None):
        raise pgwire.ProtocolError("server sent unencrypted data after accepting SSL")
    if not hasattr(writer, "start_tls"):
        raise NotImplementedError(
            "TLS needs asyncio StreamWriter.start_tls (CPython 3.11+); "
            "use sslmode=disable on this runtime")
    context = ssl_context if ssl_context is not None else _tls_context(settings)
    await writer.start_tls(context, server_hostname=settings.host)


async def open_stream(settings, ssl_context=None):
    """Open a TCP stream and negotiate TLS according to ``settings.sslmode``."""
    reader, writer = await asyncio.open_connection(settings.host, settings.port)
    if settings.sslmode == "disable":
        return reader, writer
    try:
        await _negotiate_tls(reader, writer, settings, ssl_context)
    except BaseException:
        writer.close()
        raise
    return reader, writer


class PgConnection(object):
    """A minimal PostgreSQL connection: startup, simple queries and COPY BOTH."""

    def __init__(self, reader, writer):
        self._reader = reader
        self._writer = writer
        self._decoder = pgwire.MessageDecoder()
        self.parameters = {}
        self.backend_key = None
        self.auth_method = None
        self.in_copy_both = False
        self.closed = False

    @classmethod
    async def connect(cls, settings, replication=None, ssl_context=None):
        if not isinstance(settings, ConnectionSettings):
            settings = ConnectionSettings(settings)
        if settings.connect_timeout:
            return await asyncio.wait_for(
                cls._connect(settings, replication, ssl_context), settings.connect_timeout)
        return await cls._connect(settings, replication, ssl_context)

    @classmethod
    async def _connect(cls, settings, replication, ssl_context):
        reader, writer = await open_stream(settings, ssl_context)
        connection = cls(reader, writer)
        try:
            await connection._startup(settings, replication)
        except BaseException:
            connection.abort()
            raise
        return connection

    async def _startup(self, settings, replication):
        handshake = pgwire.StartupHandshake(
            settings.user, database=settings.dbname, password=settings.password,
            replication=replication, application_name=settings.application_name)
        await self.send(handshake.initial())
        while not handshake.done:
            reply = handshake.receive(await self.read_message())
            if reply:
                await self.send(reply)
        self.parameters = handshake.parameters
        self.backend_key = handshake.backend_key
        self.auth_method = handshake.auth_method

    async def send(self, data):
        self._writer.write(data)
        await self._writer.drain()

    async def read_message(self):
        """Return the next backend message, waiting for socket readability."""
        while True:
            message = self._decoder.next_message()
            if message is not None:
                return message
            data = await self._reader.read(_READ_CHUNK)
            if not data:
                raise ConnectionError("server closed the connection")
            self._decoder.feed(data)

    async def _run_query(self, sql):
        if self.in_copy_both:
            raise pgwire.ProtocolError("connection is streaming replication")
        query = pgwire.SimpleQuery(sql)
        await self.send(query.initial())
        while not query.receive(await self.read_message()):
            pass
        return query

    async def query(self, sql):
        """Run one simple-protocol statement; return its list of QueryResult."""
        query = await self._run_query(sql)
        if query.copy_both:
            self.in_copy_both = True
            raise pgwire.ProtocolError("use start_replication for %r" % sql)
        return query.results

    async def start_replication(self, slot_name, start_lsn=0, options=None):
        query = await self._run_query(
            pgwire.start_replication_sql(slot_name, start_lsn, options))
        if not query.copy_both:
            raise pgwire.ProtocolError("server did not start streaming")
        self.in_copy_both = True

    async def send_status(self, write_lsn, flush_lsn, apply_lsn, reply=False):
        payload = pgwire.standby_status_update(
            write_lsn, flush_lsn, apply_lsn, pgwire.pg_timestamp(time.time()), reply)
        await self.send(pgwire.copy_data_message(payload))

    def abort(self):
        if not self.closed:
            self.closed = True
            self._writer.close()

    async def close(self):
        if self.closed:
            return
        self.closed = True
        try:
            self._writer.write(pgwire.terminate_message())
            await self._writer.drain()
        except Exception:
            pass
        self._writer.close()
        try:
            await self._writer.wait_closed()
        except Exception:
            pass


def _is_retryable(error):
    if isinstance(error, pgwire.ServerError):
        return (error.sqlstate or "")[:2] in RETRYABLE_SQLSTATE_CLASSES
    return isinstance(error, (OSError, ConnectionError, asyncio.IncompleteReadError))


class AsyncLogicStreamReader(object):
    """asyncio counterpart of :class:`ppsqlreplication.LogicStreamReader`.

    ``await fetchone()`` returns the next non-empty list of row events.  While
    the stream is idle it waits on socket readability (no sleep polling),
    answers server keepalives and sends flush feedback every
    ``status_interval`` seconds.  ``fetchone(timeout=...)`` returns None when
    nothing arrives in time.  Connection failures reconnect with exponential
    backoff and resume from the last flushed LSN.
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
                 status_interval=10.0,
                 ssl_context=None,
                 ):
        if not slot_name:
            raise ValueError("slot_name is required")
        self.settings = ConnectionSettings(connection_settings)
        self.slot_name = slot_name
        self.only_tables = only_tables
        self.ignored_tables = ignored_tables
        self.only_schemas = only_schemas
        self.ignored_schemas = ignored_schemas
        self.allowed_events = wal2json.allowed_event_list(only_events, ignored_events)
        self.add_table_str = wal2json.add_tables_option(only_schemas, only_tables)
        self.use_add_table_option = use_add_table_option
        self.status_interval = status_interval
        self.ssl_context = ssl_context
        self.start_lsn = start_lsn
        self.flush_lsn = start_lsn
        self.last_flush_lsn = start_lsn
        self.next_lsn = start_lsn
        self.stream_errors = 0
        self.connection = None
        self.closed = False
        self._stream = None
        self._sent = [0, 0, 0]  # write, flush, apply already reported
        self._next_status = 0.0

    def replication_options(self):
        options = {"include-lsn": True}
        if self.use_add_table_option and self.add_table_str:
            options["add-tables"] = self.add_table_str
        return options

    async def connect_to_stream(self):
        connection = await PgConnection.connect(
            self.settings, replication="database", ssl_context=self.ssl_context)
        try:
            await connection.start_replication(
                self.slot_name, self.flush_lsn, self.replication_options())
        except BaseException:
            connection.abort()
            raise
        self.connection = connection
        self._stream = pgwire.ReplicationStream()
        self._next_status = time.monotonic() + self.status_interval

    async def close(self):
        self.closed = True
        connection = self.connection
        self.connection = None
        if connection is not None:
            await connection.close()

    async def __aenter__(self):
        return self

    async def __aexit__(self, exc_type, exc, tb):
        await self.close()

    def __aiter__(self):
        return self

    async def __anext__(self):
        if self.closed:
            raise StopAsyncIteration
        return await self.fetchone()

    async def _send_status(self, reply=False):
        await self.connection.send_status(
            self._sent[0], self._sent[1], self._sent[2], reply)
        self._next_status = time.monotonic() + self.status_interval

    async def send_feedback(self, lsn=None, keep_live=False):
        """Confirm ``lsn`` (default: the current flush position) to the server."""
        if self.connection is None:
            await self.connect_to_stream()
        if keep_live:
            await self._send_status(reply=True)
            return
        if lsn is None:
            lsn = self.flush_lsn
        if lsn < self.last_flush_lsn:
            await self._send_status(reply=True)
            return
        if lsn > self._sent[0]:
            self._sent[0] = lsn
        if lsn > self._sent[1]:
            self._sent[1] = lsn
        await self._send_status()
        self.last_flush_lsn = lsn
        self.flush_lsn = lsn

    async def _recover(self, error):
        if self.closed or not _is_retryable(error):
            raise error
        self.stream_errors += 1
        delay = min(30.0, float(2 ** self.stream_errors))
        logger.warning("replication stream error: %s; reconnecting in %.1fs", error, delay)
        connection = self.connection
        self.connection = None
        if connection is not None:
            connection.abort()
        await asyncio.sleep(delay)

    async def fetchone(self, timeout=None):
        """Return the next list of row events, or None after ``timeout`` seconds."""
        deadline = None if timeout is None else time.monotonic() + timeout
        while True:
            if self.closed:
                return None
            try:
                if self.connection is None:
                    await self.connect_to_stream()
                    self.stream_errors = 0
                events = await self._step(deadline)
            except asyncio.CancelledError:
                raise
            except Exception as error:
                await self._recover(error)
                continue
            if events is not None:
                return events
            if deadline is not None and time.monotonic() >= deadline:
                return None

    async def _step(self, deadline):
        """Handle at most one backend message; return events or None."""
        now = time.monotonic()
        if now >= self._next_status:
            # Periodic feedback; while idle this advances the slot to the end
            # of the last decoded transaction, like the psycopg2 reader.
            await self.send_feedback(max(self.next_lsn, self.flush_lsn))
            now = time.monotonic()
        wait = self._next_status - now
        if deadline is not None:
            wait = min(wait, deadline - now)
        if wait <= 0:
            return None
        try:
            message = await asyncio.wait_for(self.connection.read_message(), wait)
        except asyncio.TimeoutError:
            return None
        record = self._stream.receive(message)
        if self._stream.ended:
            raise ConnectionError("server ended the replication stream")
        if isinstance(record, pgwire.PrimaryKeepalive):
            if record.reply_requested:
                await self._send_status()
            return None
        if isinstance(record, pgwire.XLogData):
            return await self._handle_xlog(record)
        return None

    async def _handle_xlog(self, record):
        if record.data_start > self.flush_lsn:
            self.flush_lsn = record.data_start
        self.next_lsn, changes = wal2json.decode_payload(record.data)
        if not changes:
            # seem like last wal have finished we send it
            await self.send_feedback(self.flush_lsn)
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
