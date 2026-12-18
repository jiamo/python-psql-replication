"""Offline tests for the asyncio reader against the scripted fake backend."""

import asyncio
import os
import shutil
import ssl
import subprocess
import sys

import pytest

from ppsqlreplication import aio, pgwire
from ppsqlreplication.row_event import DeleteRowEvent, UpdateRowEvent, WriteRowEvent
from ppsqlreplication.util import str_lsn_to_int

from fake_pg import (
    FakeBackend, delete_change, insert_change, keepalive, update_change,
    wal2json_frame, xlog,
)


def run(coro):
    return asyncio.run(asyncio.wait_for(coro, 20))


async def with_backend(backend, body):
    await backend.start()
    try:
        return await body(backend)
    finally:
        await backend.stop()


def txn_frame(data_start, nextlsn, *changes):
    return xlog(data_start, wal2json_frame(nextlsn, changes))


@pytest.fixture
def no_backoff(monkeypatch):
    delays = []
    real_sleep = asyncio.sleep

    async def fake_sleep(delay, *args, **kwargs):
        delays.append(delay)
        await real_sleep(0)

    monkeypatch.setattr(aio.asyncio, "sleep", fake_sleep)
    return delays


# -- settings ----------------------------------------------------------------

def test_parse_dsn_keyword_values():
    assert aio.parse_dsn("host=h port=5433  user=u password='a b\\'c' dbname = d") == {
        "host": "h", "port": "5433", "user": "u", "password": "a b'c", "dbname": "d"}
    assert aio.parse_dsn({"user": "x"}) == {"user": "x"}
    assert aio.parse_dsn("password=p\\ q") == {"password": "p q"}
    with pytest.raises(ValueError):
        aio.parse_dsn("host")
    with pytest.raises(ValueError):
        aio.parse_dsn("password='open")


def test_connection_settings_defaults_and_validation():
    settings = aio.ConnectionSettings("user=u")
    assert (settings.host, settings.port, settings.dbname, settings.sslmode) == (
        "localhost", 5432, "u", "prefer")
    with pytest.raises(ValueError):
        aio.ConnectionSettings("host=h")
    with pytest.raises(ValueError):
        aio.ConnectionSettings("user=u sslmode=allow")


def test_reader_requires_slot_name():
    with pytest.raises(ValueError):
        aio.AsyncLogicStreamReader("user=u")


# -- connection --------------------------------------------------------------

@pytest.mark.parametrize("method", ["trust", "password", "md5", "scram"])
def test_connect_authenticates_and_queries(method):
    backend = FakeBackend(auth_method=method, query_results={
        "SELECT 1 AS one": (["one"], [[1]]),
        "SELECT broken": {"code": "42703", "message": "no column"},
    })

    async def body(backend):
        connection = await aio.PgConnection.connect(backend.dsn())
        assert connection.auth_method == ("password" if method == "password" else
                                          "scram-sha-256" if method == "scram" else method)
        assert connection.parameters["server_version"] == "15.4"
        results = await connection.query("SELECT 1 AS one")
        assert results[0].dicts() == [{"one": "1"}]
        with pytest.raises(pgwire.ServerError, match="42703"):
            await connection.query("SELECT broken")
        # the connection stays usable after an error
        assert (await connection.query("SELECT 1 AS one"))[0].rows == [["1"]]
        await connection.close()
        await asyncio.sleep(0.05)
        session = backend.sessions[0]
        assert session.params["user"] == "u" and session.params["database"] == "d"
        assert "replication" not in session.params
        assert session.terminated

    run(with_backend(backend, body))


@pytest.mark.parametrize("method", ["password", "md5", "scram"])
def test_wrong_password_is_rejected(method):
    backend = FakeBackend(auth_method=method)

    async def body(backend):
        with pytest.raises(pgwire.ServerError) as info:
            await aio.PgConnection.connect(backend.dsn(password="wrong"))
        assert info.value.sqlstate == "28P01"

    run(with_backend(backend, body))


# -- streaming ---------------------------------------------------------------

def test_reader_streams_insert_update_delete():
    frame = txn_frame(0x100, "0/200",
                      insert_change("t", 1, "a"), update_change("t", 1, "b"),
                      delete_change("t", 1))
    backend = FakeBackend(auth_method="scram", scripts=[[("frame", frame)]])

    async def body(backend):
        reader = aio.AsyncLogicStreamReader(
            backend.dsn(), slot_name='my"slot', start_lsn=0x50)
        try:
            events = await reader.fetchone()
        finally:
            await reader.close()
        assert [type(e) for e in events] == [WriteRowEvent, UpdateRowEvent, DeleteRowEvent]
        assert events[0].row == {"values": {"id": 1, "data": "a"}}
        assert events[1].row == {"after_values": {"id": 1, "data": "b"},
                                 "before_values": {"id": 1}}
        assert events[2].row == {"values": {"id": 1}}
        assert (reader.flush_lsn, reader.next_lsn) == (0x100, 0x200)
        session = backend.sessions[0]
        assert session.params["replication"] == "database"
        assert session.queries == [
            'START_REPLICATION SLOT "my""slot" LOGICAL 0/50 ("include-lsn" \'true\')']

    run(with_backend(backend, body))


def test_reader_applies_filters_and_add_tables():
    skipped = txn_frame(0x100, "0/180", insert_change("other", 1, "x"))
    wanted = txn_frame(0x200, "0/280", insert_change("t", 2, "y"),
                       delete_change("t", 3, schema="private"))
    backend = FakeBackend(scripts=[[("frame", skipped), ("frame", wanted)]])

    async def body(backend):
        reader = aio.AsyncLogicStreamReader(
            backend.dsn(), slot_name="s", only_tables=["t"], only_schemas=["public"],
            ignored_events=[UpdateRowEvent])
        try:
            events = await reader.fetchone()
        finally:
            await reader.close()
        assert [(type(e), e.table) for e in events] == [(WriteRowEvent, "t")]
        assert backend.sessions[0].queries[0].endswith(
            '("include-lsn" \'true\', "add-tables" \'public.t\')')

    run(with_backend(backend, body))


def test_reader_reassembles_frames_split_byte_by_byte():
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "split"))
    backend = FakeBackend(scripts=[[("slow_frame", frame)]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(backend.dsn(), slot_name="s") as reader:
            events = await reader.fetchone()
        assert events[0].row["values"]["data"] == "split"

    run(with_backend(backend, body))


def test_reader_answers_keepalive_that_requests_reply():
    frame = txn_frame(0x300, "0/400", insert_change("t", 1, "after-keepalive"))
    backend = FakeBackend(scripts=[[
        ("frame", keepalive(0x250, True)), ("wait_status", 1), ("frame", frame)]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(
                backend.dsn(), slot_name="s", status_interval=60) as reader:
            events = await reader.fetchone()
        assert events[0].row["values"]["data"] == "after-keepalive"
        first = backend.sessions[0].statuses[0]
        assert not first.reply

    run(with_backend(backend, body))


def test_empty_transaction_sends_flush_feedback():
    empty = txn_frame(0x500, "0/600")
    frame = txn_frame(0x700, "0/800", insert_change("t", 1, "x"))
    backend = FakeBackend(scripts=[[("frame", empty), ("wait_status", 1), ("frame", frame)]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(
                backend.dsn(), slot_name="s", status_interval=60) as reader:
            await reader.fetchone()
        status = backend.sessions[0].statuses[0]
        assert (status.write_lsn, status.flush_lsn) == (0x500, 0x500)

    run(with_backend(backend, body))


def test_idle_reader_times_out_and_sends_periodic_feedback():
    frame = txn_frame(0x100, "0/1F0", insert_change("t", 1, "x"))
    backend = FakeBackend(scripts=[[("frame", frame)]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(
                backend.dsn(), slot_name="s", status_interval=0.05) as reader:
            assert await reader.fetchone() is not None
            started = asyncio.get_running_loop().time()
            assert await reader.fetchone(timeout=0.3) is None
            elapsed = asyncio.get_running_loop().time() - started
            assert 0.25 <= elapsed < 2.0
        statuses = backend.sessions[0].statuses
        assert len(statuses) >= 2
        # idle feedback advances to the end of the last decoded transaction
        assert statuses[-1].flush_lsn == 0x1F0
        assert reader.flush_lsn == 0x1F0

    run(with_backend(backend, body))


def test_fetchone_timeout_without_feedback_when_interval_is_long():
    backend = FakeBackend(scripts=[[]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(
                backend.dsn(), slot_name="s", status_interval=60) as reader:
            assert await reader.fetchone(timeout=0.1) is None
        assert backend.sessions[0].statuses == []

    run(with_backend(backend, body))


def test_explicit_feedback_and_keep_live():
    backend = FakeBackend(scripts=[[]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(
                backend.dsn(), slot_name="s", status_interval=60) as reader:
            await reader.send_feedback(0x900)
            await reader.send_feedback(0x100)  # older than confirmed: reply only
            await reader.send_feedback(keep_live=True)
            await backend.wait_statuses(backend.sessions[0], 3)
        statuses = backend.sessions[0].statuses
        assert [(s.flush_lsn, s.reply) for s in statuses] == [
            (0x900, False), (0x900, True), (0x900, True)]
        assert reader.flush_lsn == 0x900

    run(with_backend(backend, body))


def test_async_iteration_stops_after_close():
    frames = [("frame", txn_frame(0x100 * i, "0/%X" % (0x100 * i + 1), insert_change("t", i, "v")))
              for i in range(1, 4)]
    backend = FakeBackend(scripts=[frames])

    async def body(backend):
        reader = aio.AsyncLogicStreamReader(backend.dsn(), slot_name="s")
        seen = []
        async for events in reader:
            seen.append(events[0].row["values"]["id"])
            if len(seen) == 3:
                await reader.close()
        assert seen == [1, 2, 3]

    run(with_backend(backend, body))


# -- errors and reconnects ---------------------------------------------------

def test_missing_slot_is_raised_not_retried(no_backoff):
    backend = FakeBackend(start_errors=[{"code": "42704", "message": "slot does not exist"}])

    async def body(backend):
        reader = aio.AsyncLogicStreamReader(backend.dsn(), slot_name="nope")
        with pytest.raises(pgwire.ServerError, match="42704"):
            await reader.fetchone()
        assert no_backoff == []

    run(with_backend(backend, body))


def test_active_slot_is_retried_with_backoff(no_backoff):
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "x"))
    backend = FakeBackend(
        start_errors=[{"code": "55006", "message": "slot is active"}, None],
        scripts=[[], [("frame", frame)]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(backend.dsn(), slot_name="s") as reader:
            events = await reader.fetchone()
        assert events[0].row["values"]["id"] == 1
        assert no_backoff == [2.0]
        assert len(backend.sessions) == 2

    run(with_backend(backend, body))


def test_dropped_connection_reconnects_from_flush_lsn(no_backoff):
    first = txn_frame(0x100, "0/200", insert_change("t", 1, "a"))
    second = txn_frame(0x300, "0/400", insert_change("t", 2, "b"))
    backend = FakeBackend(scripts=[[("frame", first), ("drop",)], [("frame", second)]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(
                backend.dsn(), slot_name="s", start_lsn=0x10) as reader:
            one = await reader.fetchone()
            two = await reader.fetchone()
        assert [one[0].row["values"]["id"], two[0].row["values"]["id"]] == [1, 2]
        assert backend.sessions[0].queries[0].endswith("LOGICAL 0/10 (\"include-lsn\" 'true')")
        assert backend.sessions[1].queries[0].endswith("LOGICAL 0/100 (\"include-lsn\" 'true')")
        assert no_backoff == [2.0]
        assert reader.stream_errors == 0

    run(with_backend(backend, body))


def test_server_ending_copy_reconnects(no_backoff):
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "a"))
    backend = FakeBackend(scripts=[[("end",)], [("frame", frame)]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(backend.dsn(), slot_name="s") as reader:
            events = await reader.fetchone()
        assert events[0].row["values"]["id"] == 1
        assert len(backend.sessions) == 2

    run(with_backend(backend, body))


def test_non_json_frame_without_nextlsn_raises():
    backend = FakeBackend(scripts=[[("frame", xlog(0x100, b"garbage"))]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(backend.dsn(), slot_name="s") as reader:
            with pytest.raises(aio.wal2json.WalJsonError):
                await reader.fetchone()

    run(with_backend(backend, body))


# -- import isolation --------------------------------------------------------

def test_aio_import_does_not_load_psycopg2():
    code = ("import sys; import ppsqlreplication.aio; "
            "from ppsqlreplication import AsyncLogicStreamReader; "
            "sys.exit(1 if 'psycopg2' in sys.modules else 0)")
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    result = subprocess.run([sys.executable, "-c", code], cwd=root,
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr


# -- TLS (CPython) -----------------------------------------------------------

@pytest.fixture(scope="module")
def server_tls(tmp_path_factory):
    if shutil.which("openssl") is None:
        pytest.skip("openssl CLI not available to create a test certificate")
    directory = tmp_path_factory.mktemp("tls")
    cert = directory / "cert.pem"
    key = directory / "key.pem"
    subprocess.run(
        ["openssl", "req", "-x509", "-newkey", "rsa:2048", "-nodes", "-days", "1",
         "-subj", "/CN=localhost", "-keyout", str(key), "-out", str(cert)],
        check=True, capture_output=True)
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.load_cert_chain(str(cert), str(key))
    return context, str(cert)


def test_sslmode_disable_never_sends_ssl_request():
    backend = FakeBackend()

    async def body(backend):
        connection = await aio.PgConnection.connect(backend.dsn(sslmode="disable"))
        await connection.close()
        assert not backend.sessions[0].ssl_requested

    run(with_backend(backend, body))


def test_sslmode_prefer_falls_back_to_plaintext_on_n():
    backend = FakeBackend(ssl_answer=b"N", auth_method="scram")

    async def body(backend):
        connection = await aio.PgConnection.connect(backend.dsn(sslmode="prefer"))
        await connection.close()
        session = backend.sessions[0]
        assert session.ssl_requested and not session.tls and session.auth_ok

    run(with_backend(backend, body))


@pytest.mark.parametrize("mode", ["require", "verify-ca", "verify-full"])
def test_sslmode_require_fails_on_n(mode):
    backend = FakeBackend(ssl_answer=b"N")

    async def body(backend):
        with pytest.raises(ConnectionError, match="does not support SSL"):
            await aio.PgConnection.connect(backend.dsn(sslmode=mode))

    run(with_backend(backend, body))


needs_start_tls = pytest.mark.skipif(
    not hasattr(asyncio.StreamWriter, "start_tls"), reason="needs Python 3.11+")


@needs_start_tls
@pytest.mark.parametrize("mode", ["prefer", "require"])
def test_tls_upgrade_then_scram_and_stream(server_tls, mode):
    context, _ = server_tls
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "over-tls"))
    backend = FakeBackend(ssl_answer=b"S", server_ssl_context=context,
                          auth_method="scram", scripts=[[("frame", frame)]])

    async def body(backend):
        async with aio.AsyncLogicStreamReader(
                backend.dsn(sslmode=mode), slot_name="s") as reader:
            events = await reader.fetchone()
        assert events[0].row["values"]["data"] == "over-tls"
        assert backend.sessions[0].tls and backend.sessions[0].auth_ok

    run(with_backend(backend, body))


@needs_start_tls
def test_verify_full_checks_certificate(server_tls):
    context, cert = server_tls
    backend = FakeBackend(ssl_answer=b"S", server_ssl_context=context)

    async def body(backend):
        # the certificate is for CN=localhost, so 127.0.0.1 fails verify-full
        with pytest.raises(ssl.SSLError):
            await aio.PgConnection.connect(
                backend.dsn(sslmode="verify-full", sslrootcert=cert))
        connection = await aio.PgConnection.connect(
            backend.dsn(sslmode="verify-ca", sslrootcert=cert))
        await connection.close()
        assert backend.sessions[-1].tls

    run(with_backend(backend, body))


def test_unencrypted_bytes_after_s_are_refused(server_tls):
    context, _ = server_tls
    backend = FakeBackend(ssl_answer=b"S", server_ssl_context=context,
                          after_ssl_answer=b"injected")

    async def body(backend):
        with pytest.raises(pgwire.ProtocolError, match="unencrypted"):
            await aio.PgConnection.connect(backend.dsn(sslmode="require"))

    run(with_backend(backend, body))


def test_tls_without_start_tls_reports_clear_error(monkeypatch, server_tls):
    context, _ = server_tls
    backend = FakeBackend(ssl_answer=b"S", server_ssl_context=context)
    real_open = asyncio.open_connection

    class NoStartTls(object):
        def __init__(self, writer):
            self._writer = writer

        def __getattr__(self, name):
            if name == "start_tls":
                raise AttributeError(name)
            return getattr(self._writer, name)

    async def open_without_start_tls(*args, **kwargs):
        reader, writer = await real_open(*args, **kwargs)
        return reader, NoStartTls(writer)

    monkeypatch.setattr(aio.asyncio, "open_connection", open_without_start_tls)

    async def body(backend):
        with pytest.raises(NotImplementedError, match="start_tls"):
            await aio.PgConnection.connect(backend.dsn(sslmode="require"))

    run(with_backend(backend, body))
