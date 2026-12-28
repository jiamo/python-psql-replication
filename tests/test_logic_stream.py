"""Offline tests for the blocking reader against the scripted fake backend.

The fake backend runs on an asyncio loop in a background thread; the reader
under test connects to it over loopback TCP with ordinary sockets.
"""

import asyncio
import shutil
import ssl
import subprocess
import threading
import time

import pytest

from ppsqlreplication import logic_stream as ls_module
from ppsqlreplication import pgwire
from ppsqlreplication.logic_stream import LogicStreamReader, PgConnection, WalJsonError
from ppsqlreplication.row_event import DeleteRowEvent, UpdateRowEvent, WriteRowEvent
from ppsqlreplication.util import str_lsn_to_int

from fake_pg import (
    FakeBackend, delete_change, insert_change, keepalive, update_change,
    wal2json_frame, xlog,
)


class Serving(object):
    """Run a FakeBackend on its own event loop thread."""

    def __init__(self, backend):
        self.backend = backend
        self.loop = asyncio.new_event_loop()
        self.thread = threading.Thread(target=self.loop.run_forever, daemon=True)

    def call(self, coro, timeout=10):
        return asyncio.run_coroutine_threadsafe(coro, self.loop).result(timeout)

    def wait_statuses(self, count, session=0):
        self.call(self.backend.wait_statuses(self.backend.sessions[session], count))
        return self.backend.sessions[session].statuses

    def __enter__(self):
        self.thread.start()
        self.call(self.backend.start())
        return self

    def __exit__(self, *exc_info):
        self.call(self.backend.stop())
        self.loop.call_soon_threadsafe(self.loop.stop)
        self.thread.join(5)
        self.loop.close()


def txn_frame(data_start, nextlsn, *changes):
    return xlog(data_start, wal2json_frame(nextlsn, changes))


@pytest.fixture
def no_backoff(monkeypatch):
    delays = []
    monkeypatch.setattr(ls_module.time, "sleep", delays.append)
    return delays


# -- construction --------------------------------------------------------------

def test_reader_requires_slot_name_and_valid_settings():
    with pytest.raises(ValueError):
        LogicStreamReader("user=u")
    with pytest.raises(ValueError):
        LogicStreamReader("host=h", slot_name="s")  # no user


def test_ctor_defaults():
    reader = LogicStreamReader("user=u", slot_name="s")
    assert reader.add_table_str == ""
    assert reader.blocking is False
    assert reader.replication_options() == {"include-lsn": True}


def test_add_tables_only_with_full_pairs():
    reader = LogicStreamReader("user=u", slot_name="s",
                               only_schemas=["public"], only_tables=["t1", "t2"])
    assert reader.replication_options()["add-tables"] == "public.t1,public.t2"
    for kwargs in ({"only_schemas": ["public"]}, {"only_tables": ["t1"]}, {}):
        reader = LogicStreamReader("user=u", slot_name="s", **kwargs)
        assert "add-tables" not in reader.replication_options()
    reader = LogicStreamReader("user=u", slot_name="s", only_schemas=["public"],
                               only_tables=["t1"], use_add_table_option=False)
    assert "add-tables" not in reader.replication_options()


# -- connection ----------------------------------------------------------------

@pytest.mark.parametrize("method", ["trust", "password", "md5", "scram"])
def test_connect_authenticates_and_queries(method):
    backend = FakeBackend(auth_method=method, query_results={
        "SELECT 1 AS one": (["one"], [[1]]),
        "SELECT broken": {"code": "42703", "message": "no column"},
    })
    with Serving(backend) as server:
        connection = PgConnection.connect(backend.dsn())
        assert connection.auth_method == ("password" if method == "password" else
                                          "scram-sha-256" if method == "scram" else method)
        assert connection.parameters["server_version"] == "15.4"
        assert connection.query("SELECT 1 AS one")[0].dicts() == [{"one": "1"}]
        with pytest.raises(pgwire.ServerError, match="42703"):
            connection.query("SELECT broken")
        assert connection.query("SELECT 1 AS one")[0].rows == [["1"]]
        connection.close()
        server.call(asyncio.sleep(0.05))
        session = backend.sessions[0]
        assert session.params["user"] == "u" and session.params["database"] == "d"
        assert "replication" not in session.params
        assert session.terminated


@pytest.mark.parametrize("method", ["password", "md5", "scram"])
def test_wrong_password_is_rejected(method):
    backend = FakeBackend(auth_method=method)
    with Serving(backend):
        with pytest.raises(pgwire.ServerError) as info:
            PgConnection.connect(backend.dsn(password="wrong"))
        assert info.value.sqlstate == "28P01"


# -- streaming -----------------------------------------------------------------

def test_reader_streams_insert_update_delete():
    frame = txn_frame(0x100, "0/200",
                      insert_change("t", 1, "a"), update_change("t", 1, "b"),
                      delete_change("t", 1))
    backend = FakeBackend(auth_method="scram", scripts=[[("frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name='my"slot', start_lsn=0x50,
                               blocking=True) as reader:
            events = reader.fetchone()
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


def test_reader_applies_filters_and_add_tables():
    skipped = txn_frame(0x100, "0/180", insert_change("other", 1, "x"))
    wanted = txn_frame(0x200, "0/280", insert_change("t", 2, "y"),
                       delete_change("t", 3, schema="private"))
    backend = FakeBackend(scripts=[[("frame", skipped), ("frame", wanted)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", only_tables=["t"],
                               only_schemas=["public"], ignored_events=[UpdateRowEvent],
                               blocking=True) as reader:
            events = reader.fetchone()
        assert [(type(e), e.table) for e in events] == [(WriteRowEvent, "t")]
        assert backend.sessions[0].queries[0].endswith(
            '("include-lsn" \'true\', "add-tables" \'public.t\')')


def test_reader_reassembles_frames_split_byte_by_byte():
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "split"))
    backend = FakeBackend(scripts=[[("slow_frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", blocking=True) as reader:
            events = reader.fetchone()
        assert events[0].row["values"]["data"] == "split"


def test_non_blocking_fetchone_returns_none_when_idle_and_iteration_stops():
    frames = [("frame", txn_frame(0x100 * i, "0/%X" % (0x100 * i + 1),
                                  insert_change("t", i, "v"))) for i in range(1, 4)]
    backend = FakeBackend(scripts=[frames + [("sleep", 0.3)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s") as reader:
            seen = []
            end = time.monotonic() + 5
            while len(seen) < 3 and time.monotonic() < end:
                for events in reader:  # stops as soon as nothing is waiting
                    seen.extend(e.row["values"]["id"] for e in events)
            assert seen == [1, 2, 3]
            started = time.monotonic()
            assert reader.fetchone() is None
            assert time.monotonic() - started < 0.5


def test_blocking_fetchone_waits_for_the_next_transaction():
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "late"))
    backend = FakeBackend(scripts=[[("sleep", 0.3), ("frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", blocking=True) as reader:
            started = time.monotonic()
            events = reader.fetchone()
            elapsed = time.monotonic() - started
        assert events[0].row["values"]["data"] == "late"
        assert elapsed >= 0.25


def test_reader_answers_keepalive_that_requests_reply():
    frame = txn_frame(0x300, "0/400", insert_change("t", 1, "after-keepalive"))
    backend = FakeBackend(scripts=[[
        ("frame", keepalive(0x250, True)), ("wait_status", 1), ("frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", status_interval=60,
                               blocking=True) as reader:
            events = reader.fetchone()
        assert events[0].row["values"]["data"] == "after-keepalive"
        assert not backend.sessions[0].statuses[0].reply


def test_empty_transaction_sends_flush_feedback():
    empty = txn_frame(0x500, "0/600")
    frame = txn_frame(0x700, "0/800", insert_change("t", 1, "x"))
    backend = FakeBackend(scripts=[[("frame", empty), ("wait_status", 1), ("frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", status_interval=60,
                               blocking=True) as reader:
            reader.fetchone()
        status = backend.sessions[0].statuses[0]
        assert (status.write_lsn, status.flush_lsn) == (0x500, 0x500)


def test_idle_reader_times_out_and_sends_periodic_feedback():
    frame = txn_frame(0x100, "0/1F0", insert_change("t", 1, "x"))
    backend = FakeBackend(scripts=[[("frame", frame)]])
    with Serving(backend) as server:
        with LogicStreamReader(backend.dsn(), slot_name="s", status_interval=0.05,
                               blocking=True) as reader:
            assert reader.fetchone() is not None
            started = time.monotonic()
            assert reader.fetchone(timeout=0.3) is None
            elapsed = time.monotonic() - started
            assert 0.25 <= elapsed < 2.0
            statuses = server.wait_statuses(2)
        # idle feedback advances to the end of the last decoded transaction
        assert statuses[-1].flush_lsn == 0x1F0
        assert reader.flush_lsn == 0x1F0


def test_fetchone_timeout_without_feedback_when_interval_is_long():
    backend = FakeBackend(scripts=[[]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", status_interval=60) as reader:
            assert reader.fetchone(timeout=0.1) is None
        assert backend.sessions[0].statuses == []


def test_explicit_feedback_and_keep_live():
    backend = FakeBackend(scripts=[[]])
    with Serving(backend) as server:
        with LogicStreamReader(backend.dsn(), slot_name="s", status_interval=60) as reader:
            reader.send_feedback(0x900)
            reader.send_feedback(0x100)  # older than confirmed: reply only
            reader.send_feedback(keep_live=True)
            statuses = server.wait_statuses(3)
        assert [(s.flush_lsn, s.reply) for s in statuses] == [
            (0x900, False), (0x900, True), (0x900, True)]
        assert reader.flush_lsn == 0x900


def test_blocking_iteration_stops_after_close():
    frames = [("frame", txn_frame(0x100 * i, "0/%X" % (0x100 * i + 1),
                                  insert_change("t", i, "v"))) for i in range(1, 4)]
    backend = FakeBackend(scripts=[frames])
    with Serving(backend):
        reader = LogicStreamReader(backend.dsn(), slot_name="s", blocking=True)
        seen = []
        for events in reader:
            seen.append(events[0].row["values"]["id"])
            if len(seen) == 3:
                reader.close()
        assert seen == [1, 2, 3]


# -- errors and reconnects -----------------------------------------------------

def test_missing_slot_is_raised_not_retried(no_backoff):
    backend = FakeBackend(start_errors=[{"code": "42704", "message": "slot does not exist"}])
    with Serving(backend):
        reader = LogicStreamReader(backend.dsn(), slot_name="nope")
        with pytest.raises(pgwire.ServerError, match="42704"):
            reader.fetchone()
        assert no_backoff == []


def test_active_slot_is_retried_with_backoff(no_backoff):
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "x"))
    backend = FakeBackend(
        start_errors=[{"code": "55006", "message": "slot is active"}, None],
        scripts=[[], [("frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", blocking=True) as reader:
            events = reader.fetchone()
        assert events[0].row["values"]["id"] == 1
        assert no_backoff == [2.0]
        assert len(backend.sessions) == 2


def test_dropped_connection_reconnects_from_flush_lsn(no_backoff):
    first = txn_frame(0x100, "0/200", insert_change("t", 1, "a"))
    second = txn_frame(0x300, "0/400", insert_change("t", 2, "b"))
    backend = FakeBackend(scripts=[[("frame", first), ("drop",)], [("frame", second)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", start_lsn=0x10,
                               blocking=True) as reader:
            one = reader.fetchone()
            two = reader.fetchone()
        assert [one[0].row["values"]["id"], two[0].row["values"]["id"]] == [1, 2]
        assert backend.sessions[0].queries[0].endswith("LOGICAL 0/10 (\"include-lsn\" 'true')")
        assert backend.sessions[1].queries[0].endswith("LOGICAL 0/100 (\"include-lsn\" 'true')")
        assert no_backoff == [2.0]
        assert reader.stream_errors == 0


def test_backoff_doubles_between_consecutive_failures(no_backoff):
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "x"))
    backend = FakeBackend(
        start_errors=[{"code": "55006", "message": "slot is active"}] * 2 + [None],
        scripts=[[], [], [("frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", blocking=True) as reader:
            assert reader.fetchone()[0].row["values"]["id"] == 1
        assert no_backoff == [2.0, 4.0]
        assert reader.stream_errors == 0


def test_server_ending_copy_reconnects(no_backoff):
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "a"))
    backend = FakeBackend(scripts=[[("end",)], [("frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", blocking=True) as reader:
            events = reader.fetchone()
        assert events[0].row["values"]["id"] == 1
        assert len(backend.sessions) == 2


def test_malformed_payload_without_lsn_raises():
    backend = FakeBackend(scripts=[[("frame", xlog(0x100, b"total garbage"))]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", blocking=True) as reader:
            with pytest.raises(WalJsonError):
                reader.fetchone()


def test_malformed_payload_wide_lsn_regression():
    # old code sliced exactly 11 chars after "nextlsn":" and misparsed this
    wide_lsn = "7FFFFFFF/FFFFFFFF"
    bad = ('garbage frame "nextlsn":"%s" trailing' % wide_lsn).encode()
    backend = FakeBackend(scripts=[[("frame", xlog(0x100, bad))]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(), slot_name="s", start_lsn=0x10,
                               status_interval=60) as reader:
            # the malformed frame is consumed internally; the reader stays idle
            assert reader.fetchone(timeout=0.3) is None
        assert reader.next_lsn == str_lsn_to_int(wide_lsn)


# -- TLS -----------------------------------------------------------------------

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


# The fake backend upgrades its side with asyncio start_tls (CPython 3.11+);
# the blocking client itself needs only the ssl module.
needs_server_start_tls = pytest.mark.skipif(
    not hasattr(asyncio.StreamWriter, "start_tls"), reason="fake backend needs Python 3.11+")


def test_sslmode_disable_never_sends_ssl_request():
    backend = FakeBackend()
    with Serving(backend):
        PgConnection.connect(backend.dsn(sslmode="disable")).close()
        assert not backend.sessions[0].ssl_requested


def test_sslmode_prefer_falls_back_to_plaintext_on_n():
    backend = FakeBackend(ssl_answer=b"N", auth_method="scram")
    with Serving(backend):
        PgConnection.connect(backend.dsn(sslmode="prefer")).close()
        session = backend.sessions[0]
        assert session.ssl_requested and not session.tls and session.auth_ok


@pytest.mark.parametrize("mode", ["require", "verify-ca", "verify-full"])
def test_sslmode_require_fails_on_n(mode):
    backend = FakeBackend(ssl_answer=b"N")
    with Serving(backend):
        with pytest.raises(ConnectionError, match="does not support SSL"):
            PgConnection.connect(backend.dsn(sslmode=mode))


@needs_server_start_tls
@pytest.mark.parametrize("mode", ["prefer", "require"])
def test_tls_upgrade_then_scram_and_stream(server_tls, mode):
    context, _ = server_tls
    frame = txn_frame(0x100, "0/200", insert_change("t", 1, "over-tls"))
    backend = FakeBackend(ssl_answer=b"S", server_ssl_context=context,
                          auth_method="scram", scripts=[[("frame", frame)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(sslmode=mode), slot_name="s",
                               blocking=True) as reader:
            events = reader.fetchone()
        assert events[0].row["values"]["data"] == "over-tls"
        assert backend.sessions[0].tls and backend.sessions[0].auth_ok


@needs_server_start_tls
def test_tls_non_blocking_poll_reads_buffered_records(server_tls):
    context, _ = server_tls
    frames = [("frame", txn_frame(0x100 * i, "0/%X" % (0x100 * i + 1),
                                  insert_change("t", i, "tls"))) for i in range(1, 4)]
    backend = FakeBackend(ssl_answer=b"S", server_ssl_context=context,
                          scripts=[frames + [("sleep", 0.3)]])
    with Serving(backend):
        with LogicStreamReader(backend.dsn(sslmode="require"), slot_name="s") as reader:
            seen = []
            end = time.monotonic() + 5
            while len(seen) < 3 and time.monotonic() < end:
                for events in reader:
                    seen.extend(e.row["values"]["id"] for e in events)
        assert seen == [1, 2, 3]


@needs_server_start_tls
def test_verify_full_checks_certificate(server_tls):
    context, cert = server_tls
    backend = FakeBackend(ssl_answer=b"S", server_ssl_context=context)
    with Serving(backend):
        # the certificate is for CN=localhost, so 127.0.0.1 fails verify-full
        with pytest.raises(ssl.SSLError):
            PgConnection.connect(backend.dsn(sslmode="verify-full", sslrootcert=cert))
        PgConnection.connect(backend.dsn(sslmode="verify-ca", sslrootcert=cert)).close()
        assert backend.sessions[-1].tls
        connection = PgConnection.connect(
            backend.dsn(host="localhost", sslmode="verify-full", sslrootcert=cert))
        connection.close()
        assert backend.sessions[-1].tls


def test_unencrypted_bytes_after_s_are_refused(server_tls):
    context, _ = server_tls
    backend = FakeBackend(ssl_answer=b"S", server_ssl_context=context,
                          after_ssl_answer=b"injected")
    with Serving(backend):
        with pytest.raises(pgwire.ProtocolError, match="unencrypted"):
            PgConnection.connect(backend.dsn(sslmode="require"))
