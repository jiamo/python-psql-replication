"""Offline stream tests using fake psycopg2 objects — no live server."""

import json

import psycopg2
import pytest

from ppsqlreplication import logic_stream as ls_module
from ppsqlreplication.logic_stream import LogicStreamReader, WalJsonError
from ppsqlreplication.util import str_lsn_to_int


class FakeMessage:
    def __init__(self, payload, data_start=100):
        self.payload = payload
        self.data_start = data_start


class FakeCursor:
    def __init__(self, messages=(), error_on_first_read=None):
        self._messages = list(messages)
        self.error_on_first_read = error_on_first_read
        self.started = []
        self.feedback = []

    def start_replication(self, **kwargs):
        self.started.append(kwargs)

    def read_message(self):
        if self.error_on_first_read is not None:
            error = self.error_on_first_read
            self.error_on_first_read = None
            raise error
        if self._messages:
            return self._messages.pop(0)
        return None

    def send_feedback(self, write_lsn=0, flush_lsn=0, reply=False):
        self.feedback.append((write_lsn, flush_lsn, reply))


class FakeConnection:
    def __init__(self, cursor):
        self._cursor = cursor
        self.closed = False

    def cursor(self):
        return self._cursor

    def close(self):
        self.closed = True


def make_reader(monkeypatch, cursor, **kwargs):
    connection = FakeConnection(cursor)
    monkeypatch.setattr(
        ls_module.psycopg2, "connect", lambda *a, **k: connection)
    sleeps = []
    monkeypatch.setattr(ls_module.time, "sleep", lambda s: sleeps.append(s))
    reader = LogicStreamReader("fake-dsn", **kwargs)
    return reader, connection, sleeps


def change(kind="insert", schema="public", table="t1"):
    base = {"kind": kind, "schema": schema, "table": table}
    if kind == "delete":
        base["oldkeys"] = {"keynames": ["id"], "keyvalues": [3]}
        return base
    base["columnnames"] = ["id", "data"]
    base["columnvalues"] = [3, "x"]
    if kind == "update":
        base["oldkeys"] = {"keynames": ["id"], "keyvalues": [2]}
    return base


def payload(changes=(), nextlsn="2F/804EE880"):
    return json.dumps({"nextlsn": nextlsn, "change": list(changes)})


# --- construction and stream setup ----------------------------------------

def test_ctor_defaults_do_not_crash():
    reader = LogicStreamReader("dsn")
    assert reader.add_table_str == ""
    assert reader.blocking is False


def test_add_tables_only_with_full_pairs(monkeypatch):
    cursor = FakeCursor()
    reader, _, _ = make_reader(
        monkeypatch, cursor,
        only_schemas=["public"], only_tables=["t1", "t2"])
    reader.connect_to_stream()
    options = cursor.started[0]["options"]
    assert options["add-tables"] == "public.t1,public.t2"


def test_no_add_tables_when_filters_partial(monkeypatch):
    for kwargs in ({"only_schemas": ["public"]}, {"only_tables": ["t1"]}, {}):
        cursor = FakeCursor()
        reader, _, _ = make_reader(monkeypatch, cursor, **kwargs)
        reader.connect_to_stream()
        assert "add-tables" not in cursor.started[0]["options"]


def test_start_lsn_forwarded_to_replication_start(monkeypatch):
    cursor = FakeCursor()
    reader, _, _ = make_reader(monkeypatch, cursor, start_lsn=12345)
    reader.connect_to_stream()
    assert cursor.started[0]["start_lsn"] == 12345


# --- fetchone behavior -----------------------------------------------------

def test_fetchone_returns_filtered_events(monkeypatch):
    cursor = FakeCursor([FakeMessage(payload([change()]), data_start=500)])
    reader, conn, _ = make_reader(monkeypatch, cursor)
    events = reader.fetchone()
    assert len(events) == 1
    assert events[0].row["values"]["id"] == 3
    assert reader.flush_lsn == 500


def test_fetchone_skips_fully_filtered_batches(monkeypatch):
    messages = [
        FakeMessage(payload([change(table="ignored")])),
        FakeMessage(payload([change()])),
    ]
    cursor = FakeCursor(messages)
    reader, _, _ = make_reader(monkeypatch, cursor, ignored_tables={"ignored"})
    events = reader.fetchone()
    assert len(events) == 1 and events[0].table == "t1"


def test_fetchone_none_on_idle_by_default(monkeypatch):
    cursor = FakeCursor()
    reader, _, sleeps = make_reader(monkeypatch, cursor)
    assert reader.fetchone() is None
    assert sleeps == []  # default mode must not sleep


def test_malformed_payload_wide_lsn_regression(monkeypatch):
    # old code sliced exactly 11 chars after "nextlsn":" and misparsed this
    wide_lsn = "7FFFFFFF/FFFFFFFF"
    bad = 'garbage frame "nextlsn":"%s" trailing' % wide_lsn
    cursor = FakeCursor([FakeMessage(bad)])
    reader, _, _ = make_reader(monkeypatch, cursor, start_lsn=10)
    # the malformed frame is consumed internally; the next poll is idle
    assert reader.fetchone() is None
    assert str_lsn_to_int(wide_lsn) == reader.next_lsn


def test_malformed_payload_without_lsn_raises(monkeypatch):
    cursor = FakeCursor([FakeMessage("total garbage")])
    reader, _, _ = make_reader(monkeypatch, cursor)
    with pytest.raises(WalJsonError):
        reader.fetchone()


def test_idle_keepalive_feedback_after_thirty_polls(monkeypatch):
    cursor = FakeCursor()
    reader, _, sleeps = make_reader(
        monkeypatch, cursor, start_lsn=12345)
    for _ in range(31):
        assert reader.fetchone() is None
    assert cursor.feedback == [(12345, 12345, True)]


def test_feedback_does_not_regress_lsn(monkeypatch):
    cursor = FakeCursor([FakeMessage(payload(), data_start=900)])
    reader, _, _ = make_reader(monkeypatch, cursor)
    reader.fetchone()
    reader.send_feedback(lsn=5)  # older than last flush: ignored
    assert reader.last_flush_lsn == 900


# --- blocking mode ---------------------------------------------------------

def test_blocking_mode_waits_through_idle(monkeypatch):
    cursor = FakeCursor([None, None, FakeMessage(payload([change()]))])
    reader, _, sleeps = make_reader(monkeypatch, cursor, blocking=True)
    events = reader.fetchone()
    assert len(events) == 1
    assert sleeps == [0.5, 0.5]


def test_blocking_mode_sends_periodic_keepalive(monkeypatch):
    # 31 idle polls -> one keepalive feedback, then a real message
    messages = [None] * 31 + [FakeMessage(payload([change()]))]
    cursor = FakeCursor(messages)
    reader, _, _ = make_reader(monkeypatch, cursor, start_lsn=77, blocking=True)
    events = reader.fetchone()
    assert len(events) == 1
    assert cursor.feedback == [(77, 77, True)]

def test_backoff_doubles_between_consecutive_failures(monkeypatch):
    sleeps = []
    monkeypatch.setattr(ls_module.time, "sleep", lambda s: sleeps.append(s))

    cursor = FakeCursor([FakeMessage(payload([change()]))])
    original_read = cursor.read_message
    pending_errors = [
        psycopg2.DatabaseError("first"),
        psycopg2.DatabaseError("second"),
    ]

    def flaky_read():
        if pending_errors:
            raise pending_errors.pop(0)
        return original_read()

    cursor.read_message = flaky_read
    connection = FakeConnection(cursor)
    monkeypatch.setattr(
        ls_module.psycopg2, "connect", lambda *a, **k: connection)

    reader = LogicStreamReader("fake-dsn")
    events = reader.fetchone()
    assert len(events) == 1
    assert sleeps == [2.0, 4.0]
    assert reader.stream_errors == 0


def test_database_error_closes_and_reconnects_with_new_connection(monkeypatch):
    broken = FakeConnection(FakeCursor())
    healthy_cursor = FakeCursor([FakeMessage(payload([change()]))])
    connections = [broken, FakeConnection(healthy_cursor)]
    monkeypatch.setattr(
        ls_module.psycopg2,
        "connect",
        lambda *a, **k: connections.pop(0))
    sleeps = []
    monkeypatch.setattr(ls_module.time, "sleep", lambda s: sleeps.append(s))

    broken._cursor.error_on_first_read = psycopg2.DatabaseError("boom")
    reader = LogicStreamReader("fake-dsn")
    events = reader.fetchone()

    assert len(events) == 1
    assert broken.closed is True
    assert sleeps and sleeps[0] > 0  # slept before reconnecting
    assert connections == []  # second connection was consumed
