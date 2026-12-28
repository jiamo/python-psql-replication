#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Live end-to-end verification of the blocking LogicStreamReader.

Everything goes through ppsqlreplication's own protocol client: a blocking
connection provisions the wal2json slot and the test table and feeds one
insert/update/delete transaction; LogicStreamReader streams it back. The
program also checks that flush feedback reached the server
(confirmed_flush_lsn) and reports the authentication method and whether each
session used TLS. ``scripts/live_verify.sh`` runs it against a Docker
PostgreSQL.

Environment (all optional):
  PPSQL_VERIFY_HOST/PORT/USER/PASSWORD/DBNAME  connection (127.0.0.1:55432)
  PPSQL_VERIFY_SSLMODE      disable | prefer | require | verify-ca | verify-full (default disable)
  PPSQL_VERIFY_SSLROOTCERT  PEM trust anchors for certificate verification
  PPSQL_VERIFY_EXPECT_AUTH  e.g. scram-sha-256; fail if another method ran
  PPSQL_VERIFY_EXPECT_TLS   1 or 0; fail if a session disagrees
  PPSQL_VERIFY_SLOT         slot name (default ppsql_verify)
  PPSQL_VERIFY_DEADLINE     seconds to wait for the events (default 15)
"""

import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from ppsqlreplication.logic_stream import LogicStreamReader, PgConnection  # noqa: E402
from ppsqlreplication.pgwire import ServerError, parse_lsn, quote_ident, quote_literal  # noqa: E402

SLOT = os.environ.get("PPSQL_VERIFY_SLOT", "ppsql_verify")
TABLE = "verify_t"
MARKER = "live-marker"
DEADLINE = float(os.environ.get("PPSQL_VERIFY_DEADLINE", "15"))
SETTINGS = {
    "host": os.environ.get("PPSQL_VERIFY_HOST", "127.0.0.1"),
    "port": os.environ.get("PPSQL_VERIFY_PORT", "55432"),
    "user": os.environ.get("PPSQL_VERIFY_USER", "replication"),
    "password": os.environ.get("PPSQL_VERIFY_PASSWORD", "password"),
    "dbname": os.environ.get("PPSQL_VERIFY_DBNAME", "postgres"),
    "sslmode": os.environ.get("PPSQL_VERIFY_SSLMODE", "disable"),
    "sslrootcert": os.environ.get("PPSQL_VERIFY_SSLROOTCERT"),
    "application_name": "ppsql-live-verify",
}


def check(condition, message):
    if not condition:
        raise AssertionError(message)


def scalar(conn, sql):
    rows = conn.query(sql)[-1].rows
    return rows[0][0] if rows else None


def drop_slot(conn):
    exists = scalar(conn, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s"
                    % quote_literal(SLOT))
    if exists == "0":
        return
    # The walsender of a just-closed replication connection may still hold
    # the slot for a moment (SQLSTATE 55006); retry briefly.
    end = time.monotonic() + 10
    while True:
        try:
            conn.query("SELECT pg_drop_replication_slot(%s)" % quote_literal(SLOT))
            return
        except ServerError as error:
            if error.sqlstate != "55006" or time.monotonic() > end:
                raise
        time.sleep(0.2)


def provision(conn):
    drop_slot(conn)
    conn.query("SELECT * FROM pg_create_logical_replication_slot(%s, 'wal2json')"
               % quote_literal(SLOT))
    print("created replication slot %s (wal2json)" % SLOT)
    table = quote_ident(TABLE)
    conn.query("DROP TABLE IF EXISTS %s" % table)
    conn.query("CREATE TABLE %s (id int PRIMARY KEY, data text)" % table)
    # One simple-protocol Query string runs as one implicit transaction.
    conn.query(
        "INSERT INTO %s VALUES (1, %s); UPDATE %s SET data = %s WHERE id = 1; "
        "DELETE FROM %s WHERE id = 1"
        % (table, quote_literal(MARKER), table, quote_literal(MARKER + "-updated"), table))
    print("fed insert/update/delete on %s" % TABLE)


def expect_tls(label, using_tls):
    expected = os.environ.get("PPSQL_VERIFY_EXPECT_TLS")
    if expected:
        check(using_tls == (expected == "1"),
              "expected %s tls=%s, got %s" % (label, expected == "1", using_tls))


def describe_session(conn):
    using_tls = scalar(conn, "SELECT ssl FROM pg_stat_ssl WHERE pid = pg_backend_pid()") == "t"
    print("session: auth=%s tls=%s server_version=%s" % (
        conn.auth_method, "on" if using_tls else "off",
        conn.parameters.get("server_version")))
    expect_auth = os.environ.get("PPSQL_VERIFY_EXPECT_AUTH")
    if expect_auth:
        check(conn.auth_method == expect_auth,
              "expected auth %s, got %s" % (expect_auth, conn.auth_method))
    expect_tls("session", using_tls)


def stream_events(reader):
    """Poll the non-blocking reader the way an application loop would."""
    seen = []
    wanted = ["WriteRowEvent", "UpdateRowEvent", "DeleteRowEvent"]
    end = time.monotonic() + DEADLINE
    while time.monotonic() < end and len(seen) < len(wanted):
        events = reader.fetchone()  # None as soon as nothing is waiting
        if events is None:
            time.sleep(0.1)
            continue
        seen.extend(event for event in events if event.table == TABLE)
    print("observed %d event(s):" % len(seen))
    for event in seen:
        print("  %-14s %s.%s  %s" % (type(event).__name__, event.schema, event.table, event.row))
    kinds = [type(event).__name__ for event in seen]
    check(kinds == wanted, "expected %s, got %s" % (wanted, kinds))
    inserted = seen[0].row["values"]
    updated = seen[1].row
    deleted = seen[2].row["values"]
    check(inserted["id"] == 1 and inserted["data"] == MARKER, "insert row %r" % inserted)
    check(updated["after_values"]["data"] == MARKER + "-updated", "update row %r" % updated)
    check(updated["before_values"]["id"] == 1, "update keys %r" % updated)
    check(deleted == {"id": 1}, "delete keys %r" % deleted)


def describe_stream(conn):
    """TLS state of the replication (walsender) session itself."""
    tls = scalar(
        conn, "SELECT coalesce(bool_and(s.ssl)::text, 'none') FROM pg_stat_replication r "
              "JOIN pg_stat_ssl s ON s.pid = r.pid WHERE r.application_name = %s"
              % quote_literal(SETTINGS["application_name"]))
    print("replication stream: tls=%s" % tls)
    check(tls in ("true", "false"), "replication session not found: %s" % tls)
    expect_tls("replication", tls == "true")


def confirm_feedback(conn, reader):
    reader.send_feedback()
    target = reader.flush_lsn
    end = time.monotonic() + 10
    confirmed = 0
    while time.monotonic() < end:
        value = scalar(conn, "SELECT confirmed_flush_lsn FROM pg_replication_slots "
                             "WHERE slot_name = %s" % quote_literal(SLOT))
        confirmed = parse_lsn(value) if value else 0
        if confirmed >= target:
            break
        time.sleep(0.1)
    print("feedback: reader flush_lsn=%X confirmed_flush_lsn=%X" % (target, confirmed))
    check(confirmed >= target > 0, "slot did not confirm the reader's flush position")


def main():
    conn = PgConnection.connect(SETTINGS)
    reader = None
    try:
        describe_session(conn)
        provision(conn)
        reader = LogicStreamReader(SETTINGS, slot_name=SLOT, status_interval=1.0)
        stream_events(reader)
        describe_stream(conn)
        confirm_feedback(conn, reader)
        # The interpreter may have psycopg2 installed; the reader must not use it.
        check(not [name for name in sys.modules if name.split(".")[0] == "psycopg2"],
              "psycopg2 was imported")
        print("PASS: blocking insert/update/delete streamed, decoded and confirmed")
    finally:
        if reader is not None:
            reader.close()
        try:
            drop_slot(conn)
            conn.query("DROP TABLE IF EXISTS %s" % quote_ident(TABLE))
        finally:
            conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
