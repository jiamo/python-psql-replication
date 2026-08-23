#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Live end-to-end verification of LogicStreamReader against a real
PostgreSQL running wal2json (e.g. a Docker container).

Provisioning example (run once):

    docker run -d --name ppsql-repl-verify \
      -e POSTGRES_USER=replication -e POSTGRES_PASSWORD=password \
      -e POSTGRES_DB=postgres -p 55432:5432 quay.io/debezium/postgres:15
    # wal2json is not bundled in the debezium image; build it inside:
    docker exec ppsql-repl-verify bash -c "cd /tmp && \\
      git clone --depth 1 https://github.com/eulerto/wal2json && \\
      cd wal2json && make && make install"

The script provisions its own replication slot and test table, streams
real insert/update/delete changes through LogicStreamReader, asserts the
observed events, then cleans up (drops slot and table). It is idempotent
and safe to rerun.

Connection settings may be overridden via PPSQL_VERIFY_* env vars.
"""

import os
import sys
import time

import psycopg2

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))

from ppsqlreplication.logic_stream import LogicStreamReader  # noqa: E402

SLOT = os.environ.get("PPSQL_VERIFY_SLOT", "ppsql_verify")
TABLE = "verify_t"
MARKER = "live-marker"
CONN = dict(
    host=os.environ.get("PPSQL_VERIFY_HOST", "127.0.0.1"),
    port=int(os.environ.get("PPSQL_VERIFY_PORT", "55432")),
    user=os.environ.get("PPSQL_VERIFY_USER", "replication"),
    password=os.environ.get("PPSQL_VERIFY_PASSWORD", "password"),
    dbname=os.environ.get("PPSQL_VERIFY_DBNAME", "postgres"),
)
DSN = " ".join("%s=%s" % (k, v) for k, v in CONN.items())
DEADLINE = float(os.environ.get("PPSQL_VERIFY_DEADLINE", "15"))


def drop_slot(conn, slot):
    with conn.cursor() as cur:
        try:
            cur.execute("SELECT pg_drop_replication_slot(%s)", (slot,))
            conn.commit()
        except psycopg2.errors.ObjectInUse:
            print("slot %s was in use; skipped drop" % slot)
            conn.rollback()
        except psycopg2.errors.UndefinedObject:
            conn.rollback()  # nothing to drop


def ensure_slot(conn, slot):
    with conn.cursor() as cur:
        cur.execute(
            "SELECT slot_name FROM pg_replication_slots WHERE slot_name=%s",
            (slot,))
        if cur.fetchone() is None:
            cur.execute(
                "SELECT * FROM pg_create_logical_replication_slot(%s, %s)",
                (slot, "wal2json"))
            print("created replication slot %s (wal2json)" % slot)
        else:
            print("replication slot %s already exists" % slot)


def feed_changes(conn):
    with conn.cursor() as cur:
        cur.execute("DROP TABLE IF EXISTS %s" % TABLE)
        cur.execute("CREATE TABLE %s (id int PRIMARY KEY, data text)" % TABLE)
    conn.autocommit = False  # one transaction -> one wal2json frame
    with conn.cursor() as cur:
        cur.execute("INSERT INTO %s VALUES (1, %%s)" % TABLE, (MARKER,))
        cur.execute(
            "UPDATE %s SET data = %%s WHERE id = 1" % TABLE,
            (MARKER + "-updated",))
        cur.execute("DELETE FROM %s WHERE id = 1" % TABLE)
    conn.commit()
    conn.autocommit = True
    print("fed insert/update/delete on %s" % TABLE)


def main():
    conn = psycopg2.connect(**CONN)
    conn.autocommit = True
    try:
        drop_slot(conn, SLOT)          # start from a clean slot
        ensure_slot(conn, SLOT)
        feed_changes(conn)

        reader = LogicStreamReader(DSN, slot_name=SLOT)
        seen = []
        deadline = time.time() + DEADLINE
        wanted = {"WriteRowEvent", "UpdateRowEvent", "DeleteRowEvent"}
        while time.time() < deadline and not wanted <= {
                type(e).__name__ for e in seen}:
            batch = reader.fetchone()   # returns None on idle (non-blocking)
            if batch:
                for event in batch:
                    seen.append(event)
            time.sleep(0.1)

        print("observed %d event(s):" % len(seen))
        for event in seen:
            print("  %-8s %s.%s  %s" % (
                type(event).__name__,
                event.schema, event.table, event.row))

        kinds = [type(e).__name__ for e in seen]
        assert kinds == ["WriteRowEvent", "UpdateRowEvent", "DeleteRowEvent"], \
            "expected insert/update/delete order, got %s" % kinds

        ins = seen[0].row["values"]
        upd = seen[1].row
        dele = seen[2].row["values"]
        assert ins["id"] == 1 and ins["data"] == MARKER, ins
        assert upd["after_values"]["data"] == MARKER + "-updated", upd
        assert upd["before_values"]["id"] == 1, upd
        assert dele == {"id": 1}, dele

        print("PASS: live insert/update/delete streamed and decoded correctly")
    finally:
        try:
            reader.close()
        except Exception:
            pass
        drop_slot(conn, SLOT)
        with conn.cursor() as cur:
            cur.execute("DROP TABLE IF EXISTS %s" % TABLE)
        conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(main())
