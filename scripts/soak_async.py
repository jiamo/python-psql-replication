#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""Sustained streaming soak for AsyncLogicStreamReader (no psycopg2).

For PPSQL_SOAK_SECONDS (default 300) it repeatedly writes one transaction of
BATCH rows and reads them back through the replication stream, checking that
every row arrives exactly once and in order.  Old rows are deleted now and
then to keep the table small (deletes are filtered out by the reader).  Every
REPORT_SECONDS it prints progress and checks that the slot's
confirmed_flush_lsn moved forward, i.e. feedback keeps flowing.  The wrapper
(scripts/pcc_native_verify.sh --soak) samples the process RSS.

Connection settings: the PPSQL_VERIFY_* variables of live_verify_async.py.
"""

import asyncio
import os
import sys
import time

sys.path.insert(0, os.path.join(os.path.dirname(os.path.abspath(__file__)), ".."))

from ppsqlreplication.aio import AsyncLogicStreamReader, PgConnection  # noqa: E402
from ppsqlreplication.pgwire import ServerError, parse_lsn, quote_ident, quote_literal  # noqa: E402
from ppsqlreplication.row_event import WriteRowEvent  # noqa: E402

SLOT = os.environ.get("PPSQL_VERIFY_SLOT", "ppsql_soak")
TABLE = "soak_t"
SECONDS = float(os.environ.get("PPSQL_SOAK_SECONDS", "300"))
BATCH = 50
PRUNE_EVERY = 20
KEEP_ROWS = 2000
REPORT_SECONDS = 30.0
SETTINGS = {
    "host": os.environ.get("PPSQL_VERIFY_HOST", "127.0.0.1"),
    "port": os.environ.get("PPSQL_VERIFY_PORT", "55432"),
    "user": os.environ.get("PPSQL_VERIFY_USER", "replication"),
    "password": os.environ.get("PPSQL_VERIFY_PASSWORD", "password"),
    "dbname": os.environ.get("PPSQL_VERIFY_DBNAME", "postgres"),
    "sslmode": os.environ.get("PPSQL_VERIFY_SSLMODE", "disable"),
    "sslrootcert": os.environ.get("PPSQL_VERIFY_SSLROOTCERT"),
    "application_name": "ppsql-soak-async",
}


def check(condition, message):
    if not condition:
        raise AssertionError(message)


async def scalar(conn, sql):
    rows = (await conn.query(sql))[-1].rows
    return rows[0][0] if rows else None


async def drop_slot(conn):
    exists = await scalar(conn, "SELECT count(*) FROM pg_replication_slots WHERE slot_name = %s"
                          % quote_literal(SLOT))
    if exists == "0":
        return
    end = time.monotonic() + 10
    while True:
        try:
            await conn.query("SELECT pg_drop_replication_slot(%s)" % quote_literal(SLOT))
            return
        except ServerError as error:
            if error.sqlstate != "55006" or time.monotonic() > end:
                raise
        await asyncio.sleep(0.2)


async def confirmed_lsn(conn):
    value = await scalar(conn, "SELECT confirmed_flush_lsn FROM pg_replication_slots "
                               "WHERE slot_name = %s" % quote_literal(SLOT))
    return parse_lsn(value) if value else 0


async def write_batch(conn, first_id):
    values = []
    for row_id in range(first_id, first_id + BATCH):
        values.append("(%d, %s)" % (row_id, quote_literal("row-%d" % row_id)))
    await conn.query("INSERT INTO %s VALUES %s" % (quote_ident(TABLE), ", ".join(values)))
    return first_id + BATCH


async def read_until(reader, expected_next, target):
    while expected_next < target:
        events = await reader.fetchone(timeout=15)
        check(events is not None, "stream stalled waiting for id %d" % expected_next)
        for event in events:
            row = event.row["values"]
            check(row["id"] == expected_next,
                  "out of order or duplicate row: got %r, expected %d" % (row["id"], expected_next))
            check(row["payload"] == "row-%d" % expected_next, "payload mismatch %r" % (row,))
            expected_next += 1
    return expected_next


async def main():
    conn = await PgConnection.connect(SETTINGS)
    reader = None
    try:
        await drop_slot(conn)
        await conn.query("DROP TABLE IF EXISTS %s" % quote_ident(TABLE))
        await conn.query("CREATE TABLE %s (id bigint PRIMARY KEY, payload text)" % quote_ident(TABLE))
        await conn.query("SELECT * FROM pg_create_logical_replication_slot(%s, 'wal2json')"
                         % quote_literal(SLOT))
        reader = AsyncLogicStreamReader(
            SETTINGS, slot_name=SLOT, status_interval=1.0,
            only_tables=[TABLE], only_events=[WriteRowEvent])
        started = time.monotonic()
        end = started + SECONDS
        next_report = started + REPORT_SECONDS
        next_id = 1
        expected_next = 1
        batches = 0
        last_confirmed = await confirmed_lsn(conn)
        advances = 0
        reports = 0
        while time.monotonic() < end:
            target = await write_batch(conn, next_id)
            next_id = target
            expected_next = await read_until(reader, expected_next, target)
            batches += 1
            if batches % PRUNE_EVERY == 0:
                await conn.query("DELETE FROM %s WHERE id < %d"
                                 % (quote_ident(TABLE), next_id - KEEP_ROWS))
            now = time.monotonic()
            if now >= next_report:
                confirmed = await confirmed_lsn(conn)
                reports += 1
                if confirmed > last_confirmed:
                    advances += 1
                print("t=%ds rows=%d batches=%d reader_flush=%X confirmed=%X"
                      % (int(now - started), expected_next - 1, batches,
                         reader.flush_lsn, confirmed))
                check(confirmed > last_confirmed,
                      "confirmed_flush_lsn did not advance since the last report")
                last_confirmed = confirmed
                next_report = now + REPORT_SECONDS
        await reader.send_feedback()
        final = 0
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            final = await confirmed_lsn(conn)
            if final >= reader.flush_lsn:
                break
            await asyncio.sleep(0.1)
        check(final >= reader.flush_lsn, "final feedback was not confirmed")
        elapsed = time.monotonic() - started
        print("PASS: soak %ds rows=%d batches=%d rows/s=%.0f confirmed advances=%d/%d"
              % (int(elapsed), expected_next - 1, batches, (expected_next - 1) / elapsed,
                 advances, reports))
    finally:
        if reader is not None:
            await reader.close()
        try:
            await drop_slot(conn)
            await conn.query("DROP TABLE IF EXISTS %s" % quote_ident(TABLE))
        finally:
            await conn.close()
    return 0


if __name__ == "__main__":
    sys.exit(asyncio.run(main()))
