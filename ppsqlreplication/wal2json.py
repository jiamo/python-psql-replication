# -*- coding: utf-8 -*-
"""wal2json (format version 1) helpers shared by the psycopg2 and asyncio readers."""

import json
import re

from . import util
from .row_event import UpdateRowEvent, WriteRowEvent, DeleteRowEvent


class WalJsonError(Exception):
    def __init__(self, err_json):
        super().__init__()
        self.err_json = err_json


_NEXTLSN = re.compile(r'"nextlsn"\s*:\s*"([0-9A-Fa-f]+/[0-9A-Fa-f]+)"')


def allowed_event_list(only_events, ignored_events):
    if only_events is not None:
        events = set(only_events)
    else:
        events = {
            UpdateRowEvent,
            WriteRowEvent,
            DeleteRowEvent,
        }
    if ignored_events is not None:
        for e in ignored_events:
            events.remove(e)
    return frozenset(events)


def add_tables_option(only_schemas, only_tables):
    """The wal2json add-tables value ("schema.table,...") or "" when unused."""
    pairs = []
    # AWS POSTGRES don't support the add-table
    if only_schemas and only_tables:
        for schema in only_schemas:
            for table in only_tables:
                pairs.append("{}.{}".format(schema, table))
    return ",".join(pairs)


def decode_payload(payload):
    """Return (next_lsn, changes) for one wal2json frame.

    wal2json emits a keepalive frame that is not JSON; nextlsn is then
    extracted from the raw payload. High parts of an LSN vary from 1 to 8
    hex digits, so never slice by a fixed width.
    """
    try:
        payload_json = json.loads(payload)
        return util.str_lsn_to_int(payload_json["nextlsn"]), payload_json["change"]
    except json.decoder.JSONDecodeError:
        if isinstance(payload, bytes):
            payload = payload.decode("utf-8", "replace")
        match = _NEXTLSN.search(payload)
        if match is None:
            raise WalJsonError(payload)
        return util.str_lsn_to_int(match.group(1)), []
