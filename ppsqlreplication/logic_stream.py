# -*- coding: utf-8 -*-

import time

import psycopg2
import logging
import psycopg2.extras
from .packet import EventWrapper
from . import wal2json
from .wal2json import WalJsonError  # noqa: F401  (public name kept here)


logger = logging.getLogger()


class LogicStreamReader(object):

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
                 ):

        self.slot_name = slot_name
        self.none_times = 0  # consecutive empty polls; drives keepalive feedback
        self.blocking = blocking
        self.stream_errors = 0  # consecutive read failures; drives backoff
        self.connection_settings = connection_settings
        self.stream_connection = None
        self.cur = None
        self.start_lsn = start_lsn
        self.flush_lsn = start_lsn
        self.last_flush_lsn = start_lsn
        self.next_lsn = start_lsn
        self.connected_stream = False
        self.only_tables = only_tables
        self.ignored_tables = ignored_tables
        self.only_schemas = only_schemas
        self.ignored_schemas = ignored_schemas
        self.allowed_events = self.allowed_event_list(
            only_events, ignored_events)
        self.add_table_str = wal2json.add_tables_option(only_schemas, only_tables)
        self.use_add_table_option = use_add_table_option

    def close(self):
        if self.connected_stream:
            self.stream_connection.close()
            self.connected_stream = False

    def connect_to_stream(self):
        self.stream_connection = psycopg2.connect(
            self.connection_settings,
            connection_factory=psycopg2.extras.LogicalReplicationConnection
        )

        self.cur = self.stream_connection.cursor()
        options = {
            "include-lsn": True,
        }
        if self.use_add_table_option and self.add_table_str:
            options["add-tables"] = self.add_table_str

        self.cur.start_replication(
            slot_name=self.slot_name,
            decode=True,
            start_lsn=self.flush_lsn,   # first we debug don't flush,
            options=options
        )

        self.connected_stream = True

    def send_feedback(self, lsn=None, keep_live=False):
        if not self.connected_stream:
            self.connect_to_stream()

        if keep_live:
            self.cur.send_feedback(reply=True)
            return

        if lsn is None:
            lsn = self.flush_lsn

        if lsn < self.last_flush_lsn:
            self.cur.send_feedback(reply=True)
            return

        self.cur.send_feedback(write_lsn=lsn, flush_lsn=lsn, reply=True)
        self.last_flush_lsn = lsn
        self.flush_lsn = lsn

    def fetchone(self):

        while True:

            if not self.connected_stream:
                self.connect_to_stream()

            try:
                pkt = self.cur.read_message()
            except psycopg2.DatabaseError as error:
                self.stream_errors += 1
                delay = min(30.0, float(2 ** self.stream_errors))
                logger.warning(
                    "replication stream error: %s; reconnecting in %.1fs",
                    error, delay)
                try:
                    self.stream_connection.close()
                except Exception:
                    logger.exception("failed to close broken stream connection")
                self.connected_stream = False
                time.sleep(delay)
                continue

            self.stream_errors = 0

            if not pkt:
                # we don't have any data, first send some feedback
                # but when there always no data.
                # the client don't have chance to send_feedback
                # does we need to seed feedback?
                # If we got 30 None we send back the next_lsn
                self.none_times += 1
                if self.none_times > 30:
                    # when there is no change the next_lsn still can increase;
                    # keep feeding the server so the slot does not stall
                    self.send_feedback(self.next_lsn)
                    self.none_times = 0
                if self.blocking:
                    # a replication stream should not end because WAL went
                    # quiet; wait and poll again (opt-in)
                    time.sleep(0.5)
                    continue
                return None

            if pkt.data_start > self.flush_lsn:
                self.flush_lsn = pkt.data_start
            self.next_lsn, changes = wal2json.decode_payload(pkt.payload)
            if changes:
                wraper = EventWrapper(
                    changes,
                    self.allowed_events,
                    self.only_tables,
                    self.ignored_tables,
                    self.only_schemas,
                    self.ignored_schemas)

                if not wraper.events:
                    continue
                return wraper.events

            else:
                # seem like last wal have finished we send it
                self.send_feedback(self.flush_lsn)


    def allowed_event_list(self, only_events, ignored_events):
        return wal2json.allowed_event_list(only_events, ignored_events)

    def __iter__(self):
        return iter(self.fetchone, None)
