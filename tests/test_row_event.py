from ppsqlreplication.row_event import (
    DeleteRowEvent, UpdateRowEvent, WriteRowEvent)


def insert_pkt():
    return {
        "kind": "insert",
        "schema": "public",
        "table": "t1",
        "columnnames": ["id", "data"],
        "columnvalues": [3, "hello"],
    }


def update_pkt():
    return {
        "kind": "update",
        "schema": "public",
        "table": "t1",
        "columnnames": ["id", "data"],
        "columnvalues": [3, "changed"],
        "oldkeys": {"keynames": ["id"], "keyvalues": [2]},
    }


def delete_pkt():
    return {
        "kind": "delete",
        "schema": "public",
        "table": "t1",
        "oldkeys": {"keynames": ["id"], "keyvalues": [7]},
    }


def test_write_row_event_decodes_values():
    event = WriteRowEvent(pkt=insert_pkt())
    assert event.row["values"] == {"id": 3, "data": "hello"}


def test_row_property_is_lazy():
    pkt = insert_pkt()
    event = WriteRowEvent(pkt=pkt)
    assert event._row is None
    assert event.schema == "public" and event.table == "t1"


def test_update_row_event_has_before_and_after():
    event = UpdateRowEvent(pkt=update_pkt())
    row = event.row
    assert row["after_values"] == {"id": 3, "data": "changed"}
    assert row["before_values"] == {"id": 2}


def test_delete_row_event_uses_old_keys():
    event = DeleteRowEvent(pkt=delete_pkt())
    assert event.row["values"] == {"id": 7}
