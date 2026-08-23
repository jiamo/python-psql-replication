from ppsqlreplication.packet import EventWrapper

ALL_EVENTS = frozenset(
    __import__("ppsqlreplication.row_event", fromlist=["x"]).__dict__[name]
    for name in ("WriteRowEvent", "UpdateRowEvent", "DeleteRowEvent")
)


def change(kind="insert", schema="public", table="t1"):
    return {"kind": kind, "schema": schema, "table": table}


def wrap(changes, **filters):
    kwargs = dict(
        allowed_events=ALL_EVENTS,
        only_tables=None,
        ignored_tables=None,
        only_schemas=None,
        ignored_schemas=None,
    )
    kwargs.update(filters)
    return EventWrapper(changes, **kwargs).events


def test_kind_maps_to_event_classes():
    events = wrap([
        change("insert"),
        change("update"),
        change("delete"),
    ])
    kinds = {type(event).__name__ for event in events}
    assert kinds == {"WriteRowEvent", "UpdateRowEvent", "DeleteRowEvent"}


def test_unknown_kind_is_dropped():
    assert wrap([change("truncate")]) == []


def test_only_and_ignored_tables():
    assert [e.table for e in wrap([change(table="a"), change(table="b")],
                                  only_tables=["a"])] == ["a"]
    assert [e.table for e in wrap([change(table="a"), change(table="b")],
                                  ignored_tables={"a"})] == ["b"]


def test_only_schemas():
    events = wrap([change(schema="public"), change(schema="private")],
                  only_schemas=["public"])
    assert [e.schema for e in events] == ["public"]


def test_ignored_schemas_filters_by_schema_not_table():
    # regression: this used to check `schema in ignored_tables`
    events = wrap(
        [change(schema="secret"), change(schema="public")],
        ignored_schemas={"secret"},
        ignored_tables={"unrelated_table"},
    )
    assert [e.schema for e in events] == ["public"]


def test_allowed_events_restrict_kinds():
    from ppsqlreplication.row_event import WriteRowEvent
    events = wrap(
        [change("insert"), change("delete")],
        allowed_events=frozenset([WriteRowEvent]),
    )
    assert [type(e).__name__ for e in events] == ["WriteRowEvent"]
