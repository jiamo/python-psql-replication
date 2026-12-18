=======================
python-psql-replication
=======================

.. image:: https://img.shields.io/pypi/v/psql-replication.svg
        :target: https://pypi.org/project/psql-replication

Purpose
-------

Python replication for postgres logic decoder streaming. The API is similar
to `python-mysql-replication <https://github.com/noplay/python-mysql-replication>`_.

How to
------

Before you start:

1. create_replication_slot
2. set postgres config

asyncio reader (no psycopg2)
----------------------------

``AsyncLogicStreamReader`` speaks the PostgreSQL protocol itself
(``ppsqlreplication.pgwire`` is a sans-I/O core; ``ppsqlreplication.aio``
drives it with ``asyncio`` streams). It supports trust, password, MD5 and
SCRAM-SHA-256 authentication and libpq-style ``sslmode`` (TLS needs Python
3.11+). While idle it waits on the socket, answers server keepalives and
sends flush feedback every ``status_interval`` seconds::

    import asyncio
    from ppsqlreplication import AsyncLogicStreamReader

    async def main():
        reader = AsyncLogicStreamReader(
            "host=127.0.0.1 port=5432 user=replication password=secret dbname=postgres",
            slot_name="my_wal2json_slot")
        async with reader:
            async for events in reader:
                for event in events:
                    print(type(event).__name__, event.schema, event.table, event.row)

    asyncio.run(main())

The same code compiles natively with `pcc <https://github.com/allstoalls/pcc>`_;
``scripts/pcc_native_verify.sh`` compiles ``scripts/live_verify_async.py`` and
compares the native run with CPython against a Docker PostgreSQL.

Reference
---------

- https://www.postgresql.org/docs/10/static/logicaldecoding-example.html
- http://initd.org/psycopg/docs/advanced.html#replication-support
