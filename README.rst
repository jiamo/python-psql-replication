=======================
python-psql-replication
=======================

.. image:: https://img.shields.io/pypi/v/psql-replication.svg
        :target: https://pypi.org/project/psql-replication

Purpose
-------

Python replication for postgres logic decoder streaming. The API is similar
to `python-mysql-replication <https://github.com/noplay/python-mysql-replication>`_.

Install
-------

The package has no dependencies; both readers use only the standard library::

    pip install psql-replication

How to
------

Before you start:

1. create_replication_slot
2. set postgres config

Both readers speak the PostgreSQL protocol themselves:
``ppsqlreplication.pgwire`` is a sans-I/O core, ``LogicStreamReader`` drives it
with blocking sockets and ``AsyncLogicStreamReader`` with ``asyncio`` streams.
They support trust, password, MD5 and SCRAM-SHA-256 authentication and
libpq-style ``sslmode``. Connection settings are a libpq keyword/value string
or a dict with ``host``, ``port``, ``user``, ``password``, ``dbname``,
``application_name``, ``sslmode``, ``sslrootcert`` and ``connect_timeout``
(TCP only). While a reader is fetching it answers server keepalives and sends
flush feedback every ``status_interval`` seconds.

Blocking reader
---------------

``fetchone()`` returns None as soon as nothing is waiting, so iteration stops
when the stream is idle. ``blocking=True`` waits for the next transaction::

    from ppsqlreplication import LogicStreamReader

    with LogicStreamReader(
            "host=127.0.0.1 port=5432 user=replication password=secret dbname=postgres",
            slot_name="my_wal2json_slot", blocking=True) as reader:
        for events in reader:
            for event in events:
                print(type(event).__name__, event.schema, event.table, event.row)
            reader.send_feedback()

asyncio reader
--------------

TLS needs Python 3.11+ (``StreamWriter.start_tls``). While idle the reader
waits on the socket::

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

Verified TLS on native streams
------------------------------

The native client needs a PCC build with client ``StreamWriter.start_tls``
and a verified stream provider from ``pcc-gateway``. Use ``sslmode=verify-full``
with a DNS host name and an absolute PEM ``sslrootcert`` path. Native TLS
requires both certificate and hostname verification.

To test on macOS arm64, point ``PCC_CHECKOUT`` and ``PCC_GATEWAY_CHECKOUT``
at the corresponding local checkouts. Select OpenSSL 3 with
``PCC_OPENSSL_PREFIX`` if needed, then run::

    bash scripts/pcc_native_verify.sh --auth scram --sslmode verify-full

The test creates a disposable CA and a DNS certificate for ``localhost``.
It builds a temporary provider using the gateway Makefile, pins the artifact
digest and checks TLS on both database sessions. To use a prebuilt provider,
set ``PCC_TLS_PROVIDER_LIBRARY`` to its absolute path and
``PCC_TLS_PROVIDER_SHA256`` to the expected lowercase digest from a trusted
build. The native executable loads the provider dynamically.

Reference
---------

- https://www.postgresql.org/docs/10/static/logicaldecoding-example.html
- https://www.postgresql.org/docs/current/protocol-replication.html
