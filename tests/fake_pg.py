"""Scripted fake PostgreSQL backend for offline tests (never a real server).

It speaks enough of protocol 3.0 over a loopback asyncio server to drive
``ppsqlreplication.aio``: SSLRequest, trust/cleartext/MD5/SCRAM-SHA-256
authentication, simple queries and a scripted COPY BOTH replication stream.
"""

import asyncio
import base64
import hashlib
import hmac
import json
import struct

SSL_CODE = 80877103


def backend(type_code, body=b""):
    return type_code + struct.pack("!i", len(body) + 4) + body


def cstr(text):
    return text.encode() + b"\x00"


def auth(code, data=b""):
    return backend(b"R", struct.pack("!i", code) + data)


def error_body(**fields):
    body = b""
    for code, value in fields.items():
        body += code.encode() + cstr(value)
    return body + b"\x00"


def ready():
    return backend(b"Z", b"I")


def row_description(*names):
    body = struct.pack("!h", len(names))
    for name in names:
        body += cstr(name) + struct.pack("!ihihih", 0, 0, 25, -1, -1, 0)
    return backend(b"T", body)


def data_row(*values):
    body = struct.pack("!h", len(values))
    for value in values:
        if value is None:
            body += struct.pack("!i", -1)
        else:
            raw = str(value).encode()
            body += struct.pack("!i", len(raw)) + raw
    return backend(b"D", body)


def xlog(data_start, payload, wal_end=None):
    if wal_end is None:
        wal_end = data_start
    return b"w" + struct.pack("!QQq", data_start, wal_end, 0) + payload


def keepalive(wal_end, reply):
    return b"k" + struct.pack("!QqB", wal_end, 0, 1 if reply else 0)


def wal2json_frame(nextlsn, changes):
    return json.dumps({"nextlsn": nextlsn, "change": list(changes)}).encode()


def insert_change(table, row_id, data, schema="public"):
    return {"kind": "insert", "schema": schema, "table": table,
            "columnnames": ["id", "data"], "columntypes": ["integer", "text"],
            "columnvalues": [row_id, data]}


def update_change(table, row_id, data, schema="public"):
    change = insert_change(table, row_id, data, schema)
    change["kind"] = "update"
    change["oldkeys"] = {"keynames": ["id"], "keytypes": ["integer"], "keyvalues": [row_id]}
    return change


def delete_change(table, row_id, schema="public"):
    return {"kind": "delete", "schema": schema, "table": table,
            "oldkeys": {"keynames": ["id"], "keytypes": ["integer"], "keyvalues": [row_id]}}


class FakeScramServer(object):
    """Server half of SCRAM-SHA-256, written from RFC 5802 for the tests."""

    def __init__(self, password, salt=b"0123456789abcdef", iterations=4096):
        self.salted = hashlib.pbkdf2_hmac("sha256", password.encode(), salt, iterations)
        self.salt = salt
        self.iterations = iterations

    def first(self, client_first):
        assert client_first.startswith(b"n,,")
        self.client_first_bare = client_first[3:].decode()
        client_nonce = self.client_first_bare.split("r=", 1)[1]
        self.server_first = "r=%sSERVERPART,s=%s,i=%d" % (
            client_nonce, base64.b64encode(self.salt).decode(), self.iterations)
        return self.server_first.encode()

    def final(self, client_final):
        text = client_final.decode()
        without_proof, proof = text.rsplit(",p=", 1)
        auth_message = ",".join([self.client_first_bare, self.server_first, without_proof]).encode()
        client_key = hmac.new(self.salted, b"Client Key", hashlib.sha256).digest()
        stored_key = hashlib.sha256(client_key).digest()
        signature = hmac.new(stored_key, auth_message, hashlib.sha256).digest()
        recovered = bytes(a ^ b for a, b in zip(base64.b64decode(proof), signature))
        if hashlib.sha256(recovered).digest() != stored_key:
            return None
        server_key = hmac.new(self.salted, b"Server Key", hashlib.sha256).digest()
        return b"v=" + base64.b64encode(hmac.new(server_key, auth_message, hashlib.sha256).digest())


class StatusUpdate(object):
    def __init__(self, payload):
        assert payload[:1] == b"r", payload
        (self.write_lsn, self.flush_lsn, self.apply_lsn,
         self.clock, reply) = struct.unpack("!QQQqB", payload[1:])
        self.reply = reply != 0

    def __repr__(self):
        return "StatusUpdate(write=%x, flush=%x, reply=%r)" % (
            self.write_lsn, self.flush_lsn, self.reply)


class Session(object):
    def __init__(self):
        self.ssl_requested = False
        self.tls = False
        self.params = {}
        self.queries = []
        self.statuses = []
        self.terminated = False
        self.auth_ok = False


async def read_frontend(reader):
    type_code = await reader.readexactly(1)
    length = struct.unpack("!i", await reader.readexactly(4))[0]
    body = await reader.readexactly(length - 4)
    return type_code, body


class FakeBackend(object):
    """Loopback server; one scripted behaviour per accepted connection.

    ``scripts[i]`` is the action list for the i-th START_REPLICATION:
    ("frame", payload), ("slow_frame", payload), ("wait_status", n),
    ("sleep", seconds), ("end",) or ("drop",).  ``start_errors[i]`` makes the
    i-th START_REPLICATION fail with that error-field dict instead.
    """

    def __init__(self, auth_method="trust", password="secret", ssl_answer=b"N",
                 server_ssl_context=None, after_ssl_answer=b"", query_results=None,
                 scripts=None, start_errors=None):
        self.auth_method = auth_method
        self.password = password
        self.ssl_answer = ssl_answer
        self.server_ssl_context = server_ssl_context
        self.after_ssl_answer = after_ssl_answer
        self.query_results = query_results or {}
        self.scripts = list(scripts or [])
        self.start_errors = list(start_errors or [])
        self.sessions = []
        self.replications = 0
        self.server = None
        self.port = None
        self._tasks = set()

    async def start(self):
        self.server = await asyncio.start_server(self._accept, "127.0.0.1", 0)
        self.port = self.server.sockets[0].getsockname()[1]
        return self

    async def stop(self):
        self.server.close()
        await self.server.wait_closed()
        for task in list(self._tasks):
            task.cancel()
        for task in list(self._tasks):
            try:
                await task
            except BaseException:
                pass

    def dsn(self, **extra):
        values = {"host": "127.0.0.1", "port": str(self.port), "user": "u",
                  "password": self.password, "dbname": "d", "sslmode": "disable"}
        values.update(extra)
        return " ".join("%s=%s" % item for item in values.items())

    async def wait_statuses(self, session, count, timeout=5.0):
        loop = asyncio.get_running_loop()
        end = loop.time() + timeout
        while len(session.statuses) < count:
            if loop.time() > end:
                raise AssertionError("expected %d status updates, got %r" % (count, session.statuses))
            await asyncio.sleep(0.005)

    async def _accept(self, reader, writer):
        task = asyncio.current_task()
        self._tasks.add(task)
        session = Session()
        self.sessions.append(session)
        try:
            await self._serve(reader, writer, session)
        except (asyncio.IncompleteReadError, ConnectionError, asyncio.CancelledError):
            pass
        finally:
            self._tasks.discard(task)
            writer.close()

    async def _serve(self, reader, writer, session):
        length, code = struct.unpack("!ii", await reader.readexactly(8))
        if code == SSL_CODE:
            session.ssl_requested = True
            writer.write(self.ssl_answer + self.after_ssl_answer)
            await writer.drain()
            if self.ssl_answer == b"S":
                await writer.start_tls(self.server_ssl_context)
                session.tls = True
            length, code = struct.unpack("!ii", await reader.readexactly(8))
        assert code == 196608, code
        parts = (await reader.readexactly(length - 8)).split(b"\x00")
        for i in range(0, len(parts) - 1, 2):
            if parts[i]:
                session.params[parts[i].decode()] = parts[i + 1].decode()
        if not await self._authenticate(reader, writer, session):
            return
        session.auth_ok = True
        writer.write(backend(b"S", cstr("server_version") + cstr("15.4"))
                     + backend(b"K", struct.pack("!iI", 1, 2)) + ready())
        await writer.drain()
        while True:
            type_code, body = await read_frontend(reader)
            if type_code == b"X":
                session.terminated = True
                return
            assert type_code == b"Q", type_code
            sql = body[:-1].decode()
            session.queries.append(sql)
            if sql.startswith("START_REPLICATION"):
                if await self._replicate(reader, writer, session):
                    return
            else:
                await self._answer_query(writer, sql)

    async def _fail(self, writer, code, message):
        writer.write(backend(b"E", error_body(S="FATAL", V="FATAL", C=code, M=message)))
        await writer.drain()
        return False

    async def _authenticate(self, reader, writer, session):
        method = self.auth_method
        if method == "trust":
            writer.write(auth(0))
            return True
        if method in ("password", "md5"):
            salt = b"\x01\x02\x03\x04"
            writer.write(auth(3) if method == "password" else auth(5, salt))
            await writer.drain()
            _, body = await read_frontend(reader)
            given = body[:-1].decode()
            if method == "password":
                expected = self.password
            else:
                user = session.params["user"].encode()
                inner = hashlib.md5(self.password.encode() + user).hexdigest().encode()
                expected = "md5" + hashlib.md5(inner + salt).hexdigest()
            if given != expected:
                return await self._fail(writer, "28P01", "password authentication failed")
            writer.write(auth(0))
            return True
        assert method == "scram"
        server = FakeScramServer(self.password)
        writer.write(auth(10, cstr("SCRAM-SHA-256") + b"\x00"))
        await writer.drain()
        _, body = await read_frontend(reader)
        mechanism, rest = body.split(b"\x00", 1)
        assert mechanism == b"SCRAM-SHA-256"
        size = struct.unpack("!i", rest[:4])[0]
        writer.write(auth(11, server.first(rest[4:4 + size])))
        await writer.drain()
        _, client_final = await read_frontend(reader)
        server_final = server.final(client_final)
        if server_final is None:
            return await self._fail(writer, "28P01", "password authentication failed")
        writer.write(auth(12, server_final) + auth(0))
        return True

    async def _answer_query(self, writer, sql):
        result = self.query_results.get(sql)
        if isinstance(result, dict):
            writer.write(backend(b"E", error_body(S="ERROR", C=result["code"], M=result["message"])) + ready())
        elif result is None:
            writer.write(backend(b"C", cstr("OK")) + ready())
        else:
            columns, rows = result
            data = row_description(*columns)
            for row in rows:
                data += data_row(*row)
            writer.write(data + backend(b"C", cstr("SELECT %d" % len(rows))) + ready())
        await writer.drain()

    async def _replicate(self, reader, writer, session):
        """Run one scripted stream; return True when the connection should end."""
        index = self.replications
        self.replications += 1
        if index < len(self.start_errors) and self.start_errors[index]:
            fields = self.start_errors[index]
            writer.write(backend(b"E", error_body(S="ERROR", C=fields["code"], M=fields["message"])) + ready())
            await writer.drain()
            return False
        writer.write(backend(b"W", b"\x00\x00\x00"))
        await writer.drain()

        async def collect():
            while True:
                type_code, body = await read_frontend(reader)
                if type_code == b"d":
                    session.statuses.append(StatusUpdate(body))
                elif type_code == b"X":
                    session.terminated = True
                    return

        collector = asyncio.ensure_future(collect())
        try:
            script = self.scripts[index] if index < len(self.scripts) else []
            for action in script:
                kind = action[0]
                if kind == "frame":
                    writer.write(backend(b"d", action[1]))
                    await writer.drain()
                elif kind == "slow_frame":
                    for byte in backend(b"d", action[1]):
                        writer.write(bytes([byte]))
                        await writer.drain()
                        await asyncio.sleep(0)
                elif kind == "wait_status":
                    await self.wait_statuses(session, action[1])
                elif kind == "sleep":
                    await asyncio.sleep(action[1])
                elif kind == "end":
                    writer.write(backend(b"c") + backend(b"C", cstr("COPY 0")) + ready())
                    await writer.drain()
                elif kind == "drop":
                    return True
                else:
                    raise AssertionError("unknown action %r" % (action,))
            try:
                await collector
            except (asyncio.IncompleteReadError, ConnectionError):
                pass
            return True
        finally:
            collector.cancel()
