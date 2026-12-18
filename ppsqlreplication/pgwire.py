# -*- coding: utf-8 -*-
"""Sans-I/O PostgreSQL protocol (v3.0) core for logical replication.

Nothing in this module performs I/O.  Encoders return the exact bytes to
send; :class:`MessageDecoder` turns received bytes into whole backend
messages; the small state machines (:class:`StartupHandshake`,
:class:`SimpleQuery`, :class:`ReplicationStream`) consume those messages
and say what to send next.  Any transport (asyncio streams, a blocking
socket, pcc virtual threads) can drive the same code, so CPython is a
direct reference for other runtimes.

Wire formats follow the PostgreSQL "Frontend/Backend Protocol" and
"Streaming Replication Protocol" chapters.
"""

import base64
import hashlib
import hmac
import os
import struct

PROTOCOL_VERSION = 196608  # 3.0
SSL_REQUEST_CODE = 80877103

# Seconds between the Unix epoch and the PostgreSQL epoch (2000-01-01 UTC).
PG_EPOCH_OFFSET = 946684800

AUTH_OK = 0
AUTH_CLEARTEXT = 3
AUTH_MD5 = 5
AUTH_SASL = 10
AUTH_SASL_CONTINUE = 11
AUTH_SASL_FINAL = 12

SCRAM_SHA_256 = "SCRAM-SHA-256"


class ProtocolError(Exception):
    """The peer sent bytes that violate the protocol, or an unsupported request."""


class ServerError(Exception):
    """An ErrorResponse from the server; ``fields`` maps field codes to text."""

    def __init__(self, fields):
        self.fields = fields
        super().__init__(format_error_fields(fields))

    @property
    def severity(self):
        return self.fields.get("V") or self.fields.get("S")

    @property
    def sqlstate(self):
        return self.fields.get("C")

    @property
    def message(self):
        return self.fields.get("M")


def format_error_fields(fields):
    severity = fields.get("V") or fields.get("S") or "ERROR"
    text = "%s: %s" % (severity, fields.get("M", ""))
    if fields.get("C"):
        text += " (SQLSTATE %s)" % fields["C"]
    if fields.get("D"):
        text += "\nDETAIL: %s" % fields["D"]
    if fields.get("H"):
        text += "\nHINT: %s" % fields["H"]
    return text


# ---------------------------------------------------------------------------
# Frontend messages
# ---------------------------------------------------------------------------

def _cstring(text):
    if isinstance(text, str):
        text = text.encode("utf-8")
    if b"\x00" in text:
        raise ValueError("protocol strings cannot contain NUL bytes")
    return text + b"\x00"


def _frame(type_code, body):
    return type_code + struct.pack("!i", len(body) + 4) + body


def startup_message(params):
    """StartupMessage with protocol 3.0 and the given parameters, in order."""
    body = struct.pack("!i", PROTOCOL_VERSION)
    for name, value in params.items():
        if value is None:
            continue
        body += _cstring(name) + _cstring(value)
    body += b"\x00"
    return struct.pack("!i", len(body) + 4) + body


def ssl_request():
    return struct.pack("!ii", 8, SSL_REQUEST_CODE)


def query_message(sql):
    return _frame(b"Q", _cstring(sql))


def password_message(password):
    return _frame(b"p", _cstring(password))


def sasl_initial_response(mechanism, data):
    return _frame(b"p", _cstring(mechanism) + struct.pack("!i", len(data)) + data)


def sasl_response(data):
    return _frame(b"p", data)


def copy_data_message(payload):
    return _frame(b"d", payload)


def copy_done_message():
    return _frame(b"c", b"")


def terminate_message():
    return _frame(b"X", b"")


def md5_password(user, password, salt):
    """PostgreSQL's MD5 response: 'md5' + md5(md5(password + user) + salt)."""
    if isinstance(user, str):
        user = user.encode("utf-8")
    if isinstance(password, str):
        password = password.encode("utf-8")
    inner = hashlib.md5(password + user).hexdigest().encode("ascii")
    return "md5" + hashlib.md5(inner + salt).hexdigest()


# ---------------------------------------------------------------------------
# SQL text helpers for replication commands
# ---------------------------------------------------------------------------

def quote_ident(name):
    return '"' + name.replace('"', '""') + '"'


def quote_literal(value):
    if isinstance(value, bool):
        value = "true" if value else "false"
    return "'" + str(value).replace("'", "''") + "'"


def format_lsn(lsn):
    return "%X/%X" % ((lsn >> 32) & 0xFFFFFFFF, lsn & 0xFFFFFFFF)


def parse_lsn(text):
    high, low = text.split("/")
    return ((int(high, 16) & 0xFFFFFFFF) << 32) + (int(low, 16) & 0xFFFFFFFF)


def start_replication_sql(slot_name, start_lsn=0, options=None):
    """START_REPLICATION SLOT ... LOGICAL ... with quoted plugin options."""
    sql = "START_REPLICATION SLOT %s LOGICAL %s" % (
        quote_ident(slot_name), format_lsn(start_lsn))
    if options:
        parts = []
        for name, value in options.items():
            parts.append("%s %s" % (quote_ident(name), quote_literal(value)))
        sql += " (" + ", ".join(parts) + ")"
    return sql


# ---------------------------------------------------------------------------
# Backend messages
# ---------------------------------------------------------------------------

class Message(object):
    """One backend message: a one-character type and its body bytes."""

    def __init__(self, type_code, body):
        self.type = type_code
        self.body = body

    def __repr__(self):
        return "Message(%r, %d bytes)" % (self.type, len(self.body))


class MessageDecoder(object):
    """Incrementally split a byte stream into whole backend messages."""

    def __init__(self, max_message_bytes=1 << 30):
        self._buffer = bytearray()
        self._max = max_message_bytes

    def feed(self, data):
        self._buffer += data

    def buffered(self):
        return len(self._buffer)

    def next_message(self):
        """Return the next complete :class:`Message`, or None if incomplete."""
        if len(self._buffer) < 5:
            return None
        type_code = chr(self._buffer[0])
        length = struct.unpack_from("!i", self._buffer, 1)[0]
        if length < 4 or length > self._max:
            raise ProtocolError("invalid backend message length %d" % length)
        end = 1 + length
        if len(self._buffer) < end:
            return None
        body = bytes(self._buffer[5:end])
        del self._buffer[:end]
        return Message(type_code, body)

    def messages(self):
        result = []
        message = self.next_message()
        while message is not None:
            result.append(message)
            message = self.next_message()
        return result


def _read_cstring(body, offset):
    end = body.index(b"\x00", offset)
    return body[offset:end].decode("utf-8"), end + 1


def parse_authentication(body):
    """Return (code, data) for an 'R' message; data depends on the code."""
    code = struct.unpack_from("!i", body, 0)[0]
    rest = body[4:]
    if code == AUTH_MD5:
        return code, rest[:4]
    if code == AUTH_SASL:
        mechanisms = []
        offset = 0
        while offset < len(rest) and rest[offset] != 0:
            name, offset = _read_cstring(rest, offset)
            mechanisms.append(name)
        return code, mechanisms
    return code, rest


def parse_error_fields(body):
    fields = {}
    offset = 0
    while offset < len(body) and body[offset] != 0:
        code = chr(body[offset])
        value, offset = _read_cstring(body, offset + 1)
        fields[code] = value
    return fields


def parse_parameter_status(body):
    name, offset = _read_cstring(body, 0)
    value, _ = _read_cstring(body, offset)
    return name, value


def parse_backend_key_data(body):
    return struct.unpack_from("!iI", body, 0)


def parse_row_description(body):
    count = struct.unpack_from("!h", body, 0)[0]
    names = []
    offset = 2
    for _ in range(count):
        name, offset = _read_cstring(body, offset)
        names.append(name)
        offset += 18  # table oid, column, type oid, size, modifier, format
    return names


def parse_data_row(body):
    count = struct.unpack_from("!h", body, 0)[0]
    values = []
    offset = 2
    for _ in range(count):
        size = struct.unpack_from("!i", body, offset)[0]
        offset += 4
        if size < 0:
            values.append(None)
        else:
            values.append(body[offset:offset + size])
            offset += size
    return values


def parse_command_complete(body):
    return _read_cstring(body, 0)[0]


# ---------------------------------------------------------------------------
# Streaming replication payloads (inside CopyData)
# ---------------------------------------------------------------------------

class XLogData(object):
    """'w' payload: WAL starting at ``data_start``; ``data`` is the plugin output."""

    def __init__(self, data_start, wal_end, send_time, data):
        self.data_start = data_start
        self.wal_end = wal_end
        self.send_time = send_time
        self.data = data

    def __repr__(self):
        return "XLogData(%s, %d bytes)" % (format_lsn(self.data_start), len(self.data))


class PrimaryKeepalive(object):
    """'k' payload: the server's WAL end and whether it wants an immediate reply."""

    def __init__(self, wal_end, send_time, reply_requested):
        self.wal_end = wal_end
        self.send_time = send_time
        self.reply_requested = reply_requested

    def __repr__(self):
        return "PrimaryKeepalive(%s, reply=%r)" % (
            format_lsn(self.wal_end), self.reply_requested)


def parse_copy_payload(payload):
    kind = payload[:1]
    if kind == b"w":
        if len(payload) < 25:
            raise ProtocolError("truncated XLogData")
        data_start, wal_end, send_time = struct.unpack_from("!QQq", payload, 1)
        return XLogData(data_start, wal_end, send_time, payload[25:])
    if kind == b"k":
        if len(payload) < 18:
            raise ProtocolError("truncated primary keepalive")
        wal_end, send_time, reply = struct.unpack_from("!QqB", payload, 1)
        return PrimaryKeepalive(wal_end, send_time, reply != 0)
    raise ProtocolError("unknown replication message %r" % kind)


def pg_timestamp(unix_seconds):
    """Microseconds since 2000-01-01 UTC, as used by replication messages."""
    return int(round((unix_seconds - PG_EPOCH_OFFSET) * 1000000))


def standby_status_update(write_lsn, flush_lsn, apply_lsn, timestamp, reply=False):
    """'r' payload; wrap it with :func:`copy_data_message` before sending."""
    return b"r" + struct.pack(
        "!QQQqB", write_lsn, flush_lsn, apply_lsn, timestamp, 1 if reply else 0)


# ---------------------------------------------------------------------------
# SCRAM-SHA-256 (RFC 5802 / RFC 7677), without channel binding
# ---------------------------------------------------------------------------

def _hmac_sha256(key, message):
    return hmac.new(key, message, hashlib.sha256).digest()


def _xor(left, right):
    return bytes(a ^ b for a, b in zip(left, right))


def _scram_attributes(message):
    attributes = {}
    for part in message.split(","):
        if len(part) < 2 or part[1] != "=":
            raise ProtocolError("malformed SCRAM attribute %r" % part)
        attributes[part[0]] = part[2:]
    return attributes


class ScramSha256Client(object):
    """Client side of SCRAM-SHA-256 as PostgreSQL uses it.

    PostgreSQL authenticates the startup user, so the SCRAM user name is sent
    empty like libpq does.  The password is used as UTF-8 without SASLprep;
    that matches the server for passwords that SASLprep leaves unchanged,
    which includes all ASCII passwords.
    """

    def __init__(self, password, username="", nonce=None):
        if isinstance(password, str):
            password = password.encode("utf-8")
        self._password = password
        if nonce is None:
            nonce = base64.b64encode(os.urandom(18)).decode("ascii")
        self._client_nonce = nonce
        self._client_first_bare = "n=%s,r=%s" % (
            username.replace("=", "=3D").replace(",", "=2C"), nonce)
        self._auth_message = None
        self._salted_password = None

    def client_first(self):
        return ("n,," + self._client_first_bare).encode("ascii")

    def client_final(self, server_first):
        text = server_first.decode("utf-8")
        attributes = _scram_attributes(text)
        nonce = attributes.get("r", "")
        if not nonce.startswith(self._client_nonce) or nonce == self._client_nonce:
            raise ProtocolError("SCRAM server nonce does not extend the client nonce")
        salt = base64.b64decode(attributes["s"])
        iterations = int(attributes["i"])
        if iterations < 1:
            raise ProtocolError("SCRAM iteration count must be positive")
        self._salted_password = hashlib.pbkdf2_hmac(
            "sha256", self._password, salt, iterations)
        client_key = _hmac_sha256(self._salted_password, b"Client Key")
        stored_key = hashlib.sha256(client_key).digest()
        without_proof = "c=biws,r=" + nonce
        self._auth_message = ",".join(
            [self._client_first_bare, text, without_proof]).encode("utf-8")
        signature = _hmac_sha256(stored_key, self._auth_message)
        proof = base64.b64encode(_xor(client_key, signature)).decode("ascii")
        return (without_proof + ",p=" + proof).encode("ascii")

    def verify_server_final(self, server_final):
        if self._auth_message is None:
            raise ProtocolError("SCRAM server-final before client-final")
        attributes = _scram_attributes(server_final.decode("utf-8"))
        if "e" in attributes:
            raise ProtocolError("SCRAM server error: %s" % attributes["e"])
        server_key = _hmac_sha256(self._salted_password, b"Server Key")
        expected = _hmac_sha256(server_key, self._auth_message)
        received = base64.b64decode(attributes.get("v", ""))
        if not hmac.compare_digest(expected, received):
            raise ProtocolError("SCRAM server signature mismatch")


# ---------------------------------------------------------------------------
# Session state machines
# ---------------------------------------------------------------------------

class StartupHandshake(object):
    """Drive startup and authentication until the first ReadyForQuery.

    Call :meth:`initial` once and send its bytes, then feed every backend
    message to :meth:`receive` and send whatever it returns until ``done``.
    """

    def __init__(self, user, database=None, password=None, replication=None,
                 application_name=None, options=None):
        self.user = user
        self.password = password
        self.params = {"user": user}
        if database is not None:
            self.params["database"] = database
        if replication is not None:
            self.params["replication"] = replication
        if application_name is not None:
            self.params["application_name"] = application_name
        if options:
            for name, value in options.items():
                self.params[name] = value
        self.parameters = {}
        self.backend_key = None
        self.auth_method = None
        self.done = False
        self._scram = None

    def initial(self):
        return startup_message(self.params)

    def _need_password(self):
        if self.password is None:
            raise ProtocolError("server requested a password but none was given")
        return self.password

    def receive(self, message):
        kind = message.type
        if kind == "R":
            return self._authenticate(message.body)
        if kind == "S":
            name, value = parse_parameter_status(message.body)
            self.parameters[name] = value
        elif kind == "K":
            self.backend_key = parse_backend_key_data(message.body)
        elif kind == "E":
            # Startup errors end the session; there is no ReadyForQuery.
            raise ServerError(parse_error_fields(message.body))
        elif kind == "Z":
            self.done = True
        elif kind in ("N", "v"):
            pass  # notices and NegotiateProtocolVersion need no reply
        else:
            raise ProtocolError("unexpected %r during startup" % kind)
        return b""

    def _authenticate(self, body):
        code, data = parse_authentication(body)
        if code == AUTH_OK:
            if self.auth_method is None:
                self.auth_method = "trust"
            return b""
        if code == AUTH_CLEARTEXT:
            self.auth_method = "password"
            return password_message(self._need_password())
        if code == AUTH_MD5:
            self.auth_method = "md5"
            return password_message(md5_password(self.user, self._need_password(), data))
        if code == AUTH_SASL:
            if SCRAM_SHA_256 not in data:
                raise ProtocolError("no supported SASL mechanism in %r" % (data,))
            self.auth_method = "scram-sha-256"
            self._scram = ScramSha256Client(self._need_password())
            return sasl_initial_response(SCRAM_SHA_256, self._scram.client_first())
        if code == AUTH_SASL_CONTINUE:
            if self._scram is None:
                raise ProtocolError("SASLContinue without SASL")
            return sasl_response(self._scram.client_final(data))
        if code == AUTH_SASL_FINAL:
            if self._scram is None:
                raise ProtocolError("SASLFinal without SASL")
            self._scram.verify_server_final(data)
            return b""
        raise ProtocolError("unsupported authentication request %d" % code)


class QueryResult(object):
    def __init__(self, columns, rows, command_tag):
        self.columns = columns
        self.rows = rows
        self.command_tag = command_tag

    def dicts(self):
        return [dict(zip(self.columns, row)) for row in self.rows]


class SimpleQuery(object):
    """Collect the results of one simple-protocol Query.

    ``receive`` returns True on ReadyForQuery.  A server error is raised only
    then, so the connection is left in sync for the next query.  Column values
    are UTF-8 text (or None for NULL).
    """

    def __init__(self, sql):
        self.sql = sql
        self.results = []
        self.notices = []
        self.copy_both = False
        self._columns = []
        self._rows = []
        self._error = None

    def initial(self):
        return query_message(self.sql)

    def receive(self, message):
        kind = message.type
        if kind == "T":
            self._columns = parse_row_description(message.body)
            self._rows = []
        elif kind == "D":
            row = []
            for value in parse_data_row(message.body):
                row.append(None if value is None else value.decode("utf-8"))
            self._rows.append(row)
        elif kind == "C":
            self.results.append(QueryResult(
                self._columns, self._rows, parse_command_complete(message.body)))
            self._columns = []
            self._rows = []
        elif kind == "I":
            self.results.append(QueryResult([], [], ""))
        elif kind == "E":
            self._error = ServerError(parse_error_fields(message.body))
        elif kind == "N":
            self.notices.append(parse_error_fields(message.body))
        elif kind == "S":
            pass
        elif kind == "W":
            # START_REPLICATION switched the connection into COPY BOTH.
            self.copy_both = True
            return True
        elif kind == "Z":
            if self._error is not None:
                raise self._error
            return True
        else:
            raise ProtocolError("unexpected %r in query response" % kind)
        return False


class ReplicationStream(object):
    """Interpret backend messages once the connection is in COPY BOTH mode.

    ``receive`` returns an :class:`XLogData`, a :class:`PrimaryKeepalive`, or
    None for messages that carry no replication data.  ``ended`` becomes True
    when the server finishes the copy.
    """

    def __init__(self):
        self.ended = False
        self.notices = []

    def receive(self, message):
        kind = message.type
        if kind == "d":
            return parse_copy_payload(message.body)
        if kind == "E":
            raise ServerError(parse_error_fields(message.body))
        if kind == "N":
            self.notices.append(parse_error_fields(message.body))
            return None
        if kind == "c":
            self.ended = True
            return None
        if kind in ("C", "Z", "S"):
            return None
        raise ProtocolError("unexpected %r in replication stream" % kind)
