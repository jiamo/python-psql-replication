import base64
import hashlib
import hmac
import os
import struct
import subprocess
import sys

import pytest

from ppsqlreplication import pgwire
from ppsqlreplication.pgwire import Message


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


def decode_all(data):
    decoder = pgwire.MessageDecoder()
    decoder.feed(data)
    return decoder.messages()


# -- frontend encoders ------------------------------------------------------

def test_startup_message_bytes():
    data = pgwire.startup_message(
        {"user": "u", "database": "d", "replication": "database", "skip": None})
    body = struct.pack("!i", 196608) + b"user\x00u\x00database\x00d\x00replication\x00database\x00\x00"
    assert data == struct.pack("!i", len(body) + 4) + body


def test_ssl_request_bytes():
    assert pgwire.ssl_request() == b"\x00\x00\x00\x08\x04\xd2\x16\x2f"


def test_query_and_simple_frames():
    assert pgwire.query_message("SELECT 1") == b"Q\x00\x00\x00\x0dSELECT 1\x00"
    assert pgwire.copy_done_message() == b"c\x00\x00\x00\x04"
    assert pgwire.terminate_message() == b"X\x00\x00\x00\x04"
    assert pgwire.copy_data_message(b"ab") == b"d\x00\x00\x00\x06ab"
    assert pgwire.password_message("pw") == b"p\x00\x00\x00\x07pw\x00"


def test_sasl_frames():
    data = pgwire.sasl_initial_response("SCRAM-SHA-256", b"n,,n=,r=x")
    body = b"SCRAM-SHA-256\x00" + struct.pack("!i", 9) + b"n,,n=,r=x"
    assert data == b"p" + struct.pack("!i", len(body) + 4) + body
    assert pgwire.sasl_response(b"c=biws") == b"p\x00\x00\x00\x0ac=biws"


def test_strings_with_nul_are_rejected():
    with pytest.raises(ValueError):
        pgwire.query_message("SELECT '\x00'")


def test_md5_password_matches_postgres_formula():
    # Independently computed with the md5(1) CLI:
    # md5(md5("password" + "replication") + salt)
    assert pgwire.md5_password("replication", "password", b"\x01\x02\x03\x04") == \
        "md51d3c07fdb4ced6f824217e9327c3e0a4"


def test_start_replication_sql_quotes_names_and_values():
    sql = pgwire.start_replication_sql(
        'sl"ot', 0x16B3748, {"include-lsn": True, "add-tables": "public.o'k"})
    assert sql == ('START_REPLICATION SLOT "sl""ot" LOGICAL 0/16B3748 '
                   '("include-lsn" \'true\', "add-tables" \'public.o\'\'k\')')
    assert pgwire.start_replication_sql("s") == 'START_REPLICATION SLOT "s" LOGICAL 0/0'


def test_lsn_round_trip():
    assert pgwire.format_lsn(0x100000002) == "1/2"
    assert pgwire.parse_lsn("1/2") == 0x100000002
    assert pgwire.parse_lsn(pgwire.format_lsn(0xABCDEF0123456789)) == 0xABCDEF0123456789


# -- decoder ----------------------------------------------------------------

def test_decoder_handles_byte_by_byte_and_coalesced_input():
    stream = (auth(0) + backend(b"S", cstr("server_version") + cstr("15.4"))
              + backend(b"Z", b"I"))
    decoder = pgwire.MessageDecoder()
    seen = []
    for i in range(len(stream)):
        decoder.feed(stream[i:i + 1])
        seen.extend(decoder.messages())
    assert [m.type for m in seen] == ["R", "S", "Z"]
    assert seen[2].body == b"I"
    assert decoder.buffered() == 0

    coalesced = decode_all(stream + stream)
    assert [m.type for m in coalesced] == ["R", "S", "Z"] * 2


def test_decoder_keeps_partial_message_buffered():
    decoder = pgwire.MessageDecoder()
    decoder.feed(backend(b"Z", b"I")[:5])
    assert decoder.next_message() is None
    assert decoder.buffered() == 5


def test_decoder_rejects_invalid_length():
    decoder = pgwire.MessageDecoder()
    decoder.feed(b"Z\x00\x00\x00\x02")
    with pytest.raises(pgwire.ProtocolError):
        decoder.next_message()


def test_parse_backend_bodies():
    assert pgwire.parse_parameter_status(cstr("a") + cstr("b")) == ("a", "b")
    assert pgwire.parse_backend_key_data(struct.pack("!iI", 42, 0xFFFFFFFF)) == (42, 0xFFFFFFFF)
    assert pgwire.parse_authentication(struct.pack("!i", 5) + b"salt") == (5, b"salt")
    assert pgwire.parse_authentication(
        struct.pack("!i", 10) + cstr("SCRAM-SHA-256-PLUS") + cstr("SCRAM-SHA-256") + b"\x00"
    ) == (10, ["SCRAM-SHA-256-PLUS", "SCRAM-SHA-256"])
    fields = pgwire.parse_error_fields(error_body(S="ERROR", V="ERROR", C="42P01", M="nope"))
    err = pgwire.ServerError(fields)
    assert (err.severity, err.sqlstate, err.message) == ("ERROR", "42P01", "nope")
    assert "42P01" in str(err)


# -- replication payloads ---------------------------------------------------

def test_xlogdata_and_keepalive_parse():
    payload = b"w" + struct.pack("!QQq", 0x10, 0x20, 7) + b'{"change":[]}'
    record = pgwire.parse_copy_payload(payload)
    assert isinstance(record, pgwire.XLogData)
    assert (record.data_start, record.wal_end, record.send_time) == (0x10, 0x20, 7)
    assert record.data == b'{"change":[]}'

    keepalive = pgwire.parse_copy_payload(b"k" + struct.pack("!QqB", 0x30, 9, 1))
    assert isinstance(keepalive, pgwire.PrimaryKeepalive)
    assert (keepalive.wal_end, keepalive.send_time, keepalive.reply_requested) == (0x30, 9, True)


def test_truncated_and_unknown_payloads_are_rejected():
    with pytest.raises(pgwire.ProtocolError):
        pgwire.parse_copy_payload(b"w" + b"\x00" * 10)
    with pytest.raises(pgwire.ProtocolError):
        pgwire.parse_copy_payload(b"k" + b"\x00" * 3)
    with pytest.raises(pgwire.ProtocolError):
        pgwire.parse_copy_payload(b"z")


def test_standby_status_update_layout():
    data = pgwire.standby_status_update(0x16B3748, 0x16B3740, 0, 1, True)
    assert data == bytes.fromhex(
        "72" "00000000016b3748" "00000000016b3740" "0000000000000000"
        "0000000000000001" "01")


def test_pg_timestamp_epoch():
    assert pgwire.pg_timestamp(946684800) == 0
    assert pgwire.pg_timestamp(946684801.5) == 1500000


# -- SCRAM ------------------------------------------------------------------

RFC7677_CLIENT_FIRST = b"n,,n=user,r=rOprNGfwEbeRWgbNEkqO"
RFC7677_SERVER_FIRST = (b"r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
                        b"s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
RFC7677_CLIENT_FINAL = (b"c=biws,r=rOprNGfwEbeRWgbNEkqO%hvYDpWUa2RaTCAfuxFIlj)hNlF$k0,"
                        b"p=dHzbZapWIk4jUhN+Ute9ytag9zjfMHgsqmmiz7AndVQ=")
RFC7677_SERVER_FINAL = b"v=6rriTRBi23WpRR/wtup+mMhUZUn/dB5nLTJRsjl95G4="


def rfc_client():
    return pgwire.ScramSha256Client("pencil", username="user", nonce="rOprNGfwEbeRWgbNEkqO")


def test_scram_reproduces_rfc7677_exchange():
    client = rfc_client()
    assert client.client_first() == RFC7677_CLIENT_FIRST
    assert client.client_final(RFC7677_SERVER_FIRST) == RFC7677_CLIENT_FINAL
    client.verify_server_final(RFC7677_SERVER_FINAL)


def test_scram_rejects_wrong_server_signature():
    client = rfc_client()
    client.client_final(RFC7677_SERVER_FIRST)
    bad = b"v=" + base64.b64encode(b"\x00" * 32)
    with pytest.raises(pgwire.ProtocolError):
        client.verify_server_final(bad)


def test_scram_rejects_nonce_not_extending_client_nonce():
    with pytest.raises(pgwire.ProtocolError):
        rfc_client().client_final(b"r=otherNonce,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")
    with pytest.raises(pgwire.ProtocolError):
        rfc_client().client_final(b"r=rOprNGfwEbeRWgbNEkqO,s=W22ZaJ0SNY7soEsUEjb6gQ==,i=4096")


def test_scram_server_error_attribute():
    client = rfc_client()
    client.client_final(RFC7677_SERVER_FIRST)
    with pytest.raises(pgwire.ProtocolError, match="invalid-proof"):
        client.verify_server_final(b"e=invalid-proof")


def test_default_scram_nonce_is_random_printable():
    first = pgwire.ScramSha256Client("pw").client_first()
    second = pgwire.ScramSha256Client("pw").client_first()
    assert first.startswith(b"n,,n=,r=") and first != second
    assert b"," not in first[len(b"n,,n=,r="):]


# -- startup handshake ------------------------------------------------------

def run_handshake(handshake, server_messages):
    sent = []
    for message in decode_all(server_messages):
        reply = handshake.receive(message)
        if reply:
            sent.append(reply)
    return sent


def ready_tail():
    return (backend(b"S", cstr("server_version") + cstr("15.4"))
            + backend(b"K", struct.pack("!iI", 7, 99)) + backend(b"Z", b"I"))


def test_trust_handshake():
    handshake = pgwire.StartupHandshake("u", database="d", replication="database")
    assert handshake.initial() == pgwire.startup_message(
        {"user": "u", "database": "d", "replication": "database"})
    assert run_handshake(handshake, auth(0) + ready_tail()) == []
    assert handshake.done and handshake.auth_method == "trust"
    assert handshake.parameters == {"server_version": "15.4"}
    assert handshake.backend_key == (7, 99)


def test_cleartext_and_md5_handshakes():
    clear = pgwire.StartupHandshake("u", password="pw")
    assert run_handshake(clear, auth(3) + auth(0) + ready_tail()) == [pgwire.password_message("pw")]
    assert clear.auth_method == "password"

    md5 = pgwire.StartupHandshake("replication", password="password")
    sent = run_handshake(md5, auth(5, b"\x01\x02\x03\x04") + auth(0) + ready_tail())
    assert sent == [pgwire.password_message("md51d3c07fdb4ced6f824217e9327c3e0a4")]
    assert md5.done and md5.auth_method == "md5"


class FakeScramServer(object):
    """Server half of SCRAM-SHA-256, written from RFC 5802 for the test."""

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
        assert hashlib.sha256(recovered).digest() == stored_key, "client proof rejected"
        server_key = hmac.new(self.salted, b"Server Key", hashlib.sha256).digest()
        return b"v=" + base64.b64encode(hmac.new(server_key, auth_message, hashlib.sha256).digest())


def test_scram_handshake_against_independent_server():
    server = FakeScramServer("secret")
    handshake = pgwire.StartupHandshake("u", password="secret")
    decoder = pgwire.MessageDecoder()

    def step(data):
        decoder.feed(data)
        return [handshake.receive(m) for m in decoder.messages()]

    initial = step(auth(10, cstr("SCRAM-SHA-256-PLUS") + cstr("SCRAM-SHA-256") + b"\x00"))[0]
    sasl = decode_all(initial)[0].body  # frontend frames share the backend framing
    mechanism, rest = sasl.split(b"\x00", 1)
    assert mechanism == b"SCRAM-SHA-256"
    client_first = rest[4:4 + struct.unpack("!i", rest[:4])[0]]

    final = step(auth(11, server.first(client_first)))[0]
    client_final = decode_all(final)[0].body
    replies = step(auth(12, server.final(client_final)) + auth(0) + ready_tail())
    assert replies == [b"", b"", b"", b"", b""]
    assert handshake.done and handshake.auth_method == "scram-sha-256"


def test_scram_handshake_rejects_forged_server_final():
    server = FakeScramServer("secret")
    handshake = pgwire.StartupHandshake("u", password="secret")
    initial = handshake.receive(decode_all(auth(10, cstr("SCRAM-SHA-256") + b"\x00"))[0])
    rest = decode_all(initial)[0].body.split(b"\x00", 1)[1]
    final = handshake.receive(decode_all(auth(11, server.first(rest[4:])))[0])
    assert final
    forged = auth(12, b"v=" + base64.b64encode(b"\x01" * 32))
    with pytest.raises(pgwire.ProtocolError, match="signature"):
        handshake.receive(decode_all(forged)[0])


def test_handshake_errors():
    with pytest.raises(pgwire.ProtocolError, match="password"):
        run_handshake(pgwire.StartupHandshake("u"), auth(3))
    with pytest.raises(pgwire.ProtocolError, match="unsupported"):
        run_handshake(pgwire.StartupHandshake("u", password="x"), auth(7))
    with pytest.raises(pgwire.ProtocolError, match="SASL mechanism"):
        run_handshake(pgwire.StartupHandshake("u", password="x"),
                      auth(10, cstr("SCRAM-SHA-256-PLUS") + b"\x00"))
    with pytest.raises(pgwire.ServerError) as info:
        run_handshake(pgwire.StartupHandshake("u"),
                      backend(b"E", error_body(S="FATAL", C="28P01", M="auth failed")))
    assert info.value.sqlstate == "28P01"


# -- simple query and replication stream -------------------------------------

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
            raw = value.encode()
            body += struct.pack("!i", len(raw)) + raw
    return backend(b"D", body)


def test_simple_query_collects_rows_and_tags():
    query = pgwire.SimpleQuery("IDENTIFY_SYSTEM")
    assert query.initial() == pgwire.query_message("IDENTIFY_SYSTEM")
    stream = (row_description("systemid", "timeline", "xlogpos", "dbname")
              + data_row("7", "1", "0/16B3748", None)
              + backend(b"C", cstr("IDENTIFY_SYSTEM"))
              + backend(b"N", error_body(S="NOTICE", M="hello"))
              + backend(b"Z", b"I"))
    done = [query.receive(m) for m in decode_all(stream)]
    assert done == [False, False, False, False, True]
    result = query.results[0]
    assert result.command_tag == "IDENTIFY_SYSTEM"
    assert result.dicts() == [{"systemid": "7", "timeline": "1", "xlogpos": "0/16B3748", "dbname": None}]
    assert query.notices[0]["M"] == "hello"


def test_simple_query_defers_error_until_ready():
    query = pgwire.SimpleQuery("SELECT nope")
    messages = decode_all(backend(b"E", error_body(S="ERROR", C="42703", M="no column"))
                          + backend(b"Z", b"I"))
    assert query.receive(messages[0]) is False
    with pytest.raises(pgwire.ServerError, match="42703"):
        query.receive(messages[1])


def test_simple_query_detects_copy_both():
    query = pgwire.SimpleQuery("START_REPLICATION SLOT s LOGICAL 0/0")
    message = decode_all(backend(b"W", b"\x00\x00\x00"))[0]
    assert query.receive(message) is True and query.copy_both


def test_replication_stream_messages():
    stream = pgwire.ReplicationStream()
    xlog = backend(b"d", b"w" + struct.pack("!QQq", 1, 2, 3) + b"{}")
    keepalive = backend(b"d", b"k" + struct.pack("!QqB", 5, 6, 0))
    records = [stream.receive(m) for m in decode_all(xlog + keepalive + backend(b"c"))]
    assert isinstance(records[0], pgwire.XLogData) and records[0].data == b"{}"
    assert isinstance(records[1], pgwire.PrimaryKeepalive) and not records[1].reply_requested
    assert records[2] is None and stream.ended
    with pytest.raises(pgwire.ServerError):
        stream.receive(decode_all(backend(b"E", error_body(S="ERROR", M="slot gone")))[0])
    with pytest.raises(pgwire.ProtocolError):
        stream.receive(Message("D", b""))


# -- import isolation --------------------------------------------------------

def test_pgwire_import_pulls_no_driver_or_io_modules():
    code = (
        "import sys; import ppsqlreplication.pgwire; "
        "bad = [m for m in ('psycopg2', 'socket', 'asyncio', 'ssl') if m in sys.modules]; "
        "print(bad); sys.exit(1 if bad else 0)"
    )
    root = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
    result = subprocess.run([sys.executable, "-c", code], cwd=root,
                            capture_output=True, text=True)
    assert result.returncode == 0, result.stdout + result.stderr


def test_package_still_exposes_logic_stream_reader():
    from ppsqlreplication import LogicStreamReader
    from ppsqlreplication.logic_stream import LogicStreamReader as direct
    assert LogicStreamReader is direct
