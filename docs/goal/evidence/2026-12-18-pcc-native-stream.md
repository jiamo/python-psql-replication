# 2026-12-18 Native pcc replication stream verification

Rows: `PCC-P1-NATIVE-STREAM-VERIFY`, `PCC-P2-NATIVE-SCRAM`, `PCC-P2-NATIVE-TLS`

## Inputs

- Program: `scripts/live_verify_async.py`, unchanged between the CPython and
  native runs. Package: `ppsqlreplication` (pgwire, aio, wal2json).
- pcc: worktree `~/my/worktrees/pcc-pgwire-stdlib-gaps`, branch
  `pgwire/stdlib-gaps` at `3ff7dbb26` plus uncommitted stdlib fixes:
  - `hmac`: digestmod is honoured, and `compare_digest` and `digest` were added.
    Before the fix, `hmac.new(k, m, hashlib.sha256)` computed HMAC-SHA1.
  - `hashlib.pbkdf2_hmac` was added.
  - `json.loads` accepts bytes and bytearray, with CPython's encoding detection.
  - The new pcc test `tests/python/test_stdlib_hmac_pbkdf2_json_bytes.py` passes.
    The related pcc regressions also pass: 26 passed under the watchdog and
    performance lock.
- Build: strict `--python-libpython off`, self backend, through
  `scripts/run_process_tree_sample.py --performance-lock`.
  - Input key `72d16423df331605`.
  - 144 s, peak tree RSS 2.82 GiB.
  - Dynamic dependencies: `/usr/lib/libSystem.B.dylib` only.
- Database: Docker `postgres:15` with wal2json (image `ppsql-repl-verify:ready`).
  The container is removed by the EXIT trap after every run.

## Results

| Gate | CPython | Native |
| --- | --- | --- |
| `pcc_native_verify.sh` (trust, plaintext) | PASS | PASS, output identical after LSN normalization |
| `--auth scram` | PASS | PASS, identical; SCRAM-SHA-256 including server signature check |
| `--auth scram --sslmode require` | PASS (TLS replication stream confirmed) | FAIL, see below |

The native run observed the same three events as CPython:
`WriteRowEvent`, `UpdateRowEvent` and `DeleteRowEvent` on `public.verify_async_t`.
The server's `confirmed_flush_lsn` equalled the reader's `flush_lsn` in both runs.

Native TLS diagnostic:

```
File ".../ppsqlreplication/aio.py", line 134, in _negotiate_tls
NotImplementedError: TLS needs asyncio StreamWriter.start_tls (CPython 3.11+); use sslmode=disable on this runtime
```

pcc's asyncio `StreamWriter` has no `start_tls`, and pcc's `ssl` module is
only a context shell. PostgreSQL negotiates TLS inside an already-open
plaintext connection (SSLRequest, then `S`, then the handshake). The
pcc-gateway TLS client handshakes only at connect time and cannot upgrade an
existing socket. The owner is pcc (asyncio `start_tls` with a TLS provider) or
pcc-gateway (TLS upgrade on an existing fd). This repository does not work
around it.

## Earlier failure on the unpatched main checkout (`a92f46671`)

- SCRAM failed with `AttributeError: 'module' object has no attribute 'pbkdf2_hmac'`.
- Trust got through connect, startup, provisioning, START_REPLICATION and
  XLogData. It then crashed with SIGSEGV in `py_str_char_at_byte` from
  `json.loads(bytes)`. pcc trusts the `str` annotation of `json.loads`
  without a runtime guard; that unsoundness is still open in pcc.

## Open

- The pcc fixes are local and uncommitted, with no pcc issue yet.
  `bash scripts/pcc_native_verify.sh` with the default `PCC_CHECKOUT`
  (`~/my/pcc`) still fails until they land.
- `pcc/dist/transport.py` and `pcc/dist/tcp_transport.py` call
  `hmac.new(..., hashlib.sha256)`. Natively compiled before this fix, they
  computed SHA-1.
