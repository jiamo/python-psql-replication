# Async suspension and verified replication on the combined local compiler

On 2026-12-19 UTC the macOS arm64 checks used client 1b5601bfd1bb771a7ff046630e95af447a7a9620,
PCC 21bd27370a255382a67a76a8b975f3a6cd8feae5 and gateway
9d1a5abfef3d334a877106a7fbdd14b98a9e6c1a. The compiler now transfers a
single suspended operand from its published root. These checks exercise
the compiler with the stream, readiness and OpenSSL changes together.

| PCC command | Result |
| --- | --- |
| `uv run --frozen pytest -x -vv --tb=short -n 2 tests/python/test_native_asyncio_nonblocking_streams.py tests/python/test_native_asyncio_stdlib_no_libpython.py tests/python/test_native_asyncio_taskgroup.py` | 29 passed in 417.22 s |
| `uv run --frozen pytest -x -vv --tb=short -n0 tests/python/test_async_suspension_roots.py` | 21 passed in 0.95 s |
| `uv run --frozen pytest -m integration -x -vv --tb=short -n0 tests/python/test_async_suspension_roots.py` | 3 passed in 30.13 s |

The three client commands were run with the same compiler and gateway
checkouts, no prebuilt provider and no OpenSSL prefix.

| Command | CPython 3.14.7 and native results against PostgreSQL 15.20 |
| --- | --- |
| `bash scripts/pcc_native_verify.sh --auth trust` | trust, TLS off, PASS |
| `bash scripts/pcc_native_verify.sh --auth scram` | SCRAM-SHA-256, TLS off, PASS |
| `bash scripts/pcc_native_verify.sh --auth scram --sslmode verify-full` | SCRAM-SHA-256, verified TLS on both sessions, PASS |

Both clients received the insert, update and delete in order and confirmed
their flush LSN. The verified run confirmed 1602730 for CPython and 160BED8
for the native client. Outputs matched after LSN normalization. The native
client ran with PATH set to /nonexistent. A wrong DNS SAN and an unrelated
CA each caused SSLCertVerificationError in both clients before login.
The DNS-only provider rejects an IP literal with SSLError during setup.
CPython reports an IP certificate mismatch.

The pcc0 self backend on CPython 3.15.0 compiled all 1,032 OpenSSL 3.4.1
units and the gateway provider using the [source build](2026-12-19-pcc-source-tls.md).
The provider build took 251.085 s and peaked at 2,160,836,608 bytes.
The native client and provider each load only libSystem directly.

| Mach-O artifact | SHA-256 |
| --- | --- |
| Client | abbeccd2c5ea7f33d26928f6bd641fd838df52c8396d1d387fa4f90650c740bf |
| Provider | 714b020c9b543d95351141c4709d35892530cf9085932a3899e3383322a11e6a |

The [four-target checks](2026-12-19-four-target-asyncio.md) used the earlier
readiness revision. The Windows PE ran under Wine. A Windows x64 kernel
run of the stream tests remains open.
