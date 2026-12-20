# Native readiness and replication on one PCC revision

All runs used the self backend of public PCC
`2354b2072a5815d3bf4f62c57be6b3cebe8aec27` with CPython 3.15.0 hosting pcc0.
The reader source was unchanged at `a57ee82ab00a06e574fe4fbb7e9324613ba8c70a`.

| Target | Result |
| --- | --- |
| macOS arm64 | All 29 tests in the three asyncio files passed in 410.10 s. |
| Linux arm64 | Four static ELF programs matched the CPython outputs. The idle read took 1.016 s with 80 context switches. |
| Linux x86_64 | Four static ELF programs matched the CPython outputs. The idle read took 1.127 s with 112 context switches. |
| Windows x86_64 | All five tests passed on [Windows Server 2022](2026-12-20-windows-kernel-asyncio.md), including native listener registration. |

The macOS run used this command in the PCC checkout.

```sh
uv run --frozen pytest -x -n 2 -q --tb=short tests/python/test_native_asyncio_nonblocking_streams.py tests/python/test_native_asyncio_stdlib_no_libpython.py tests/python/test_native_asyncio_taskgroup.py
```

On Linux, the four unchanged program bodies exercised the idle read, a
refused connection, flushing queued data on close and write backpressure.
PCC cross-compiled each program on macOS. Docker ran the binaries with
external networking disabled on linux/arm64 and linux/amd64. The amd64
target used Docker's translation on the arm64 host. The driver compared
the program and reference bytes before checking exit status, stdout,
empty stderr and fewer than 300 context switches during the idle read.
These checks measure readiness behavior. They do not measure throughput.

The macOS replication binary was compiled once under the shared build lock
with `--python-libpython off`. It linked only `/usr/lib/libSystem.B.dylib`.
Both commands reused that binary, whose SHA-256 was
`c6549eec339f9d996ed43c70b61aeaf905156061c73ba0f6a1dd5f85f1ca45fa`.

```sh
bash scripts/pcc_native_verify.sh --auth trust
bash scripts/pcc_native_verify.sh --auth scram
```

Both authentication modes passed against PostgreSQL 15.20. The native
reader and CPython produced the same insert, update and delete events
after normalizing LSNs. Each reader's flush LSN matched the server's
confirmed flush LSN. These runs used plaintext connections. The
[verified TLS check](2026-12-19-async-ownership-tls.md) used its own
local compiler and gateway provider.
