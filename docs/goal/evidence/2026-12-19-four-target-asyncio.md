# Readiness and replication on the local PCC branch

PCC-P1-NATIVE-ASYNC-LOOP now has four executable targets. Local PCC
17896009b32b5e9fba7bf74c2583615538a79eaf added Linux arm64 epoll
and Windows x64 WSAPoll alongside Darwin kqueue and Linux x64 epoll.
11f92ecd17f6739a1cdfd1af9ae1934c84592ae3 carries the same Python
frontend, stream tests, standard library and runtime with the C fixes for
the [provider build](2026-12-19-pcc-source-tls.md).

On 2026-12-19 UTC the unchanged program bodies from
`tests/python/test_native_asyncio_nonblocking_streams.py` were run with
CPython 3.15.0 and compiled with pcc0/self for each target. All 16 programs
returned zero and matched the reference output, including refused connects,
the final flush on close, the full backpressure payload and progress of
other tasks. The idle socket received `b'hello'` after a one-second delay.

| Executable | Execution host | Wait | Idle observation |
| --- | --- | --- | --- |
| Mach-O arm64 | macOS arm64 | kqueue | 1.455 s, 21 context switches |
| ELF arm64 | Linux arm64 in Docker | epoll | 1.014 s, 81 context switches |
| ELF x86_64 | Linux amd64 in Docker under emulation | epoll | 1.116 s, 109 context switches |
| PE x86_64 | Wine 8 on emulated Linux amd64 | WSAPoll | 12 Winsock calls, 1.274 s with a warm prefix |

The native binaries passed the no-libpython checks. The Windows process
included Wine startup and helper activity, so the idle observation counts
traced WSAPoll calls directly. A Windows kernel run remains unverified.

On 11f92ecd1, the following PCC command passed 29 tests on macOS arm64
in 423.61 s under the shared guard.

```sh
uv run --frozen pytest -x -vv --tb=short -n 2 \
  tests/python/test_native_asyncio_nonblocking_streams.py \
  tests/python/test_native_asyncio_stdlib_no_libpython.py \
  tests/python/test_native_asyncio_taskgroup.py
```

With PCC_CHECKOUT set to the same revision, both
`bash scripts/pcc_native_verify.sh` and
`bash scripts/pcc_native_verify.sh --auth scram` passed against Docker
PostgreSQL 15.20. CPython 3.14.7 and the native program received the same
three events in order, acknowledged the flush position and produced
matching output after LSN normalization.
