# Windows x64 native readiness

On 2026-12-20 UTC, the [Windows stream job](https://github.com/allstoalls/pcc/actions/runs/50569846328)
checked out public PCC `2354b2072a5815d3bf4f62c57be6b3cebe8aec27` on
Windows Server 2022 AMD64 (10.0.20348). CPython 3.15.0 hosted pcc0 with the
self backend. Each of five separate pytest invocations passed. The program
builder checked native PE linkage, including ws2_32.dll and no libpython.

| Test in test_native_asyncio_nonblocking_streams.py | pytest time |
| --- | ---: |
| test_native_listener_arms_the_platform_waitset | 32.52 s |
| test_idle_read_waits_on_readiness_instead_of_spinning | 34.37 s |
| test_refused_connect_raises_oserror | 34.81 s |
| test_close_flushes_queued_bytes | 31.69 s |
| test_writer_backpressure_lets_a_slow_reader_in_the_same_loop_run | 45.75 s |

The idle program compared its output with CPython and waited at least
0.98 seconds. Its loop counted successful readiness waits and all attempts
through the live method, requiring a positive count and fewer than 300
attempts. The log does not report an exact count.

The [combined local compiler](2026-12-19-async-ownership-tls.md) passed
trust, SCRAM and verified TLS with the source-built provider. That run used
`21bd27370`. The [earlier Linux checks](2026-12-19-four-target-asyncio.md)
also predate the Windows job. Keep the same-revision replication and
non-Windows checks open until they run with the public revision.
