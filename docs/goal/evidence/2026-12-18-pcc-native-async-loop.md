# 2026-12-18 Event-driven native asyncio in pcc

Row: `PCC-P1-NATIVE-ASYNC-LOOP`

## Problem

The native replication reader ran on pcc's asyncio, which was not
event-driven:

- The loop slept 1 ms and then polled every reader with `poll()`, so an idle
  reader woke the process about 1000 times a second.
- `open_connection` used a blocking `connect()`.
- `StreamWriter.write` sent everything before returning. On a full socket
  buffer it blocked the whole thread in `poll(-1)`, so a writer and a slow
  reader on the same loop deadlocked. `drain()` returned at once.
- The loop had no `add_writer`.

The owner is pcc (`pcc/stdlib/asyncio.py`, `pcc/runtime/py/py_asyncio_io_runtime.py`).
This repository's code was not changed to work around it.

## Fix in pcc

Commit `303d6bf21` on branch `pgwire/stdlib-gaps` in the worktree
`~/my/worktrees/pcc-pgwire-stdlib-gaps`, on top of `8e24f80b5` (origin/main).
It is local and not pushed.

- Runtime exports:
  - a nonblocking connect start and finish (`SO_ERROR`);
  - a send that accepts only what fits;
  - a writability probe;
  - the loop's kqueue/epoll waitset: arm, disarm, wait, and ready events.
- Loop:
  - Readers, writers, listening servers and the read sides of relays wait on
    the waitset until one is ready or the next timer is due.
  - `add_writer` and `remove_writer` exist.
  - Every fd close disarms the fd first, so a reused descriptor number never
    inherits a stale registration.
- Streams:
  - `open_connection` is a coroutine with a nonblocking connect.
  - Transports are nonblocking and queue unsent bytes.
  - `close()` flushes the queue before closing.
  - `drain()` applies CPython's high/low water marks (64 KiB / 16 KiB).
  - A reader on a closed transport reads end of stream.
  - `ssl=` fails explicitly instead of silently using plaintext.

## Verification in pcc

The new test `tests/python/test_native_asyncio_nonblocking_streams.py`
compares native output with CPython 3.15:

- A fast writer and a slow reader in one loop move 16 MiB with matching
  SHA-256, the writer queues bytes, and another task keeps running.
- `close()` flushes a 16 MiB queue before the peer sees EOF.
- A refused connect raises `OSError`.
- An idle 1 s wait, with the server still listening, costs 15 context
  switches natively and 46 on CPython. A loop that sleeps 1 ms per pass
  costs about 1000.

The regression set passed under the performance lock and the vnode guard:
`uv run pytest -n 2 -q` over `test_native_asyncio_nonblocking_streams.py`,
`test_native_asyncio_stdlib_no_libpython.py`, `test_native_asyncio_taskgroup.py`,
`test_freestanding_runtime_no_c_closure.py::test_asyncio_socket_runtime_is_owned_by_pcc_python`,
`test_native_time_sleep.py` and `test_async_await.py`. Result: 47 passed in
346 s on macOS arm64.

## Memory fixes found by the soak (fixed in pcc)

The event-driven loop raised native soak throughput, but RSS still grew about
360 bytes per streamed row. Two compiler bugs caused it; both are fixed in
pcc on the same branch, with details in
[the soak evidence](2026-12-18-native-soak.md).

| pcc commit | Bug | Effect on asyncio |
| --- | --- | --- |
| `e53b93449` | An owned temporary passed to a `c_ptr` extern argument, such as `f(self.attr)`, was never released. | `Task._step` calls `py_await_step(task._coro, ...)`, so every task leaked its coroutine and the coroutine's return value. |
| `725ac0496` | A for-loop in a generator or coroutine overwrote its hidden iterator on each new entry without releasing it, and never cleared it at loop exit. | Every coroutine that loops per message leaked an iterator per pass. |

On `725ac0496` the native soak streamed 13,927 rows/s with RSS flat at
23 MiB for 120 s, and the trust and SCRAM gates passed with output
identical to CPython.

## Published

The three commits were rebased onto pcc origin/main without conflicts or
patch changes and pushed on 2026-12-19: `88a879d96` (event loop, was
`303d6bf21`), `dfd093f23` (extern temporaries, was `e53b93449`) and
`9a22ec5c9` (generator loop iterators, was `725ac0496`). On `9a22ec5c9` the
native asyncio tests (`test_native_asyncio_nonblocking_streams.py`,
`test_native_asyncio_stdlib_no_libpython.py`, `test_native_asyncio_taskgroup.py`)
and the two new regression tests passed (32 passed); trust and SCRAM passed
with output identical to CPython; the soak streamed 14,374 rows/s with RSS
flat at 23 MiB.

Only the kqueue path ran here (macOS arm64). The epoll path for Linux x86_64
compiles but has not been exercised natively on Linux.

## pcc gaps found on the way (not fixed here)

Each has a native reproducer in the session scratchpad; none is worked around
in this repository.

| Gap | Owner | Effect |
| --- | --- | --- |
| A method that a pcc stdlib class calls on `self` is bound statically. A user subclass override or an instance attribute is not dispatched from inside the stdlib method (for example `_Loop.run_until_complete` calling `self._run_once()`). User modules dispatch correctly, including across modules. | pcc | Python semantics differ for subclasses of stdlib classes. |
| `class E(json.JSONEncoder)` fails to compile: `ClassLoweringError: native class base is unavailable: json.JSONEncoder`. | pcc | Custom JSON encoders cannot compile. |
| `time.process_time` is missing. | pcc | Programs that measure CPU time fail at run time. |
| A live waitset exists only on Darwin (kqueue) and Linux x86_64 (epoll). Linux arm64 and Windows keep the 1 ms scan. | pcc runtime | The loop still polls on those targets. |
| `pcc_platform_resolve_tcp` resolves only numeric addresses and the hosts file, and asyncio `getaddrinfo` raises `NotImplementedError`. | pcc-gateway (DNS) | A DNS host name cannot be used as the PostgreSQL host. |
