# 2026-12-18 Native streaming soak

Row: `VERIFY-P2-NATIVE-SOAK`

## Gate

`bash scripts/pcc_native_verify.sh --soak 120` runs `scripts/soak_async.py`
for 120 s on CPython and then natively against the same Docker PostgreSQL 15 +
wal2json. The program writes batches, reads every row back once and in order
through the replication stream, and checks that `confirmed_flush_lsn` advances.

The wrapper samples the process RSS every 5 s. `scripts/rss_bound.py` fails a
run whose last-quarter peak exceeds `1.25 * first-quarter peak + 8 MiB`
(`PPSQL_SOAK_RSS_GROWTH`, `PPSQL_SOAK_RSS_SLACK_MIB`). Before this bound the
gate only printed the samples and reported PASS for a growing process.

## Baseline: pcc `8e24f80b5` (before the asyncio event-loop fix)

Input key `dd9cbf93598b5c62`. The soak binary was compiled in 27 s, peak tree
RSS 1.22 GiB, and its only dynamic dependency is `/usr/lib/libSystem.B.dylib`.

| Run | Rows | Rows/s | Confirmed advances | RSS early / late peak | Bound |
| --- | --- | --- | --- | --- | --- |
| CPython 3.15 | 1,781,700 | 14,846 | 3/3 | 29.0 / 29.2 MiB | bounded |
| Native | 909,100 | 7,576 | 3/3 | 87.4 / 311.0 MiB | FAIL (bound 117.3 MiB) |

Both runs delivered every row exactly once and in order, and feedback kept
flowing. Native RSS grew linearly for the whole run, about 12.5 MiB every 5 s
(2.6 MiB/s):

```
t(s):MiB 151:2 156:37 161:50 166:61 171:77 176:87 181:99 186:111 191:124
196:136 201:147 206:160 211:172 216:185 221:197 226:209 231:224 237:237
242:249 247:262 252:275 257:286 262:298 267:311
```

That is about 360 bytes per streamed row, or about 18 KB per 50-row
transaction. CPython stays flat on the same program, so the growth is in the
native runtime (owner pcc), not in this repository's code.

## After the event-loop fix: pcc `303d6bf21`

Input key `a771559113581c3a`. The soak binary was compiled in 34 s, peak tree
RSS 1.19 GiB, and its only dynamic dependency is libSystem.

| Run | Rows | Rows/s | Confirmed advances | RSS early / late peak | Bound |
| --- | --- | --- | --- | --- | --- |
| CPython 3.15 | 2,438,100 | 20,317 | 3/3 | 28.1 / 29.0 MiB | bounded |
| Native | 1,356,900 | 11,307 | 3/3 | 98.0 / 450.0 MiB | FAIL (bound 130.5 MiB) |

Native throughput rose by half against the baseline. Growth stayed at about
360 bytes per row (3.9 MiB/s at 11,307 rows/s), so the leak scales with the
rows processed and is independent of the event loop:

```
t(s):MiB 163:0 168:39 173:54 178:69 183:84 188:98 193:112 198:127 203:140
208:154 213:166 218:182 223:206 228:231 234:255 239:277 244:297 249:316
254:339 259:358 264:380 269:401 274:424 279:450
```

## Root cause: extern arguments leaked one reference (pcc frontend)

A native probe ran each operation of the read path in a loop while its RSS
was sampled (CPython is flat in every phase):

| Phase | Native growth per operation |
| --- | --- |
| `json.loads` of a 50-row wal2json frame, protocol decode, row events | 0 to 45 B |
| `await asyncio.ensure_future(coro)` returning 10 KB | 17,200 B |
| `await asyncio.wait_for(coro, t)` returning 10 KB | 16,900 B |
| `await coro` returning 10 KB, `await future` holding 10 KB | 46 B |
| Task completed, then a 10 KB attribute attached to it | 179 B |

So a Task was freed, but its coroutine, which keeps its return value, was not.
`gc.collect()` did not free it, and the leak did not depend on `except`/
`finally` shape or on `coroutine.send()`. Calling the runtime externs from
user code isolated it:

| Call | Growth per call |
| --- | --- |
| `py_await_step(iterator, none, none)` with locals only | 0 B |
| `py_await_iterator(big_now())`: a call result passed to `c_ptr` | 16,760 B |
| `py_await_step(holder.it, ...)`: an attribute value passed to `c_ptr` | 16,890 B |

The pcc frontend (`pcc/frontends/python/codegen/extern_lowering.py`) rooted
and released owned temporaries only for `c_obj`/`c_str` arguments and for
objects passed as integer addresses. An owned temporary passed to a `c_ptr`
parameter was never released. `Task._step` calls
`py_await_step(task._coro, None, error)`, so every task leaked its coroutine
and the coroutine's result. The reader calls `wait_for(read_message())` for
every message, so each wal2json frame stayed in memory.

The fix roots every managed object passed to a `c_ptr` lane and releases an
owned temporary after the call; callees that keep an argument retain it
themselves (`pcc_gc_store_ptr`). After the fix the extern probes are flat and
`await ensure_future(...)` returning 10 KB costs 46 B per call.

## After the extern fix: pcc `e53b93449`

Input key `0063134fbcf560ad`. The soak binary was compiled in 28 s, peak tree
RSS 1.26 GiB, and its only dynamic dependency is libSystem. The trust and
SCRAM gates passed on the same revision with native output identical to
CPython.

| Run | Rows | Rows/s | Confirmed advances | RSS early / late peak | Bound |
| --- | --- | --- | --- | --- | --- |
| CPython 3.15 | 2,473,250 | 20,610 | 3/3 | 28.5 / 29.1 MiB | bounded |
| Native | 959,650 | 7,997 | 3/3 | 23.4 / 23.0 MiB | bounded (37.3 MiB) |

Native RSS is flat at 23 MiB for the whole run, below CPython:

```
t(s):MiB 156:0 161:23 166:23 171:23 176:23 181:23 186:23 191:23 196:23
201:23 206:23 211:23 216:23 221:23 226:23 231:23 236:23 241:23 246:23
251:23 257:23 262:23 267:23 272:23
```

The native throughput is not comparable with the previous run. Native rows
per 30 s window were 269,900, 261,800, 68,650 and 359,300, so the run stalled
in its third window. Another session held the shared pcc performance lock on
this host shortly afterwards. A throughput comparison needs a quiet host.

## Final run: pcc `725ac0496` (extern and generator loop fixes)

Input key `c563238904799b48` (the trust and SCRAM gates used
`db3db0bad45ee345`, both passed with native output identical to CPython).
The soak binary was compiled in 26 s, peak tree RSS 1.21 GiB, and its only
dynamic dependency is libSystem. The host was quiet during this run.

| Run | Rows | Rows/s | Confirmed advances | RSS early / late peak | Bound |
| --- | --- | --- | --- | --- | --- |
| CPython 3.15 | 3,149,250 | 26,243 | 3/3 | 28.8 / 28.9 MiB | bounded |
| Native | 1,671,300 | 13,927 | 3/3 | 23.3 / 23.3 MiB | bounded (37.2 MiB) |

Native rows per 30 s window were 468,950, 369,950, 399,150 and 433,250, and
RSS stayed at 23 MiB:

```
t(s):MiB 154:0 159:23 164:23 169:23 174:23 179:23 184:23 189:23 194:23
199:23 204:23 209:23 214:23 219:23 224:23 229:23 234:23 239:23 244:23
249:23 254:23 259:23 264:23 269:23
```

Against the baseline on `8e24f80b5`, native throughput rose from 7,576 to
13,927 rows/s and memory went from 311 MiB and growing to a flat 23 MiB.
Native still runs at about half of CPython's rate.

## Published: pcc `9a22ec5c9` on origin/main

The three local commits were rebased onto pcc origin/main without conflicts
or patch changes (`303d6bf21` -> `88a879d96`, `e53b93449` -> `dfd093f23`,
`725ac0496` -> `9a22ec5c9`) and pushed on 2026-12-19. On the published
revision the pcc asyncio, extern and generator loop native tests passed
(32 passed), trust and SCRAM passed with output identical to CPython (input
key `55519a2f749cf84c`, libSystem only), and the soak passed:

| Run | Rows | Rows/s | Confirmed advances | RSS early / late peak | Bound |
| --- | --- | --- | --- | --- | --- |
| CPython 3.15 | 2,977,050 | 24,808 | 4/4 | 28.8 / 29.1 MiB | bounded |
| Native | 1,725,050 | 14,374 | 4/4 | 23.4 / 23.6 MiB | bounded (37.2 MiB) |

```
t(s):MiB 154:0 159:23 164:23 169:23 174:23 179:23 184:23 189:23 194:24
199:23 204:23 209:23 214:23 219:23 224:23 229:23 234:23 239:23 244:23
249:23 254:24 259:24 264:23 269:23
```

Soak input key `93636b347ab32d76`. Native throughput is 58% of CPython's.

## Remaining growth: generator loop iterators (pcc frontend)

The probe still showed about 45 B per operation natively in the
`create_future`, `call_soon`, `sleep(0)` and `await future` phases, with
CPython flat. These phases had no common asyncio operation, but each ran
inside a `for _ in range(20)` loop in a coroutine that entered the loop
statement again on every pass. Even an empty body grew:

| Native probe | Growth |
| --- | --- |
| `for index in range(20)` re-entered in a coroutine | 890 B per entry |
| `for item in list` re-entered in a coroutine | 120 B per entry |
| the same loop entered once for 2.7 million iterations | 0 |
| the same loop in a new coroutine each time | 0 |
| the same loop in a plain function | 0 |

A for-loop in a generator keeps its iterator in a hidden local saved with the
frame. pcc stored the new iterator there with a plain write and never cleared
it, so each new entry overwrote, and leaked, the previous iterator. CPython
drops the iterator when the loop exits. The soak program has such loops
(`write_batch` and `read_until`), but the growth per entry is small against
the reading path, which is why the soak stayed within its bound.

The fix in `pcc/frontends/python/codegen/for_loop_lowering.py` (pcc
`725ac0496`) moves the iterator into the slot with `pcc_gc_store_root_take`,
which releases any previous owner, and clears the slot when the loop exits.
It covers object iterators, classes with `__next__` and `async for`. Its
regression test checks the IR (it fails on the old lowering) and checks
natively against CPython that iterators and their sources are freed after
`break`, exhaustion, a `__next__` class, `async for` and a loop entered again.
The 59 generator and coroutine test files, the iterator and comprehension
ownership tests and the asyncio native tests ran on that revision: 428
passed. The 4 failures are IR assertions in
`test_async_suspension_roots.py` that fail identically with the asyncio,
extern and loop changes reverted, so they predate this work.

The same native probe on `725ac0496`, 4 s per phase:

| Native probe | Before | After |
| --- | --- | --- |
| `for index in range(20)` re-entered in a coroutine | 44 B/op | 0 |
| `for item in list` re-entered in a coroutine | 6 B/op | 0 |
| the range loop with `await asyncio.sleep(0)` after each pass | 53 B/op | 0 |
| `create_future()` inside such a loop | 53 B/op | 0 |

Loops that no longer allocate per entry also ran faster: the list loop did
57 million iterations in 4 s instead of 27 million.

`json.loads` grew by 20 to 40 B per document in runs of 6 to 40 s. Over 60 s
on `725ac0496` the real 50-row wal2json frame (146,520 documents) and a list
of 50 nested lists (573,500 documents) both stayed at the same RSS from
start to end, so that growth was the allocator settling, not a leak.
