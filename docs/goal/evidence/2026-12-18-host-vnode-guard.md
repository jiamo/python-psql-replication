# 2026-12-18 Host vnode guard for native pcc verification

Row: `OPS-P0-HOST-VNODE-GUARD`

## Incident

- Host: Mac14,6, macOS 27.2.1 (26B131).
- Panic at 18:02:28 +0800:
  `initproc exited -- exit reason namespace 2 subcode 0xa`.
  Namespace 2 means a signal; 0xa is SIGBUS. launchd died, and the kernel panicked.
- Kernel log from 17:58:19.129 to 18:01:56.779 has 264 lines like this:
  `vnode: table is full` / `263168 desired, 263168 numvnodes, 0 free, 0 dead`
  / `apfs_load_inode_internal: ... failed to vnode_create`.
- The binding limit was `kern.maxvnodes` = 263168. `kern.maxfiles` (1048576)
  and `ulimit -n` were not the limit. The pcc compile reported the full vnode
  table as `ENFILE` (Too many open files in system).
- Holders: the Docker Desktop VM held about 208k open files. They came from
  another project's bind-mounted `node_modules` and `.jj` store. The VM had
  been running for 24 days.
- While the table was full, this repository's verification work kept going:
  - it retried the pcc runtime-archive build four times after ENFILE;
  - it ran an unscoped `lsof`;
  - at 18:02:27 it started a 36,297-file `git worktree add`.

  The panic followed one second later.

## Changes

- `scripts/pcc_native_verify.sh`:
  - Computes headroom as `maxvnodes - (num_vnodes - free_vnodes)`.
    `kern.free_vnodes` alone is wrong after `kern.maxvnodes` is raised.
  - Refuses to start, compile or start the database below
    `PPSQL_VNODE_MIN_FREE_PCT` (default 25%).
  - Samples every 2 s during the compile. Below `PPSQL_VNODE_STOP_FREE_PCT`
    (default half the minimum), it repeats SIGINT to the watchdog, which then
    terminates its own process tree. It never sends SIGTERM to the watchdog,
    because that would orphan the compile group.
  - Exits 3 without retry when the compile stderr shows ENFILE.
  - Adds `--compile-only`.
- `~/my/pcc/AGENTS.md` (Validation): a standing rule that host vnode
  exhaustion is a hard stop, with the same headroom check. This edit is
  uncommitted in the main checkout at `a92f46671`.
- The maintainer raised `kern.maxvnodes` to 1048576 after the reboot.

## Verification

- Refusal: `PPSQL_VNODE_MIN_FREE_PCT=101 bash scripts/pcc_native_verify.sh --compile-only`
  printed `STOP: ... before start` and exited 3, with no compile started.
- Interrupt: a fresh output directory with `PPSQL_VNODE_STOP_FREE_PCT=101`
  started a real compile. The guard interrupted it after 2 s and the script exited 3.
  - Watchdog record: `status INTERRUPTED`, target `rc 143`, `elapsed 0.8s`.
  - `pgrep` found no leftover processes, and the performance lock read `active: false`.
- Normal path: compile at 77% headroom, 144 s, peak tree RSS 2.82 GiB, no stop.
- Offline gate `tests/test_pcc_native_verify_guard.py` uses a fake pcc checkout:
  a temporary git repository with a stand-in watchdog. A fake `uv`, which
  leaves SIGINT to its child as uv does, sits on PATH. The gate covers three paths:
  - refusal: exit 3 with no watchdog started;
  - ENFILE: exit 3 with exactly one compile attempt;
  - interrupt: exit 3, the watchdog records `INTERRUPTED`, and its process is gone.

  It passed 3 runs out of 3 in about 3.4 s each. The full suite passed 120 tests.
