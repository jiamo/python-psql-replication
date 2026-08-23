# 2026-08-23 — GOAL-P0-TASK-BOARD-CONTROL-PLANE

## What changed

- `scripts/goal_state.py`: stdlib-only port of pcc's task-board selector.
  Parses the board's YAML subset, validates schema v2 (unique ids, known
  dependencies, no cycles, no later-milestone dependencies, evidence-file
  existence, DONE_STRONG boundary hygiene), selects dependency-ready tasks
  by dispatch/rank/priority/id inside the active milestone, and emits
  runner-neutral `resume` outcomes (CONTINUE / BLOCKED /
  MILESTONE_COMPLETE / COMPLETE). Commands: `next`, `resume`, `validate`,
  `render`.
- `docs/goal/task-board.yaml`: seeded with 8 audited rows across milestones
  M0-M4 (control plane, three correctness fixes, unit suite, two streaming
  robustness rows, packaging cutover).
- `docs/goal/goal-prompt.md`: single protocol authority (work loop,
  statuses, mutation rules, evidence contract).
- `AGENTS.md`: startup route wired through validate + resume; continuation
  and interrupt semantics documented.

## Gates

| Gate | Result |
|---|---|
| `python3 scripts/goal_state.py validate` | OK: 8 tasks validated |
| `.venv/bin/python -m pytest -q tests/test_goal_state.py` | 20 passed |

Selector tests cover loader scalar/list parsing, all validation failure
classes, selection ordering incl. IMMEDIATE dispatch and prerequisite
closure, and all four resume outcomes plus CLI exit codes.
