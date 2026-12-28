# AGENTS.md

Rules for humans and AI agents working in this repository
(`python-psql-replication`: asyncio PostgreSQL logical-replication client for
wal2json, built on its own PostgreSQL protocol core; no third-party runtime
dependency).

## Startup route

1. Read this file for repository rules.
2. Read `docs/goal/goal-prompt.md` for the work protocol (statuses, gates,
   evidence rules).
3. Run:

   ```bash
   python3 scripts/goal_state.py resume
   ```

   The structured task board `docs/goal/task-board.yaml` is the source of
   actionable work; never pick tasks from memory or chat history alone.

## Continuation

`继续任务板`, "continue the task board", "continue active goal", and
equivalent requests mean: run the resume command above and follow its
selected task. While it reports `CONTINUE`, finish the selected row or its
next finite slice, record evidence, update and validate the board, then run
`resume` again. Stop only on `COMPLETE`, explicit human stop, or a real
blocker reported by `BLOCKED`.

## Task intake

Any new actionable request from a human is normalized into a row in
`docs/goal/task-board.yaml` first, then validated and resumed — including
requests given as ordinary prose ("add a P0 task: fix X"). Protocol details:
`docs/goal/goal-prompt.md`.

## Development

- Python >= 3.8. Local venv at `.venv/` (`pytest`).
- Run tests: `.venv/bin/python -m pytest -q tests/`
- Library tests are offline: they use fake cursors/connections, never a live
  PostgreSQL server.
- Packaging source of truth: `pyproject.toml`. Legacy setup files are
  archived under `legacy/`.

## Interrupting tasks

A short operational request while another task is unfinished is an
interrupting subtask: push it onto the task board as an immediate row,
complete and verify it, then rerun `resume` to return to the interrupted
queue. Replace or abandon the parent only when the user explicitly says so.
