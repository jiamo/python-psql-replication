# Goal Protocol

Single authority for how work is recorded, selected, and proven in this
repository. The structured queue is `docs/goal/task-board.yaml`;
`scripts/goal_state.py` is its only interpreter.

## Work loop (runner-neutral)

1. `python3 scripts/goal_state.py resume`
2. If it reports `CONTINUE`, it also selects one task row. Complete that row
   or a finite slice of it.
3. Record one evidence file under `docs/goal/evidence/`, update the row
   (`latest_evidence`, `latest_update`, `status`, `open_boundary`), run
   `python3 scripts/goal_state.py validate`, then rerun `resume`.
4. Continue across task boundaries while `resume` reports `CONTINUE`. Stop
   only on `COMPLETE`, an explicit human stop, or a real blocker.

Outcomes:

- `CONTINUE` — executable task selected; keep working.
- `BLOCKED` — every remaining active-milestone row is blocked or
  dependency-blocked; the reasons are printed. Escalate to the human.
- `MILESTONE_COMPLETE` — active milestone finished but unfinished rows exist
  elsewhere; reconcile `active_milestone` per `milestone_order`, then rerun.
- `COMPLETE` — every row is `DONE_STRONG`.

## Task rows

Every row carries: unique id, priority (`P0`..`P3`), status, track, title,
`latest_evidence`, `latest_update`, `open_boundary`, `milestone`,
`depends_on` (task ids), `rank`, `exit_criteria`, `required_gates`, and
optionally `dispatch: IMMEDIATE`.

Statuses: `DISCOVERED`, `TODO_READY`, `TODO_NEEDS_DESIGN`, `CLAIM_RISK`,
`IN_PROGRESS`, `BLOCKED`, `TESTING`, `DONE_WEAK`, `BACKEND_PARTIAL`,
`DONE_STRONG`. Promote to `DONE_STRONG` only when the required gates prove
the full exit criteria and `open_boundary` is empty. `DONE_WEAK` is still
unfinished.

Selection order inside the active milestone: `dispatch: IMMEDIATE` first,
then `rank`, then priority, then id. Dependencies must be `DONE_STRONG`
before dependents become selectable; dependencies may not point at later
milestones or form cycles. Validation enforces all of this.

## Mutations

No CRUD command exists. Make narrow structured edits to
`docs/goal/task-board.yaml`, run `validate`, then run `resume`.

- **Add**: one agent-neutral row; use `IN_PROGRESS` if work starts now,
  otherwise the honest TODO/design status. Ordinary prose requests are
  normalized into rows immediately instead of living only in chat.
- **Immediate**: only an explicit human request authorizes
  `dispatch: IMMEDIATE`. It outranks rank and priority but never bypasses
  dependencies; `resume` selects dependency-ready prerequisites first.
- **Update**: patch exactly the requested row; preserve unrelated fields and
  linked evidence.
- **Remove**: requires an explicit exact task id. Check reverse dependencies
  first; write a removal receipt under `docs/goal/evidence/`; never delete
  linked evidence implicitly.

## Evidence

One small markdown file per completed slice under `docs/goal/evidence/`,
named `YYYY-MM-DD-<slug>.md`: what changed, which gates ran, observed
results. Claims in `latest_update` must match what the gates actually
exercised.

## Gates

`required_gates` are concrete commands. Run them before promoting a row;
paste observed results into the evidence file. Never widen a gate because a
broader check feels safer — add the narrower missing gate instead.
