#!/usr/bin/env python3
"""Small helper for the structured goal task board.

The board lives at docs/goal/task-board.yaml. This script intentionally
depends only on the Python standard library: it parses the small YAML
subset the board uses, validates schema/dependency rules, and selects
the next dependency-ready task.

Commands:
    validate  Check the whole board; exit 2 on any error.
    next      Print the next dependency-ready task in the active milestone.
    resume    Runner-neutral continuation outcome:
              CONTINUE / BLOCKED / MILESTONE_COMPLETE / COMPLETE.
    render    Render the board as a markdown table.
"""

from __future__ import annotations

import argparse
import json
from pathlib import Path
import sys
from typing import Any


ROOT = Path(__file__).resolve().parents[1]
TASK_BOARD = ROOT / "docs" / "goal" / "task-board.yaml"
CANONICAL_GOAL_PROTOCOL = "docs/goal/goal-prompt.md"

VALID_PRIORITIES = {"P0": 0, "P1": 1, "P2": 2, "P3": 3}
VALID_DISPATCH = {"NORMAL", "IMMEDIATE"}
VALID_STATUSES = {
    "DISCOVERED",
    "TODO_READY",
    "TODO_NEEDS_DESIGN",
    "CLAIM_RISK",
    "IN_PROGRESS",
    "BLOCKED",
    "TESTING",
    "DONE_WEAK",
    "BACKEND_PARTIAL",
    "DONE_STRONG",
}

REQUIRED_V2_TASK_FIELDS = {
    "milestone",
    "depends_on",
    "rank",
    "exit_criteria",
}

MAX_OPEN_BOUNDARY_CHARS = 2000
MAX_TASK_EXPANSION_LIMIT = 6
REQUIRED_OPEN_PERFORMANCE_FIELDS = {
    "scope_limit",
    "baseline_metric",
    "success_threshold",
    "failure_disposition",
}
PERFORMANCE_EXECUTION_STATUSES = VALID_STATUSES - {
    "DISCOVERED",
    "TODO_NEEDS_DESIGN",
    "DONE_STRONG",
}

RESUME_COMMAND = "python3 scripts/goal_state.py resume"


def _parse_scalar(raw: str) -> Any:
    raw = raw.strip()
    if raw == "":
        return ""
    if raw in {"[]", "{}"}:
        return [] if raw == "[]" else {}
    try:
        return json.loads(raw)
    except json.JSONDecodeError:
        return raw


def load_task_board(path: Path = TASK_BOARD) -> dict[str, Any]:
    if not path.exists():
        raise FileNotFoundError(path)
    data: dict[str, Any] = {"tasks": []}
    current: dict[str, Any] | None = None
    current_list_key: str | None = None

    for line_no, raw_line in enumerate(path.read_text(encoding="utf-8").splitlines(), 1):
        line = raw_line.rstrip()
        stripped = line.strip()
        if not stripped or stripped.startswith("#"):
            continue
        indent = len(line) - len(line.lstrip(" "))

        if stripped.startswith("- id:"):
            current = {"id": _parse_scalar(stripped[len("- id:"):])}
            data["tasks"].append(current)
            current_list_key = None
            continue

        if current is not None and indent >= 4:
            if stripped.startswith("- "):
                if current_list_key is None:
                    raise ValueError(f"{path}:{line_no}: list item without list key")
                current[current_list_key].append(_parse_scalar(stripped[2:]))
                continue
            if ":" not in stripped:
                raise ValueError(f"{path}:{line_no}: expected key: value")
            key, value = stripped.split(":", 1)
            key = key.strip()
            value = value.strip()
            if value == "":
                current[key] = []
                current_list_key = key
            else:
                current[key] = _parse_scalar(value)
                current_list_key = None
            continue

        if ":" not in stripped:
            raise ValueError(f"{path}:{line_no}: expected top-level key: value")
        key, value = stripped.split(":", 1)
        key = key.strip()
        value = value.strip()
        if key == "tasks" and value == "":
            data["tasks"] = []
        else:
            data[key] = _parse_scalar(value)

    return data


def validate(board: dict[str, Any], root: Path = ROOT) -> list[str]:
    errors: list[str] = []
    seen: set[str] = set()
    tasks = board.get("tasks")
    if not isinstance(tasks, list) or not tasks:
        return ["task board has no tasks"]

    version = board.get("version", 1)
    milestone_order = board.get("milestone_order", [])
    active_milestone = board.get("active_milestone", "")
    milestone_indexes: dict[str, int] = {}
    if version >= 2:
        if board.get("source_protocol") != CANONICAL_GOAL_PROTOCOL:
            errors.append(
                "version 2 board source_protocol must be "
                + CANONICAL_GOAL_PROTOCOL
            )
        if (
            not isinstance(milestone_order, list)
            or not milestone_order
            or not all(isinstance(value, str) and value for value in milestone_order)
        ):
            errors.append("version 2 board requires a non-empty milestone_order list")
        elif len(set(milestone_order)) != len(milestone_order):
            errors.append("milestone_order contains duplicates")
        else:
            milestone_indexes = {
                milestone: index for index, milestone in enumerate(milestone_order)
            }
        if not isinstance(active_milestone, str) or not active_milestone:
            errors.append("version 2 board requires active_milestone")
        elif milestone_indexes and active_milestone not in milestone_indexes:
            errors.append(f"unknown active_milestone {active_milestone!r}")

    for index, task in enumerate(tasks, 1):
        task_id = task.get("id")
        if not isinstance(task_id, str) or not task_id:
            errors.append(f"task #{index}: missing id")
            continue
        if task_id in seen:
            errors.append(f"{task_id}: duplicate id")
        seen.add(task_id)

        priority = task.get("priority")
        if priority not in VALID_PRIORITIES:
            errors.append(f"{task_id}: invalid priority {priority!r}")

        dispatch = task.get("dispatch", "NORMAL")
        if dispatch not in VALID_DISPATCH:
            errors.append(f"{task_id}: invalid dispatch {dispatch!r}")

        status = task.get("status")
        if status not in VALID_STATUSES:
            errors.append(f"{task_id}: invalid status {status!r}")

        gates = task.get("required_gates")
        if not isinstance(gates, list):
            errors.append(f"{task_id}: required_gates must be a list")

        evidence = task.get("latest_evidence", "")
        if evidence:
            evidence_path = root / str(evidence)
            if not evidence_path.exists():
                errors.append(f"{task_id}: latest_evidence missing: {evidence}")

        open_boundary = task.get("open_boundary", "")
        if status == "DONE_STRONG" and open_boundary:
            errors.append(f"{task_id}: DONE_STRONG must have empty open_boundary")
        if (
            isinstance(open_boundary, str)
            and len(open_boundary) > MAX_OPEN_BOUNDARY_CHARS
        ):
            errors.append(
                f"{task_id}: open_boundary exceeds "
                f"{MAX_OPEN_BOUNDARY_CHARS} characters"
            )

        track = task.get("track", "")
        is_open_performance = (
            status != "DONE_STRONG"
            and isinstance(track, str)
            and track.startswith("performance/")
        )
        if is_open_performance:
            scope_limit = task.get("scope_limit")
            if not isinstance(scope_limit, str) or not scope_limit.strip():
                errors.append(
                    f"{task_id}: unfinished performance task missing scope_limit"
                )
        if is_open_performance and status in PERFORMANCE_EXECUTION_STATUSES:
            for field in sorted(REQUIRED_OPEN_PERFORMANCE_FIELDS - {"scope_limit"}):
                value = task.get(field)
                if not isinstance(value, str) or not value.strip():
                    errors.append(
                        f"{task_id}: execution-ready performance task missing {field}"
                    )
            baseline_evidence = task.get("baseline_evidence")
            if not isinstance(baseline_evidence, str) or not baseline_evidence.strip():
                errors.append(
                    f"{task_id}: execution-ready performance task missing "
                    "baseline_evidence"
                )
            elif not (root / baseline_evidence).exists():
                errors.append(
                    f"{task_id}: baseline_evidence missing: {baseline_evidence}"
                )

        if task.get("produces_tasks") is True:
            expansion_limit = task.get("task_expansion_limit")
            if (
                not isinstance(expansion_limit, int)
                or isinstance(expansion_limit, bool)
                or expansion_limit < 1
                or expansion_limit > MAX_TASK_EXPANSION_LIMIT
            ):
                errors.append(
                    f"{task_id}: produces_tasks requires a positive "
                    "task_expansion_limit no greater than "
                    f"{MAX_TASK_EXPANSION_LIMIT}"
                )

        if version >= 2:
            missing = sorted(REQUIRED_V2_TASK_FIELDS - task.keys())
            if missing:
                errors.append(f"{task_id}: missing version 2 fields: {', '.join(missing)}")

            milestone = task.get("milestone")
            if milestone_indexes and milestone not in milestone_indexes:
                errors.append(f"{task_id}: unknown milestone {milestone!r}")

            dependencies = task.get("depends_on")
            if not isinstance(dependencies, list) or not all(
                isinstance(dependency, str) and dependency for dependency in dependencies
            ):
                errors.append(f"{task_id}: depends_on must be a list of task ids")

            rank = task.get("rank")
            if not isinstance(rank, int) or isinstance(rank, bool) or rank < 0:
                errors.append(f"{task_id}: rank must be a non-negative integer")

            exit_criteria = task.get("exit_criteria")
            if not isinstance(exit_criteria, list) or not exit_criteria or not all(
                isinstance(criterion, str) and criterion for criterion in exit_criteria
            ):
                errors.append(f"{task_id}: exit_criteria must be a non-empty list")

    if version >= 2:
        task_by_id = {
            task.get("id"): task
            for task in tasks
            if isinstance(task.get("id"), str) and task.get("id")
        }
        for task_id, task in task_by_id.items():
            dependencies = task.get("depends_on")
            if not isinstance(dependencies, list):
                continue
            for dependency in dependencies:
                if dependency not in task_by_id:
                    errors.append(f"{task_id}: unknown dependency {dependency!r}")
                    continue
                if dependency == task_id:
                    errors.append(f"{task_id}: task cannot depend on itself")
                    continue
                task_milestone = task.get("milestone")
                dependency_milestone = task_by_id[dependency].get("milestone")
                if (
                    task_milestone in milestone_indexes
                    and dependency_milestone in milestone_indexes
                    and milestone_indexes[dependency_milestone]
                    > milestone_indexes[task_milestone]
                ):
                    errors.append(
                        f"{task_id}: dependency {dependency!r} belongs to later "
                        f"milestone {dependency_milestone}"
                    )

        visiting: set[str] = set()
        visited: set[str] = set()

        def visit(task_id: str, path: list[str]) -> None:
            if task_id in visited:
                return
            if task_id in visiting:
                cycle_start = path.index(task_id)
                cycle = path[cycle_start:] + [task_id]
                errors.append(f"dependency cycle: {' -> '.join(cycle)}")
                return
            visiting.add(task_id)
            path.append(task_id)
            dependencies = task_by_id[task_id].get("depends_on")
            if isinstance(dependencies, list):
                for dependency in dependencies:
                    if dependency in task_by_id:
                        visit(dependency, path)
            path.pop()
            visiting.remove(task_id)
            visited.add(task_id)

        for task_id in task_by_id:
            visit(task_id, [])

    return errors


def sorted_open_tasks(
    board: dict[str, Any], *, active_only: bool = True
) -> list[dict[str, Any]]:
    tasks = board["tasks"]
    task_by_id = {task["id"]: task for task in tasks}
    active_milestone = board.get("active_milestone")
    indexed = list(enumerate(tasks))
    indexed.sort(
        key=lambda item: (
            0 if item[1].get("dispatch", "NORMAL") == "IMMEDIATE" else 1,
            item[1].get("rank", item[0]),
            VALID_PRIORITIES.get(item[1].get("priority"), 99),
            item[1].get("id", ""),
        )
    )
    open_tasks: list[dict[str, Any]] = []
    for _, task in indexed:
        if task.get("status") in {"BLOCKED", "DONE_STRONG"}:
            continue
        if active_only and active_milestone and task.get("milestone") != active_milestone:
            continue
        dependencies = task.get("depends_on", [])
        if any(
            task_by_id[dependency].get("status") != "DONE_STRONG"
            for dependency in dependencies
        ):
            continue
        open_tasks.append(task)
    return open_tasks


def blocked_open_tasks(board: dict[str, Any]) -> list[tuple[dict[str, Any], list[str]]]:
    tasks = board["tasks"]
    task_by_id = {task["id"]: task for task in tasks}
    active_milestone = board.get("active_milestone")
    blocked: list[tuple[dict[str, Any], list[str]]] = []
    for task in tasks:
        if task.get("status") == "DONE_STRONG":
            continue
        if active_milestone and task.get("milestone") != active_milestone:
            continue
        unmet = [
            dependency
            for dependency in task.get("depends_on", [])
            if task_by_id[dependency].get("status") != "DONE_STRONG"
        ]
        if task.get("status") == "BLOCKED" or unmet:
            blocked.append((task, unmet))
    blocked.sort(key=lambda item: (item[0].get("rank", 0), item[0]["id"]))
    return blocked


def _active_immediate_tasks(board: dict[str, Any]) -> list[dict[str, Any]]:
    active_milestone = board.get("active_milestone")
    tasks = [
        task
        for task in board["tasks"]
        if task.get("status") != "DONE_STRONG"
        and task.get("dispatch", "NORMAL") == "IMMEDIATE"
        and (
            not active_milestone
            or task.get("milestone") == active_milestone
        )
    ]
    tasks.sort(
        key=lambda task: (
            task.get("rank", 0),
            VALID_PRIORITIES.get(task.get("priority"), 99),
            task.get("id", ""),
        )
    )
    return tasks


def _unfinished_dependency_closure(
    board: dict[str, Any], tasks: list[dict[str, Any]]
) -> set[str]:
    """Return unfinished prerequisites that can unblock supplied tasks."""

    task_by_id = {task["id"]: task for task in board["tasks"]}
    unfinished: set[str] = set()

    def visit(task: dict[str, Any]) -> None:
        for dependency_id in task.get("depends_on", []):
            dependency = task_by_id[dependency_id]
            if dependency.get("status") == "DONE_STRONG":
                continue
            if dependency_id in unfinished:
                continue
            unfinished.add(dependency_id)
            if dependency.get("status") != "BLOCKED":
                visit(dependency)

    for task in tasks:
        if task.get("status") != "BLOCKED":
            visit(task)
    return unfinished


def resume_state(
    board: dict[str, Any],
) -> tuple[str, dict[str, Any] | None]:
    """Return the runner-neutral continuation outcome and selected task.

    COMPLETE is deliberately board-wide rather than milestone-local. A
    finished active milestone with unfinished rows elsewhere requires an
    explicit board transition, so it cannot be mistaken for full completion.
    """

    open_tasks = sorted_open_tasks(board)
    immediate_tasks = _active_immediate_tasks(board)
    if immediate_tasks:
        ready_immediate = [
            task
            for task in open_tasks
            if task.get("dispatch", "NORMAL") == "IMMEDIATE"
        ]
        if ready_immediate:
            return "CONTINUE", ready_immediate[0]

        prerequisite_ids = _unfinished_dependency_closure(
            board, immediate_tasks
        )
        ready_prerequisites = [
            task for task in open_tasks if task["id"] in prerequisite_ids
        ]
        if ready_prerequisites:
            return "CONTINUE", ready_prerequisites[0]
        return "BLOCKED", None

    if open_tasks:
        return "CONTINUE", open_tasks[0]

    active_milestone = board.get("active_milestone")
    active_unfinished = [
        task
        for task in board["tasks"]
        if task.get("status") != "DONE_STRONG"
        and (
            not active_milestone
            or task.get("milestone") == active_milestone
        )
    ]
    if active_unfinished:
        return "BLOCKED", None

    if any(task.get("status") != "DONE_STRONG" for task in board["tasks"]):
        return "MILESTONE_COMPLETE", None

    return "COMPLETE", None


def _print_task(task: dict[str, Any]) -> None:
    print(f"id: {task['id']}")
    if task.get("milestone"):
        print(f"milestone: {task['milestone']}")
    if "rank" in task:
        print(f"rank: {task['rank']}")
    print(f"priority: {task['priority']}")
    print(f"status: {task['status']}")
    if task.get("dispatch"):
        print(f"dispatch: {task['dispatch']}")
    print(f"title: {task.get('title', '')}")
    if task.get("latest_evidence"):
        print(f"latest_evidence: {task['latest_evidence']}")
    if task.get("open_boundary"):
        print(f"open_boundary: {task['open_boundary']}")
    dependencies = task.get("depends_on") or []
    if dependencies:
        print("depends_on:")
        for dependency in dependencies:
            print(f"  - {dependency}")
    exit_criteria = task.get("exit_criteria") or []
    if exit_criteria:
        print("exit_criteria:")
        for criterion in exit_criteria:
            print(f"  - {criterion}")
    gates = task.get("required_gates") or []
    if gates:
        print("required_gates:")
        for gate in gates:
            print(f"  - {gate}")


def command_next(args: argparse.Namespace) -> int:
    board = load_task_board(Path(args.board))
    errors = validate(board)
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 2
    open_tasks = sorted_open_tasks(board)
    if not open_tasks:
        active_milestone = board.get("active_milestone")
        blocked_tasks = blocked_open_tasks(board)
        if blocked_tasks:
            print(f"No dependency-ready tasks in active milestone {active_milestone}.")
            for task, dependencies in blocked_tasks:
                print(f"blocked: {task['id']} <- {', '.join(dependencies)}")
            return 3
        if active_milestone:
            print(f"Active milestone {active_milestone} is DONE_STRONG.")
        else:
            print("All migrated task-board rows are DONE_STRONG.")
        return 0
    _print_task(open_tasks[0])
    return 0


def command_resume(args: argparse.Namespace) -> int:
    """Validate and emit the next runner-neutral task-board action."""

    board = load_task_board(Path(args.board))
    errors = validate(board)
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 2

    state, task = resume_state(board)
    print(f"state: {state}")
    if state == "CONTINUE":
        assert task is not None
        immediate_tasks = _active_immediate_tasks(board)
        if (
            immediate_tasks
            and task.get("dispatch", "NORMAL") != "IMMEDIATE"
        ):
            print(
                "selection_reason: dependency-ready prerequisite for "
                "an unfinished IMMEDIATE task"
            )
        _print_task(task)
        print(
            "after_completion: record evidence, update the task row, validate "
            f"the board, then rerun `{RESUME_COMMAND}`; continue while it "
            "reports CONTINUE."
        )
        return 0

    active_milestone = board.get("active_milestone")
    if active_milestone:
        print(f"milestone: {active_milestone}")

    if state == "BLOCKED":
        print("reason: no executable task remains in the active milestone.")
        for blocked_task, dependencies in blocked_open_tasks(board):
            reasons: list[str] = []
            if blocked_task.get("status") == "BLOCKED":
                reasons.append("status BLOCKED")
            if dependencies:
                reasons.append("unmet dependencies: " + ", ".join(dependencies))
            print(f"blocked: {blocked_task['id']} <- {'; '.join(reasons)}")
        return 3

    if state == "MILESTONE_COMPLETE":
        unfinished_count = sum(
            task.get("status") != "DONE_STRONG" for task in board["tasks"]
        )
        print(f"unfinished_rows_outside_active_milestone: {unfinished_count}")
        print(
            "next_action: reconcile active_milestone with the unfinished rows "
            "according to milestone_order, then rerun resume; this is not full "
            "task-board completion."
        )
        return 4

    print("reason: every task-board row is DONE_STRONG.")
    return 0


def command_validate(args: argparse.Namespace) -> int:
    board = load_task_board(Path(args.board))
    errors = validate(board)
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 2
    print(f"OK: {len(board['tasks'])} tasks validated")
    return 0


def render_markdown(board: dict[str, Any]) -> str:
    lines = [
        "# Generated Goal Task Board",
        "",
        "| ID | Milestone | Rank | Priority | Status | Evidence | Open Boundary |",
        "|---|---|---:|---:|---|---|---|",
    ]
    for task in board["tasks"]:
        evidence = task.get("latest_evidence") or ""
        boundary = task.get("open_boundary") or ""
        lines.append(
            "| {id} | {milestone} | {rank} | {priority} | {status} | {evidence} | {boundary} |".format(
                id=task.get("id", ""),
                milestone=task.get("milestone", ""),
                rank=task.get("rank", ""),
                priority=task.get("priority", ""),
                status=task.get("status", ""),
                evidence=evidence,
                boundary=boundary.replace("|", "\\|"),
            )
        )
    lines.append("")
    state, selected_task = resume_state(board)
    if state == "CONTINUE" and selected_task is not None:
        lines.append(
            f"Next: `{selected_task['id']}` ({selected_task['status']})"
        )
    else:
        lines.append(f"Next state: `{state}`.")
    lines.append("")
    return "\n".join(lines)


def command_render(args: argparse.Namespace) -> int:
    board = load_task_board(Path(args.board))
    errors = validate(board)
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        return 2
    sys.stdout.write(render_markdown(board))
    return 0


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    subparsers = parser.add_subparsers(dest="command", required=True)

    next_parser = subparsers.add_parser("next", help="show the next ready task")
    next_parser.add_argument("--board", default=str(TASK_BOARD))
    next_parser.set_defaults(func=command_next)

    resume_parser = subparsers.add_parser(
        "resume", help="emit the next runner-neutral continuation action"
    )
    resume_parser.add_argument("--board", default=str(TASK_BOARD))
    resume_parser.set_defaults(func=command_resume)

    validate_parser = subparsers.add_parser("validate", help="validate the board")
    validate_parser.add_argument("--board", default=str(TASK_BOARD))
    validate_parser.set_defaults(func=command_validate)

    render_parser = subparsers.add_parser("render", help="render markdown view")
    render_parser.add_argument("--board", default=str(TASK_BOARD))
    render_parser.set_defaults(func=command_render)

    args = parser.parse_args(argv)
    return args.func(args)


if __name__ == "__main__":
    raise SystemExit(main())
