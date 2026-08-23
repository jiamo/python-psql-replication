"""Focused tests for the goal task-board selector."""

import json
import subprocess
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / "scripts"))
import goal_state  # noqa: E402


def write_board(tmp_path, text):
    path = tmp_path / "task-board.yaml"
    path.write_text(text, encoding="utf-8")
    return goal_state.load_task_board(path)


def make_board(tasks, active_milestone="M1", milestone_order=("M0", "M1", "M2")):
    lines = [
        "version: 2",
        "source_protocol: docs/goal/goal-prompt.md",
        f"active_milestone: {active_milestone}",
        "milestone_order: [" + ", ".join(json.dumps(m) for m in milestone_order) + "]",
        "tasks:",
    ]
    for task in tasks:
        lines.append(f"  - id: {task['id']}")
        for key in ("priority", "status", "track", "title", "latest_evidence",
                    "latest_update", "open_boundary", "scope_limit", "milestone"):
            if key in task:
                value = task[key]
                lines.append(f"    {key}: \"{value}\"" if isinstance(value, str) else f"    {key}: {value}")
        deps = task.get("depends_on", [])
        lines.append("    depends_on:")
        for dep in deps:
            lines.append(f"      - {dep}")
        lines.append(f"    rank: {task.get('rank', 0)}")
        criteria = task.get("exit_criteria", ["done"])
        lines.append("    exit_criteria:")
        for criterion in criteria:
            lines.append(f"      - \"{criterion}\"")
        lines.append("    required_gates:")
        for gate in task.get("required_gates", ["true"]):
            lines.append(f"      - \"{gate}\"")
    return "\n".join(lines) + "\n"


def base_task(task_id, **overrides):
    task = {
        "id": task_id,
        "priority": "P1",
        "status": "TODO_READY",
        "track": "core",
        "title": task_id,
        "milestone": "M1",
        "depends_on": [],
        "rank": 10,
    }
    task.update(overrides)
    return task


# --- loader ---------------------------------------------------------------

def test_load_real_repo_board(tmp_path):
    repo_board = Path(goal_state.ROOT) / "docs" / "goal" / "task-board.yaml"
    board = goal_state.load_task_board(repo_board)
    assert board["version"] == 2
    ids = [task["id"] for task in board["tasks"]]
    assert len(ids) == len(set(ids))
    assert goal_state.validate(board) == []


def test_loader_parses_scalars_and_lists(tmp_path):
    board = write_board(
        tmp_path,
        make_board([
            base_task("A", rank=7, depends_on=["B"], exit_criteria=["x", "y"]),
            base_task("B", status="DONE_STRONG"),
        ]),
    )
    first = board["tasks"][0]
    assert first["rank"] == 7
    assert first["depends_on"] == ["B"]
    assert first["exit_criteria"] == ["x", "y"]
    assert board["active_milestone"] == "M1"


# --- validation ------------------------------------------------------------

def test_duplicate_id_rejected(tmp_path):
    board = write_board(
        tmp_path, make_board([base_task("A"), base_task("A")])
    )
    errors = goal_state.validate(board, root=tmp_path)
    assert any("duplicate id" in error for error in errors)


def test_unknown_dependency_rejected(tmp_path):
    board = write_board(
        tmp_path, make_board([base_task("A", depends_on=["GHOST"])])
    )
    errors = goal_state.validate(board, root=tmp_path)
    assert any("unknown dependency 'GHOST'" in error for error in errors)


def test_dependency_cycle_detected(tmp_path):
    board = write_board(
        tmp_path, make_board([
            base_task("A", depends_on=["B"]),
            base_task("B", depends_on=["A"]),
        ])
    )
    errors = goal_state.validate(board, root=tmp_path)
    assert any("dependency cycle" in error for error in errors)


def test_later_milestone_dependency_rejected(tmp_path):
    board = write_board(
        tmp_path,
        make_board([
            base_task("A", milestone="M1", depends_on=["FUT"]),
            base_task("FUT", milestone="M2"),
        ]),
    )
    errors = goal_state.validate(board, root=tmp_path)
    assert any("later milestone M2" in error for error in errors)


def test_missing_v2_fields_rejected(tmp_path):
    board = write_board(
        tmp_path,
        make_board([base_task("A")]).replace("    rank: 10\n", ""),
    )
    errors = goal_state.validate(board, root=tmp_path)
    assert any("missing version 2 fields" in error for error in errors)


def test_done_strong_requires_empty_open_boundary_and_evidence(tmp_path):
    task = base_task(
        "A",
        status="DONE_STRONG",
        latest_evidence="docs/goal/evidence/2026-08-23-a.md",
        open_boundary="still open",
    )
    board = write_board(tmp_path, make_board([task]))
    errors = goal_state.validate(board, root=tmp_path)
    assert any("empty open_boundary" in error for error in errors)
    assert any("latest_evidence missing" in error for error in errors)

    evidence = tmp_path / "docs" / "goal" / "evidence" / "2026-08-23-a.md"
    evidence.parent.mkdir(parents=True)
    evidence.write_text("evidence", encoding="utf-8")
    task["open_boundary"] = ""
    board = write_board(tmp_path, make_board([task]))
    assert goal_state.validate(board, root=tmp_path) == []


def test_invalid_status_priority_rejected(tmp_path):
    board = write_board(
        tmp_path, make_board([
            base_task("A", status="WIP", priority="P9"),
        ])
    )
    errors = goal_state.validate(board, root=tmp_path)
    assert any("invalid status 'WIP'" in error for error in errors)
    assert any("invalid priority 'P9'" in error for error in errors)


# --- selection -------------------------------------------------------------

def test_selection_rank_then_priority_then_id(tmp_path):
    board = write_board(
        tmp_path, make_board([
            base_task("B", rank=10),
            base_task("C", rank=5),
            base_task("A2", rank=5, priority="P2"),
            base_task("A1", rank=5),
        ])
    )
    order = [task["id"] for task in goal_state.sorted_open_tasks(board)]
    assert order == ["A1", "C", "A2", "B"]


def test_selection_filters_other_milestones_and_unmet_deps(tmp_path):
    board = write_board(
        tmp_path, make_board([
            base_task("OTHER", milestone="M2"),
            base_task("PREREQ", status="IN_PROGRESS"),
            base_task("DEP", depends_on=["PREREQ"]),
        ])
    )
    ready = [task["id"] for task in goal_state.sorted_open_tasks(board)]
    assert ready == ["PREREQ"]


def test_immediate_dispatch_outranks_rank(tmp_path):
    board = write_board(
        tmp_path, make_board([
            base_task("LOWRANK", rank=1),
            base_task("NOW", rank=99, priority="P2"),
        ])
    )
    board["tasks"][1]["dispatch"] = "IMMEDIATE"
    selected = goal_state.sorted_open_tasks(board)[0]
    assert selected["id"] == "NOW"


# --- resume outcomes -------------------------------------------------------

def test_resume_continue_selects_ready_task(tmp_path):
    board = write_board(tmp_path, make_board([base_task("A")]))
    state, task = goal_state.resume_state(board)
    assert state == "CONTINUE"
    assert task["id"] == "A"


def test_resume_blocked_when_only_blocked_rows(tmp_path):
    board = write_board(
        tmp_path, make_board([base_task("A", status="BLOCKED")])
    )
    state, task = goal_state.resume_state(board)
    assert state == "BLOCKED"
    assert task is None


def test_resume_blocked_on_unmet_dependency(tmp_path):
    board = write_board(
        tmp_path, make_board([
            base_task("PREREQ", status="IN_PROGRESS"),
            base_task("DEP", depends_on=["PREREQ"]),
        ])
    )
    state, _ = goal_state.resume_state(board)
    assert state == "CONTINUE"  # prerequisite itself is selectable

    board["tasks"][0]["status"] = "BLOCKED"
    state, _ = goal_state.resume_state(board)
    assert state == "BLOCKED"


def test_resume_milestone_complete_with_untouched_later_milestone(tmp_path):
    board = write_board(
        tmp_path,
        make_board(
            [base_task("LATER", milestone="M2")],
            active_milestone="M1",
        ),
    )
    state, _ = goal_state.resume_state(board)
    assert state == "MILESTONE_COMPLETE"


def test_resume_complete_only_when_whole_board_done(tmp_path):
    done = base_task(
        "A", status="DONE_STRONG",
        latest_evidence="", open_boundary="",
    )
    board = write_board(
        tmp_path,
        make_board(
            [done, base_task("LATER", milestone="M2")],
            active_milestone="M1",
        ),
    )
    assert goal_state.resume_state(board)[0] == "MILESTONE_COMPLETE"

    board["tasks"][1]["status"] = "DONE_STRONG"
    assert goal_state.resume_state(board)[0] == "COMPLETE"


def test_immediate_prerequisite_closure_drives_selection(tmp_path):
    board = write_board(
        tmp_path, make_board([
            base_task("PREREQ", rank=50),
            base_task("URGENT", rank=90, depends_on=["PREREQ"]),
        ])
    )
    board["tasks"][1]["dispatch"] = "IMMEDIATE"
    state, task = goal_state.resume_state(board)
    assert state == "CONTINUE"
    assert task["id"] == "PREREQ"


# --- CLI -------------------------------------------------------------------

def test_cli_validate_and_render_roundtrip(tmp_path):
    board_text = make_board([base_task("A")])
    path = tmp_path / "board.yaml"
    path.write_text(board_text, encoding="utf-8")

    result = subprocess.run(
        [sys.executable, str(Path(goal_state.__file__)), "validate", "--board", str(path)],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "1 tasks validated" in result.stdout

    result = subprocess.run(
        [sys.executable, str(Path(goal_state.__file__)), "render", "--board", str(path)],
        capture_output=True, text=True,
    )
    assert result.returncode == 0, result.stderr
    assert "| ID | Milestone | Rank | Priority | Status | Evidence | Open Boundary |" in result.stdout
    assert "Next: `A` (TODO_READY)" in result.stdout


def test_cli_validate_failure_exit_code(tmp_path):
    board_text = make_board([base_task("A"), base_task("A")])
    path = tmp_path / "board.yaml"
    path.write_text(board_text, encoding="utf-8")
    result = subprocess.run(
        [sys.executable, str(Path(goal_state.__file__)), "validate", "--board", str(path)],
        capture_output=True, text=True,
    )
    assert result.returncode == 2
