"""Offline tests for the host vnode guard in scripts/pcc_native_verify.sh.

A fake pcc checkout (a temporary git repository with a stand-in watchdog
script) and a fake ``uv`` on PATH replace the real compiler, so these tests
never load the host and never touch PostgreSQL or Docker.
"""
import json
import os
import shutil
import subprocess
import sys
import textwrap
import time

import pytest

REPO = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
SCRIPT = os.path.join(REPO, "scripts", "pcc_native_verify.sh")

pytestmark = pytest.mark.skipif(
    shutil.which("bash") is None or shutil.which("git") is None,
    reason="needs bash and git",
)

FAKE_WATCHDOG = textwrap.dedent(
    r'''
    import json, os, signal, sys, time

    args = sys.argv[1:]
    def opt(name):
        return args[args.index(name) + 1]

    result, stderr = opt("--result"), opt("--stderr")
    mode = os.environ["FAKE_WATCHDOG_MODE"]
    with open(os.environ["FAKE_WATCHDOG_PIDFILE"], "w") as f:
        f.write(str(os.getpid()))

    def finish(status, rc):
        with open(result, "w") as f:
            json.dump({"status": status, "returncode": rc, "elapsed_s": 0.0,
                       "peak_tree_rss_bytes": 0}, f)
        sys.exit(rc)

    if mode == "enfile":
        with open(stderr, "w") as f:
            f.write("OSError: [Errno 23] Too many open files in system\n")
        finish("COMPLETE", 1)
    if mode == "hang":
        signal.signal(signal.SIGINT, lambda *_: finish("INTERRUPTED", 130))
        deadline = time.time() + 30
        while time.time() < deadline:
            time.sleep(0.05)
        finish("TIMEOUT", 124)
    raise SystemExit("unknown mode " + mode)
    '''
)


@pytest.fixture
def fake_env(tmp_path):
    checkout = tmp_path / "pcc"
    (checkout / "scripts").mkdir(parents=True)
    (checkout / "scripts" / "run_process_tree_sample.py").write_text(FAKE_WATCHDOG)
    git = ["git", "-C", str(checkout), "-c", "user.name=t", "-c", "user.email=t@example.invalid"]
    subprocess.run(git[:3] + ["init", "-q"], check=True)
    subprocess.run(git + ["add", "."], check=True)
    subprocess.run(git + ["commit", "-q", "-m", "fake"], check=True)

    bindir = tmp_path / "bin"
    bindir.mkdir()
    uv = bindir / "uv"
    # `uv run python X ...` -> `<this python> X ...`. Like uv, leave SIGINT to
    # the child: the ignored disposition survives exec until the fake watchdog
    # installs its own handler, so an early SIGINT cannot kill it half-started.
    uv.write_text('#!/bin/sh\ntrap "" INT\nshift\nif [ "$1" = python ]; then shift; fi\n'
                  'exec "%s" "$@"\n' % sys.executable)
    uv.chmod(0o755)

    env = dict(os.environ)
    env.update({
        "PATH": "%s%s%s" % (bindir, os.pathsep, env.get("PATH", "")),
        "PCC_CHECKOUT": str(checkout),
        "PPSQL_NATIVE_DIR": str(tmp_path / "out"),
        "FAKE_WATCHDOG_PIDFILE": str(tmp_path / "watchdog.pid"),
        "PPSQL_PCC_MIN_REV": "HEAD",
    })
    for key in ("PPSQL_VNODE_MIN_FREE_PCT", "PPSQL_VNODE_STOP_FREE_PCT"):
        env.pop(key, None)
    return tmp_path, env


def run_guarded(env, **extra):
    env = dict(env, **extra)
    return subprocess.run(["bash", SCRIPT, "--compile-only"], cwd=REPO, env=env,
                          capture_output=True, text=True, timeout=120)


def results(tmp_path):
    out = tmp_path / "out"
    return [json.loads(p.read_text()) for p in out.glob("*/compile.result.json")]


def test_refuses_pcc_checkout_without_required_revision(fake_env):
    tmp_path, env = fake_env
    proc = run_guarded(env, PPSQL_VNODE_MIN_FREE_PCT="0",
                       PPSQL_PCC_MIN_REV="0000000000000000000000000000000000000000",
                       FAKE_WATCHDOG_MODE="enfile")
    assert proc.returncode == 2, proc.stderr
    assert "does not contain pcc" in proc.stderr
    assert not (tmp_path / "watchdog.pid").exists()


def test_refuses_to_start_below_minimum_headroom(fake_env):
    tmp_path, env = fake_env
    proc = run_guarded(env, PPSQL_VNODE_MIN_FREE_PCT="101", FAKE_WATCHDOG_MODE="enfile")
    assert proc.returncode == 3, proc.stderr
    assert "before start; refusing heavy work" in proc.stderr
    assert not (tmp_path / "watchdog.pid").exists()


def test_stops_without_retry_after_enfile(fake_env):
    tmp_path, env = fake_env
    proc = run_guarded(env, PPSQL_VNODE_MIN_FREE_PCT="0", PPSQL_VNODE_STOP_FREE_PCT="0",
                       FAKE_WATCHDOG_MODE="enfile")
    assert proc.returncode == 3, proc.stderr
    assert "STOP: the compile hit ENFILE" in proc.stderr
    assert [r["status"] for r in results(tmp_path)] == ["COMPLETE"]


def test_interrupts_compile_when_headroom_falls(fake_env):
    tmp_path, env = fake_env
    started = time.monotonic()
    proc = run_guarded(env, PPSQL_VNODE_MIN_FREE_PCT="0", PPSQL_VNODE_STOP_FREE_PCT="101",
                       FAKE_WATCHDOG_MODE="hang")
    elapsed = time.monotonic() - started
    assert proc.returncode == 3, proc.stderr
    assert "interrupting the watchdog" in proc.stderr
    assert "still running" not in proc.stderr
    assert [r["status"] for r in results(tmp_path)] == ["INTERRUPTED"]
    assert elapsed < 20
    pid = int((tmp_path / "watchdog.pid").read_text())
    with pytest.raises(ProcessLookupError):
        os.kill(pid, 0)
