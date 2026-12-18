"""Offline tests for the soak RSS bound (scripts/rss_bound.py)."""

import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / "scripts"))

import rss_bound  # noqa: E402


def _mib(*values):
    return [int(v * 1024) for v in values]


def test_flat_memory_after_warmup_is_bounded():
    ok, summary = rss_bound.check(_mib(0.7, 29.0, 29.0, 29.1, 29.1, 29.2, 29.2, 29.2))
    assert ok is True
    assert "late-peak=29.2MiB" in summary


def test_memory_that_keeps_growing_fails():
    # The pre-fix native soak: 87 MiB early, 311 MiB in the last quarter.
    ok, _summary = rss_bound.check(_mib(1.8, 87.4, 120, 160, 200, 240, 280, 311.0))
    assert ok is False


def test_too_few_samples_is_not_a_pass():
    ok, _summary = rss_bound.check(_mib(10, 10, 10))
    assert ok is None


def test_command_line_exit_codes(tmp_path):
    flat = tmp_path / "flat.tsv"
    flat.write_text("".join("%d\t%d\n" % (i * 5, 29000) for i in range(24)))
    grown = tmp_path / "grown.tsv"
    grown.write_text("".join("%d\t%d\n" % (i * 5, 80000 + i * 10000) for i in range(24)))
    script = str(ROOT / "scripts" / "rss_bound.py")
    bounded = subprocess.run([sys.executable, script, str(flat), "cpython"],
                             capture_output=True, text=True)
    assert bounded.returncode == 0, bounded.stdout
    assert "RSS bounded" in bounded.stdout
    leaked = subprocess.run([sys.executable, script, str(grown), "native"],
                            capture_output=True, text=True)
    assert leaked.returncode == 1, leaked.stdout
    assert "FAIL: native RSS grew past the bound" in leaked.stdout
