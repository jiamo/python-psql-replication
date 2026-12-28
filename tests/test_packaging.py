"""The package needs no third-party module and has one reader."""
import importlib
import os
import subprocess
import sys

import pytest

import ppsqlreplication

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Run in a fresh interpreter with psycopg2 made unimportable.
PROBE = r"""
import sys
sys.modules["psycopg2"] = None
sys.modules["psycopg2.extras"] = None

from ppsqlreplication import AsyncLogicStreamReader
from ppsqlreplication import aio, packet, pgwire, row_event, util, wal2json

loaded = sorted(name for name, module in sys.modules.items()
                if name.startswith("psycopg2") and module is not None)
assert not loaded, loaded
print("ok")
"""


def test_reader_imports_without_psycopg2():
    result = subprocess.run(
        [sys.executable, "-c", PROBE],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"


def test_blocking_reader_is_gone():
    assert ppsqlreplication.__all__ == ["AsyncLogicStreamReader"]
    with pytest.raises(ImportError):
        from ppsqlreplication import LogicStreamReader  # noqa: F401
    with pytest.raises(ImportError):
        importlib.import_module("ppsqlreplication.logic_stream")
