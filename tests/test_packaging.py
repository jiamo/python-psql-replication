"""The package needs no third-party module: neither reader imports psycopg2."""
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Run in a fresh interpreter with psycopg2 made unimportable.
PROBE = r"""
import sys
sys.modules["psycopg2"] = None
sys.modules["psycopg2.extras"] = None

from ppsqlreplication import AsyncLogicStreamReader, LogicStreamReader
from ppsqlreplication import aio, logic_stream, packet, pgwire, row_event, util, wal2json

loaded = sorted(name for name, module in sys.modules.items()
                if name.startswith("psycopg2") and module is not None)
assert not loaded, loaded
print("ok")
"""


def test_both_readers_import_without_psycopg2():
    result = subprocess.run(
        [sys.executable, "-c", PROBE],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"
