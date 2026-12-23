"""psycopg2 is optional: only LogicStreamReader may import it."""
import os
import subprocess
import sys

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))

# Run in a fresh interpreter with psycopg2 made unimportable, as if the
# package were installed without the psycopg2 extra.
PROBE = r"""
import sys
sys.modules["psycopg2"] = None
sys.modules["psycopg2.extras"] = None

import ppsqlreplication
from ppsqlreplication import AsyncLogicStreamReader
from ppsqlreplication import aio, packet, pgwire, row_event, util, wal2json

loaded = sorted(name for name, module in sys.modules.items()
                if name.startswith("psycopg2") and module is not None)
assert not loaded, loaded

try:
    ppsqlreplication.LogicStreamReader
except ImportError as err:
    assert err.name == "psycopg2", err.name
else:
    raise AssertionError("LogicStreamReader imported without psycopg2")
print("ok")
"""


def test_asyncio_reader_imports_without_psycopg2():
    result = subprocess.run(
        [sys.executable, "-c", PROBE],
        cwd=ROOT,
        stdout=subprocess.PIPE,
        stderr=subprocess.PIPE,
        universal_newlines=True,
    )
    assert result.returncode == 0, result.stderr
    assert result.stdout.strip() == "ok"
