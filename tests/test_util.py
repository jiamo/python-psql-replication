import pytest

from ppsqlreplication import util


@pytest.mark.parametrize("lsn_str,lsn_int", [
    ("2F/804EE880", 0x2F << 32 | 0x804EE880),
    ("0/0", 0),
    ("7FFFFFFF/FFFFFFFF", 0x7FFFFFFF << 32 | 0xFFFFFFFF),
    ("FF/1", 0xFF << 32 | 1),
])
def test_lsn_conversions_round_trip(lsn_str, lsn_int):
    assert util.str_lsn_to_int(lsn_str) == lsn_int
    assert util.int_lsn_to_str(lsn_int) == lsn_str


def test_wide_high_part_survives_round_trip():
    # regression: fixed-width parsing broke on high parts wider than 2 digits
    lsn = "7FFFFFFF/ABCDEF01"
    assert util.int_lsn_to_str(util.str_lsn_to_int(lsn)) == lsn
