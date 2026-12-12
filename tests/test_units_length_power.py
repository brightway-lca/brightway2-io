import pytest

from bw2io.units import DEFAULT_UNITS_CONVERSION


def _rows(from_unit):
    return [(t, m) for f, t, m in DEFAULT_UNITS_CONVERSION if f == from_unit]


def test_nautical_mile_is_1852_meters():
    assert _rows("Nautic mil") == [("meter", pytest.approx(1852.0))]


def test_peak_power_not_converted_to_energy():
    # kWp is a rated power; turning 3 kWp into 10.8 MJ mixes power and energy.
    assert _rows("kWp") == []
