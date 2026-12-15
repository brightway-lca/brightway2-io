import pytest

from bw2io.units import (
    DEFAULT_UNITS_CONVERSION,
    get_default_units_migration_data,
)


def _multiplier(from_unit, to_unit):
    matches = [
        m for f, t, m in DEFAULT_UNITS_CONVERSION if f == from_unit and t == to_unit
    ]
    assert len(matches) == 1
    return matches[0]


@pytest.mark.parametrize(
    "from_unit, expected_hours",
    [
        ("s", 1 / 3600),
        ("min", 1 / 60),
        ("day", 24),
        ("year", 8765.81),
    ],
)
def test_time_conversions_multiply_amount_into_hours(from_unit, expected_hours):
    # Convention for the whole table: amount_in_to_unit = amount * multiplier,
    # e.g. 1 MWh * 1e3 = 1000 kWh. So 1 day must become 24 hours.
    assert _multiplier(from_unit, "hour") == pytest.approx(expected_hours)


def test_energy_rows_follow_same_convention():
    assert _multiplier("MWh", "kilowatt hour") == pytest.approx(1e3)
    assert _multiplier("watt hour", "kilowatt hour") == pytest.approx(1e-3)


def test_migration_data_carries_corrected_time_multiplier():
    data = get_default_units_migration_data()["data"]
    lookup = {key[0]: value for key, value in data}
    assert lookup["day"] == {"unit": "hour", "multiplier": 24.0}
    assert lookup["min"]["multiplier"] == pytest.approx(1 / 60)
