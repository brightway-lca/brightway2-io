import pytest
from bw2data.tests import bw2test

from bw2io.errors import MissingMigration
from bw2io.migrations import Migration
from bw2io.strategies import migrate_datasets, migrate_exchanges
from bw2io.units import get_default_units_migration_data


@bw2test
def test_migrate_exchanges_missing_migration():
    with pytest.raises(MissingMigration):
        migrate_exchanges([], "foo")


@bw2test
def test_migrate_datasets_missing_migration():
    with pytest.raises(MissingMigration):
        migrate_datasets([], "foo")


@bw2test
def test_migrate_exchanges_units_differing_only_by_case():
    Migration("default-units").write(
        get_default_units_migration_data(), "Convert to default units"
    )
    db = [
        {
            "exchanges": [
                {"amount": 1.0, "unit": "MBq"},
                {"amount": 1.0, "unit": "mBq"},
                {"amount": 1.0, "unit": "pj"},
            ]
        }
    ]
    mega, milli, upper = migrate_exchanges(db, "default-units")[0]["exchanges"]
    assert mega["unit"] == milli["unit"] == "kilo Becquerel"
    assert mega["amount"] == pytest.approx(1e3)
    assert milli["amount"] == pytest.approx(1e-6)
    # Units in another case than the table are still matched
    assert upper["unit"] == "megajoule"
    assert upper["amount"] == pytest.approx(1e9)
