from ..errors import MissingMigration
from ..migrations import Migration, migrations
from ..utils import activity_hash, rescale_exchange


def _get_mappings(migration_data):
    """Lookup dictionaries from the migration fields to the new data.

    Matching is case-insensitive, but some keys only differ by case, e.g. the
    units ``MBq`` and ``mBq``. The second dictionary keeps the original case so
    that such keys are not mixed up.
    """
    fields = migration_data["fields"]
    mapping, exact_mapping = {}, {}
    for key, new_data in migration_data["data"]:
        obj = dict(zip(fields, key))
        mapping[activity_hash(obj, fields=fields)] = new_data
        exact_mapping[
            activity_hash(obj, fields=fields, case_insensitive=False)
        ] = new_data
    return mapping, exact_mapping


def _lookup(obj, fields, mapping, exact_mapping):
    """Prefer a match with the same case, otherwise match case-insensitively."""
    try:
        return exact_mapping[activity_hash(obj, fields=fields, case_insensitive=False)]
    except KeyError:
        return mapping[activity_hash(obj, fields=fields)]


def migrate_datasets(db, migration):
    if migration not in migrations:
        raise MissingMigration(
            "Migration `{}` is missing; did you run `bw2setup()` in this project? You can also (re-)install core migrations  with `create_core_migrations()`".format(
                migration
            )
        )
    migration_data = Migration(migration).load()

    mapping, exact_mapping = _get_mappings(migration_data)

    for ds in db:
        try:
            new_data = _lookup(ds, migration_data["fields"], mapping, exact_mapping)
        except KeyError:
            # This dataset is not in the list to be migrated
            continue
        for field, value in new_data.items():
            if field == "multiplier":
                # This change should only be done by `migrate_exchanges`
                continue
            else:
                ds[field] = value
    return db


def migrate_exchanges(db, migration):
    if migration not in migrations:
        raise MissingMigration(
            "Migration `{}` is missing; did you run `bw2setup()` in this project? You can also (re-)install core migrations  with `create_core_migrations()`".format(
                migration
            )
        )
    migration_data = Migration(migration).load()

    # Create dict of lookup fields to new data. There shouldn't be
    # duplicates for the lookup fields, as they will be overwritten
    # during mapping creation.
    mapping, exact_mapping = _get_mappings(migration_data)

    for ds in db:
        for exc in ds.get("exchanges", []):
            try:
                new_data = _lookup(
                    exc, migration_data["fields"], mapping, exact_mapping
                )
            except KeyError:
                # This exchange is not in the list to be migrated
                continue
            for field, value in new_data.items():
                if field == "multiplier":
                    rescale_exchange(exc, value)
                else:
                    exc[field] = value
    return db
