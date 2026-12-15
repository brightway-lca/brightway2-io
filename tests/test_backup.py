import json
import shutil
import tarfile

import pytest
from bw2data import Database, Method, databases, projects
from bw2data.tests import bw2test

from bw2io.backup import (
    _extract_single_directory_tarball,
    _project_metadata_json,
    _remove_project_metadata,
    _restore_project_metadata,
    backup_project_directory,
    restore_project_directory,
)


@pytest.fixture
@bw2test
def unsourced() -> None:
    projects.set_current("test-unsourced")
    projects.dataset.data["arbitrary"] = True
    Database("foo").write({})
    Method(("bar",)).register()
    Method(("bar",)).write([])


@pytest.fixture
@bw2test
def sourced() -> None:
    projects.set_current("test-sourced")
    projects.dataset.set_sourced()
    projects.dataset.data["arbitrary"] = True
    Database("foo").write({})
    Method(("bar",)).register()
    Method(("bar",)).write([])


def _write_project_metadata():
    (projects.dir / "project-metadata.json").write_text(
        _project_metadata_json(), encoding="utf-8"
    )


def test_project_metadata_json_sourced(sourced):
    assert projects.current == "test-sourced"
    metadata = json.loads(_project_metadata_json())
    assert "name" not in metadata
    assert metadata["revision"]
    assert metadata["is_sourced"]
    assert "full_hash" not in metadata
    assert metadata["data"]["arbitrary"]
    assert metadata["data"]["25"]


def test_project_metadata_json_unsourced(unsourced):
    assert projects.current == "test-unsourced"
    metadata = json.loads(_project_metadata_json())
    assert "name" not in metadata
    assert "revision" not in metadata
    assert "is_sourced" not in metadata
    assert "full_hash" not in metadata
    assert metadata["data"]["arbitrary"]
    assert metadata["data"]["25"]


def test_remove_project_metadata(unsourced):
    assert projects.current == "test-unsourced"
    _write_project_metadata()
    assert (projects.dir / "project-metadata.json").is_file()
    _remove_project_metadata()
    assert not (projects.dir / "project-metadata.json").is_file()


def test_restore_project_metadata(sourced):
    assert projects.current == "test-sourced"
    _write_project_metadata()

    fp = projects.dir / "project-metadata.json"
    assert fp.is_file()

    projects.set_current("other")
    assert not projects.dataset.is_sourced
    assert not projects.dataset.revision
    assert not projects.dataset.data.get("arbitrary")

    shutil.copy(fp, projects.dir / "project-metadata.json")
    _restore_project_metadata()

    assert projects.dataset.is_sourced
    assert projects.dataset.revision
    assert projects.dataset.data["arbitrary"]


def test_backup_project(sourced, tmp_path):
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    dirpath = _extract_single_directory_tarball(filepath, tmp_path)
    assert (dirpath / "project-metadata.json").is_file()
    assert (dirpath / "lci").is_dir()
    assert (dirpath / "revisions").is_dir()


def test_restore_project(sourced, tmp_path):
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    revision = projects.dataset.revision

    projects.set_current("default")

    restore_project_directory(filepath, project_name="something-else", switch=True)
    assert projects.current == "something-else"
    assert projects.dataset.is_sourced
    assert projects.dataset.revision == revision


@bw2test
def test_backup_project_full_hash_directory(tmp_path):
    # Projects created before bw2data 4.x short hashes keep a full-hash directory name.
    projects.create_project("test-full-hash", full_hash=True)
    projects.set_current("test-full-hash")
    Database("foo").write({})

    filepath = backup_project_directory(
        "test-full-hash", timestamp=False, dir_backup=tmp_path
    )
    dirpath = _extract_single_directory_tarball(filepath, tmp_path)
    assert (dirpath / "lci").is_dir()
    metadata = json.load(open(dirpath / "project-metadata.json"))
    assert "full_hash" not in metadata


def test_backup_project_not_current(sourced, tmp_path):
    projects.set_current("default")

    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    dirpath = _extract_single_directory_tarball(filepath, tmp_path)
    metadata = json.load(open(dirpath / "project-metadata.json"))
    assert metadata["is_sourced"]
    assert metadata["data"]["arbitrary"]


@bw2test
def test_restore_project_full_hash_directory(tmp_path):
    projects.create_project("test-full-hash", full_hash=True)
    projects.set_current("test-full-hash")
    Database("foo").write({})
    filepath = backup_project_directory(
        "test-full-hash", timestamp=False, dir_backup=tmp_path
    )

    restore_project_directory(filepath, project_name="restored", switch=True)
    assert projects.current == "restored"
    assert "foo" in databases
    assert not (projects.dir / "project-metadata.json").exists()


def test_restore_project_switch_loads_restored_databases(unsourced, tmp_path):
    filepath = backup_project_directory(
        "test-unsourced", timestamp=False, dir_backup=tmp_path
    )
    projects.set_current("default")

    restore_project_directory(filepath, project_name="restored", switch=True)
    assert "foo" in databases


def _project_files(path):
    return sorted(str(p.relative_to(path)) for p in path.rglob("*"))


def test_backup_does_not_modify_project_directory(sourced, tmp_path):
    # #359: helper files go into the archive, not the live project directory
    before = _project_files(projects.dir)
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    assert _project_files(projects.dir) == before
    assert not (projects.dir / "project-metadata.json").exists()
    assert not (projects.dir / ".project-name.json").exists()

    dirpath = _extract_single_directory_tarball(filepath, tmp_path)
    assert json.load(open(dirpath / ".project-name.json")) == {"name": "test-sourced"}
    assert json.load(open(dirpath / "project-metadata.json"))["is_sourced"]


def test_backup_ignores_stale_helper_files(sourced, tmp_path):
    # Leftovers from older backups must not be archived next to the fresh ones
    (projects.dir / "project-metadata.json").write_text('{"data": {"stale": true}}')
    (projects.dir / ".project-name.json").write_text('{"name": "stale"}')
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    with tarfile.open(filepath, "r:gz") as tar:
        names = [m.name.split("/")[-1] for m in tar.getmembers()]
    assert names.count("project-metadata.json") == 1
    assert names.count(".project-name.json") == 1

    dirpath = _extract_single_directory_tarball(filepath, tmp_path)
    assert json.load(open(dirpath / ".project-name.json")) == {"name": "test-sourced"}
    assert "stale" not in json.load(open(dirpath / "project-metadata.json"))["data"]


def test_restore_removes_helper_files(unsourced, tmp_path):
    filepath = backup_project_directory(
        "test-unsourced", timestamp=False, dir_backup=tmp_path
    )
    projects.set_current("default")

    restore_project_directory(filepath, project_name="restored", switch=True)
    assert not (projects.dir / "project-metadata.json").exists()
    assert not (projects.dir / ".project-name.json").exists()


def test_backup_puts_helper_files_first(sourced, tmp_path):
    # Restore reads the project name before extracting; with the name file at
    # the start, it doesn't have to decompress the whole archive to find it.
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    with tarfile.open(filepath, "r:gz") as tar:
        names = [m.name for m in tar.getmembers()]
    top = names[0]
    assert "/" not in top
    assert names[1:3] == [f"{top}/.project-name.json", f"{top}/project-metadata.json"]
    assert len(names) > 3
    assert all(name == top or name.startswith(f"{top}/") for name in names)


def _fail_copytree(*args, **kwargs):
    raise OSError("simulated copy failure")


def test_failed_restore_switches_back_and_drops_new_project(
    sourced, tmp_path, monkeypatch
):
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    projects.set_current("default")
    monkeypatch.setattr("bw2io.backup.shutil.copytree", _fail_copytree)

    with pytest.raises(OSError):
        restore_project_directory(filepath, project_name="half-restored")

    assert projects.current == "default"
    assert "half-restored" not in projects

    # A retry is not blocked by the earlier failure
    monkeypatch.undo()
    restore_project_directory(filepath, project_name="half-restored")
    assert "half-restored" in projects
    assert projects.current == "default"


def test_failed_restore_keeps_existing_project(sourced, tmp_path, monkeypatch):
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    projects.set_current("default")
    monkeypatch.setattr("bw2io.backup.shutil.copytree", _fail_copytree)

    with pytest.raises(OSError), pytest.warns(UserWarning, match="partly overwritten"):
        restore_project_directory(
            filepath, project_name="test-sourced", overwrite_existing=True, switch=True
        )

    assert projects.current == "default"
    assert "test-sourced" in projects


def test_failed_cleanup_does_not_hide_restore_error(sourced, tmp_path, monkeypatch):
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    projects.set_current("default")
    monkeypatch.setattr("bw2io.backup.shutil.copytree", _fail_copytree)

    def fail_delete(*args, **kwargs):
        raise RuntimeError("simulated delete failure")

    monkeypatch.setattr(projects, "delete_project", fail_delete)

    # The copy error reaches the caller; the failed cleanup is only a warning
    with (
        pytest.raises(OSError, match="simulated copy failure"),
        pytest.warns(UserWarning, match="could not be removed"),
    ):
        restore_project_directory(filepath, project_name="half-restored")
    assert projects.current == "default"


def test_failed_restore_undone_even_if_temp_dir_removal_fails(
    sourced, tmp_path, monkeypatch
):
    filepath = backup_project_directory(
        "test-sourced", timestamp=False, dir_backup=tmp_path
    )
    projects.set_current("default")
    monkeypatch.setattr("bw2io.backup.shutil.copytree", _fail_copytree)

    def fail_rmtree(path):
        raise PermissionError("simulated locked temp file")

    monkeypatch.setattr("bw2io.backup._rmtree_robust", fail_rmtree)

    with pytest.raises(OSError):
        restore_project_directory(filepath, project_name="half-restored")
    assert projects.current == "default"
    assert "half-restored" not in projects
