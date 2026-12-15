import codecs
import datetime
import io
import json
import os
import shutil
import sys
import tarfile
import tempfile
import time
import warnings
from pathlib import Path
from typing import Optional, Union

from bw2data import projects
from bw2data.project import ProjectDataset

# `full_hash` is deliberately excluded: a restored project gets its own directory
# name, and copying the flag from the archive would point bw2data elsewhere.
_METADATA_FIELDS = {"is_sourced", "revision", "data"}


def _rmtree_robust(path: Path) -> None:
    """Remove a directory tree, retrying on Windows if files are briefly locked.

    On Windows, SQLite files extracted from a tarball can be transiently locked
    by the OS (e.g. antivirus scanning) immediately after being written.  Retry
    with exponential backoff before giving up and re-raising.
    """
    if sys.platform != "win32":
        shutil.rmtree(path)
        return
    for attempt in range(5):
        try:
            shutil.rmtree(path)
            return
        except PermissionError:
            if attempt == 4:
                raise
            time.sleep(0.1 * (2**attempt))


def _project_metadata_json(dataset: Optional[ProjectDataset] = None) -> str:
    dataset = dataset or projects.dataset
    data = {
        field: getattr(dataset, field)
        for field in _METADATA_FIELDS
        if getattr(dataset, field)
    }
    return json.dumps(data, indent=2, ensure_ascii=False)


def _add_text_to_tar(tar: tarfile.TarFile, arcname: str, text: str) -> None:
    """Add an in-memory text file to ``tar`` without touching the project directory."""
    payload = text.encode("utf-8")
    info = tarfile.TarInfo(name=arcname)
    info.size = len(payload)
    info.mtime = int(time.time())
    info.mode = 0o644
    tar.addfile(info, io.BytesIO(payload))


def _remove_project_metadata(dataset: Optional[ProjectDataset] = None) -> None:
    fp = projects._project_dir(dataset) / "project-metadata.json"
    if fp.is_file():
        fp.unlink()


def _restore_project_metadata() -> None:
    if not (projects.dir / "project-metadata.json").is_file():
        return
    with open(projects.dir / "project-metadata.json", encoding="utf-8") as f:
        metadata = json.load(f)
    for field in _METADATA_FIELDS:
        if field in metadata:
            setattr(projects.dataset, field, metadata[field])
    projects.dataset.save()


def _extract_single_directory_tarball(filepath: Path, output_dir: Path) -> Path:
    def is_within_directory(directory, target):
        abs_directory = os.path.abspath(directory)
        abs_target = os.path.abspath(target)
        prefix = os.path.commonprefix([abs_directory, abs_target])
        return prefix == abs_directory

    def safe_extract(tar, path=".", members=None, *, numeric_owner=False):
        for member in tar.getmembers():
            member_path = os.path.join(path, member.name)
            if not is_within_directory(path, member_path):
                raise Exception("Attempted path traversal in tar file")

        tar.extractall(path, members, numeric_owner=numeric_owner)

    with tarfile.open(filepath, "r:gz") as tar:
        safe_extract(tar, output_dir)

    # Find single extracted directory; don't know it ahead of time
    extracted_dirs = [
        (Path(output_dir) / dirname)
        for dirname in Path(output_dir).iterdir()
        if (Path(output_dir) / dirname).is_dir()
    ]
    if not len(extracted_dirs) == 1:
        raise ValueError("Can't find single directory extracted from project archive")
    return extracted_dirs[0]


def backup_data_directory(
    timestamp: Optional[bool] = True, dir_backup: Optional[Union[str, Path]] = None
):
    """
    Backup the Brightway2 data directory to a `.tar.gz` (compressed tar archive) in a specified directory, or in the user's home directory by default.

    The file name is of the form "brightway2-data-backup.{timestamp}.tar.gz", unless `timestamp` is False, in which case the file name is "brightway2-data-backup.tar.gz".

    Parameters
    ----------
    timestamp : bool, optional
        If True, append a timestamp to the backup file name.

    dir_backup : str, Path, optional
        Directory to backup. If None, use the user's home directory.

    Raises
    ------
    FileNotFoundError
        If the backup directory does not exist.
    PermissionError
        If the backup directory is not writable.

    Examples
    --------
    >>> import bw2io
    >>> bw2io.bw2setup()
    >>> bw2io.backup.backup_data_directory()
    Creating backup archive - this could take a few minutes...
    """

    dir_backup = Path(dir_backup or Path.home())

    # Check if the backup directory exists and is writable
    if not dir_backup.exists():
        raise FileNotFoundError(f"The directory {dir_backup} does not exist.")
    if not os.access(dir_backup, os.W_OK):
        raise PermissionError(f"The directory {dir_backup} is not writable.")

    # Construct the backup file name
    timestamp_str = (
        f'.{datetime.datetime.now().strftime("%d-%B-%Y-%I-%M%p")}' if timestamp else ""
    )
    backup_filename = f"brightway2-data-backup{timestamp_str}.tar.gz"
    fp = dir_backup / backup_filename

    # Create the backup archive
    print(
        "Creating backup archive of data directory - this could take a few minutes..."
    )
    with tarfile.open(fp, "w:gz") as tar:
        data_directory = Path(projects._base_data_dir)
        tar.add(data_directory, arcname=data_directory.name)

    print(f"Saved to: {fp}")
    return fp


def backup_project_directory(
    project: str,
    timestamp: Optional[bool] = True,
    dir_backup: Optional[Union[str, Path]] = None,
) -> Path:
    """
    Backup project data directory to a ``.tar.gz`` (compressed tar archive) in the user's home directory, or a directory specified by ``dir_backup``.

    File name is of the form ``brightway2-project-{project}-backup{timestamp}.tar.gz``, unless ``timestamp`` is False, in which case the file name is ``brightway2-project-{project}-backup.tar.gz``.

    Parameters
    ----------
    project : str
        Name of the project to backup.

    timestamp : bool, optional
        If True, append a timestamp to the backup file name.

    dir_backup : str, Path, optional
        Directory to backup. If None, use the default (home)).

    Returns
    -------
    filepath : Path
        pathlib.Path of archive file

    Raises
    ------
    ValueError
       If the project does not exist.
    FileNotFoundError
        If the backup directory does not exist.
    PermissionError
        If the backup directory is not writable.

    See Also
    --------
    bw2io.backup.restore_project_directory: To restore a project directory from a backup.
    """

    if project not in projects:
        raise ValueError("Project {} does not exist".format(project))

    dir_backup = Path(dir_backup or Path.home())

    # Check if the backup directory exists and is writable
    if not dir_backup.exists():
        raise FileNotFoundError(f"The directory {dir_backup} does not exist.")
    if not os.access(dir_backup, os.W_OK):
        raise PermissionError(f"The directory {dir_backup} is not writable.")

    dataset = ProjectDataset.get(ProjectDataset.name == project)
    timestamp_str = (
        datetime.datetime.now().strftime("%d-%B-%Y-%I-%M%p") if timestamp else ""
    )
    backup_filename = f"brightway2-project-{project}-backup{timestamp_str}.tar.gz"
    fp = dir_backup / backup_filename

    dir_path = projects._project_dir(dataset)

    print("Creating project backup archive - this could take a few minutes...")

    # The two helper files go straight into the archive, so the live project
    # directory is never modified, even if writing the archive fails (#359).
    # They come right after the directory entry: restoring reads the project
    # name first, and would otherwise decompress the whole archive to find it.
    with tarfile.open(fp, "w:gz") as tar:
        tar.add(dir_path, arcname=dir_path.name, recursive=False)
        _add_text_to_tar(
            tar,
            f"{dir_path.name}/.project-name.json",
            json.dumps({"name": project}),
        )
        _add_text_to_tar(
            tar,
            f"{dir_path.name}/project-metadata.json",
            _project_metadata_json(dataset),
        )
        for child in sorted(dir_path.iterdir()):
            tar.add(
                child,
                arcname=f"{dir_path.name}/{child.name}",
                filter=_skip_backup_helper_files,
            )

    print(f"Saved to: {fp}")
    return fp


_BACKUP_HELPER_FILES = {"project-metadata.json", ".project-name.json"}


def _skip_backup_helper_files(info: tarfile.TarInfo) -> Optional[tarfile.TarInfo]:
    # Leftovers from backups made before #359 was fixed would otherwise be
    # archived twice, and an old metadata file could shadow the current one.
    parts = info.name.split("/")
    if len(parts) == 2 and parts[1] in _BACKUP_HELPER_FILES:
        return None
    return info


def _undo_failed_restore(
    project_name: str, from_project_name: str, existed_before: bool
) -> None:
    """Switch back to the original project after a failed restore, and drop the
    half-created target project if the restore created it.

    Never raises: problems are reported as warnings, so the caller sees the
    error that made the restore fail."""
    try:
        projects.set_current(from_project_name)
    except Exception as err:
        warnings.warn(
            f"Restore failed, and switching back to project {from_project_name!r} "
            f"failed too: {err}"
        )
        return
    if existed_before:
        warnings.warn(
            f"Restore into the existing project {project_name!r} failed; its "
            "directory may have been partly overwritten."
        )
        return
    if project_name not in projects:
        return
    try:
        projects.delete_project(project_name, delete_dir=True)
    except Exception as err:
        warnings.warn(
            f"Restore failed and the partially created project {project_name!r} "
            f"could not be removed: {err}"
        )


def restore_project_directory(
    fp: Union[str, Path],
    project_name: Optional[str] = None,
    overwrite_existing: Optional[bool] = False,
    switch: bool = False,
):
    """
    Restore a backed up project data directory from a ``.tar.gz`` (compressed tar archive) specified by ``fp``. Choose a custom name, or use the name of the project in the archive. If the project already exists, you must set ``overwrite_existing`` to True.

    Parameters
    ----------
    fp : str, Path
        File path of the project to restore.
    project_name : str, optional
        Name of new project to create.
    overwrite_existing : bool, optional
    switch: bool, optional.
        Switch to new project after restoring it.

    Returns
    -------
    project_name : str, Path
        Name of the project that was restored.

    Raises
    ------
    FileNotFoundError
        If the file path does not exist.
    ValueError
        If the project name cannot be found in the archive.
        If the project exists and ``overwrite_existing`` is False.

    See Also
    --------
    bw2io.backup.backup_project_directory: To backup a project directory.
    """
    fp_path = Path(fp)
    if not fp_path.is_file():
        raise ValueError(f"Can't find file at path: {fp}")

    def get_project_name(fp):
        reader = codecs.getreader("utf-8")
        # See https://stackoverflow.com/questions/68997850/python-readlines-with-tar-file-gives-streamerror-seeking-backwards-is-not-al/68998071#68998071
        with tarfile.open(fp, "r:gz") as tar:
            for member in tar:
                if member.name[-17:] == "project-name.json":
                    return json.load(reader(tar.extractfile(member)))["name"]
            raise ValueError("Couldn't find project name file in archive")

    print("Restoring project backup archive - this could take a few minutes...")
    project_name = get_project_name(fp) if project_name is None else project_name

    if project_name in projects and not overwrite_existing:
        raise ValueError(
            f"Project {project_name} already exists, set `overwrite_existing=True` to overwrite"
        )

    _from_project_name = projects.current
    _existed_before = project_name in projects
    projects.set_current(project_name, update=False)

    td = Path(tempfile.mkdtemp())
    restored = False
    try:
        extracted_path = _extract_single_directory_tarball(filepath=fp_path, output_dir=td)
        shutil.copytree(extracted_path, projects.dir, dirs_exist_ok=True)
        _restore_project_metadata()
        _remove_project_metadata()
        name_file = projects.dir / ".project-name.json"
        if name_file.is_file():
            name_file.unlink()
        restored = True
    finally:
        # Undo first: if removing the temporary directory fails, the user must
        # still not be left on a half-restored project.
        try:
            if not restored:
                _undo_failed_restore(project_name, _from_project_name, _existed_before)
        finally:
            _rmtree_robust(td)

    # Switch again even when staying, so bw2data reloads the restored files.
    projects.set_current(project_name if switch else _from_project_name)

    print(f"Restored project: {project_name}")
    return project_name
