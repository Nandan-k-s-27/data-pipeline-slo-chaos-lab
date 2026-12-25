"""The landing area: a folder where source systems drop files."""

import os
from pathlib import Path

Version = tuple[int, int, int]


def landing_dir(dataset: str) -> Path:
    return Path(os.environ.get("LAB_LANDING", "/landing")) / dataset


def waiting_files(folder: Path, pattern: str) -> list[Path]:
    """Files that are complete and not loaded yet, oldest first. Writers use a .tmp name until done."""
    if not folder.is_dir():  # not the same as an empty one: a lost mount must not look like a quiet source
        raise FileNotFoundError(f"the landing folder {folder} does not exist")
    return sorted(folder.glob(pattern))


def version(file: Path) -> Version:
    """Tells a file from a later delivery under the same name. Take it before reading."""
    status = file.stat()
    return status.st_ino, status.st_mtime_ns, status.st_size


def move_to(folder: str, file: Path, seen: Version) -> None:
    """Move a file that was dealt with out of the way. Safe to repeat.

    A file that was delivered again in the meantime stays: nobody has read it, so it belongs to the next run.
    """
    target = file.parent / folder
    target.mkdir(exist_ok=True)
    if file.exists() and version(file) == seen:
        file.replace(target / file.name)
