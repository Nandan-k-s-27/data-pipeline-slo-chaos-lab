"""The landing area: a folder where source systems drop files."""

import os
from pathlib import Path


def landing_dir(dataset: str) -> Path:
    return Path(os.environ.get("LAB_LANDING", "/landing")) / dataset


def waiting_files(folder: Path, pattern: str) -> list[Path]:
    """Files that are complete and not loaded yet, oldest first. Writers use a .tmp name until done."""
    return sorted(folder.glob(pattern))


def move_to(folder: str, file: Path) -> None:
    """Move a file that was dealt with out of the way. Safe to repeat."""
    target = file.parent / folder
    target.mkdir(exist_ok=True)
    if file.exists():
        file.replace(target / file.name)
