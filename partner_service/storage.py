"""On-disk layout and real-byte I/O for the partner inbox.

Layout::

    <root>/db.sqlite3
    <root>/blobs/<xx>/<blob_key>
    <root>/tmp/<blob_key>.part

Blobs are streamed to a ``.part`` file and atomically renamed only once the
full length and SHA-256 have been verified, so a partial upload never becomes
addressable.  All I/O moves fixed-size chunks: memory use does not grow with
attachment size.
"""

from __future__ import annotations

import os
from pathlib import Path
from typing import BinaryIO, Iterator

CHUNK = 1024 * 1024


def fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


class PartnerStorage:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.blobs_dir = self.root / "blobs"
        self.tmp_dir = self.root / "tmp"

    def ensure_layout(self) -> None:
        ensure_dir(self.root)
        ensure_dir(self.blobs_dir)
        ensure_dir(self.tmp_dir)

    def blob_path(self, blob_key: str) -> Path:
        return self.blobs_dir / blob_key[:2] / blob_key

    def temp_path(self, blob_key: str) -> Path:
        return self.tmp_dir / f"{blob_key}.part"

    def commit_temp(self, blob_key: str) -> Path:
        tmp = self.temp_path(blob_key)
        target = self.blob_path(blob_key)
        ensure_dir(target.parent)
        os.replace(tmp, target)
        fsync_dir(target.parent)
        fsync_dir(self.tmp_dir)
        return target

    def discard_temp(self, blob_key: str) -> None:
        try:
            self.temp_path(blob_key).unlink()
        except FileNotFoundError:
            pass

    def open_blob(self, blob_key: str) -> BinaryIO:
        return open(self.blob_path(blob_key), "rb")

    def remove_blob(self, blob_key: str) -> bool:
        path = self.blob_path(blob_key)
        try:
            path.unlink()
        except FileNotFoundError:
            return False
        fsync_dir(path.parent)
        return True

    def iter_stored_blob_keys(self) -> Iterator[str]:
        if not self.blobs_dir.exists():
            return iter(())
        for shard in self.blobs_dir.iterdir():
            if not shard.is_dir():
                continue
            for entry in shard.iterdir():
                if entry.is_file():
                    yield entry.name

    def remove_temp_orphans(self) -> int:
        if not self.tmp_dir.exists():
            return 0
        removed = 0
        for entry in self.tmp_dir.iterdir():
            if entry.is_file() and entry.name.endswith(".part"):
                entry.unlink()
                removed += 1
        if removed:
            fsync_dir(self.tmp_dir)
        return removed
