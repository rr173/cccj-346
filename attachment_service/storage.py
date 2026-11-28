"""Filesystem layout and real-byte I/O.

Layout::

    <root>/db.sqlite3
    <root>/uploads/<upload_id>/data.bin
    <root>/files/<xx>/<file_id>

Pending bytes live in an upload-specific sparse file.  Finishing an upload
hard-links that inode into the immutable file tree (falling back to a durable
copy), so the completed file is never assembled through a second buffer and
interrupted uploads are trivially reclaimable by removing their directory.
"""

from __future__ import annotations

import errno
import hashlib
import os
import shutil
from pathlib import Path
from typing import BinaryIO, Iterator


def fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


def _pwrite_all(fd: int, data: bytes, offset: int) -> None:
    view = memoryview(data)
    written = 0
    while written < len(view):
        try:
            n = os.pwrite(fd, view[written:], offset + written)
        except InterruptedError:
            continue
        if n <= 0:
            raise OSError(errno.EIO, "pwrite returned 0 bytes")
        written += n


def _pread_exact(fd: int, length: int, offset: int) -> bytes:
    chunks: list[bytes] = []
    got = 0
    while got < length:
        try:
            chunk = os.pread(fd, length - got, offset + got)
        except InterruptedError:
            continue
        if not chunk:
            raise OSError(errno.EIO, "short read from upload data file")
        chunks.append(chunk)
        got += len(chunk)
    return b"".join(chunks)


def sha256_file(path: Path, chunk_size: int = 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as fh:
        while True:
            block = fh.read(chunk_size)
            if not block:
                break
            digest.update(block)
    return digest.hexdigest()


class Storage:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.uploads_dir = self.root / "uploads"
        self.files_dir = self.root / "files"

    def ensure_layout(self) -> None:
        ensure_dir(self.root)
        ensure_dir(self.uploads_dir)
        ensure_dir(self.files_dir)

    # -- paths -----------------------------------------------------------
    def upload_dir(self, upload_id: str) -> Path:
        return self.uploads_dir / upload_id

    def upload_data_path(self, upload_id: str) -> Path:
        return self.upload_dir(upload_id) / "data.bin"

    def file_path(self, file_id: str) -> Path:
        return self.files_dir / file_id[:2] / file_id

    # -- pending uploads -------------------------------------------------
    def create_upload_file(self, upload_id: str, total_bytes: int) -> None:
        directory = self.upload_dir(upload_id)
        ensure_dir(directory)
        path = self.upload_data_path(upload_id)
        fd = os.open(path, os.O_RDWR | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            os.ftruncate(fd, total_bytes)
            os.fsync(fd)
        finally:
            os.close(fd)
        fsync_dir(directory)

    def compare_overlaps(self, upload_id: str, segments: list[tuple[int, int]], payload: bytes, start: int) -> None:
        """Raise ``SegmentConflict`` before any write if overlap bytes differ."""
        if not segments:
            return
        path = self.upload_data_path(upload_id)
        try:
            fd = os.open(path, os.O_RDONLY)
        except FileNotFoundError:
            raise SegmentConflict("stored upload data is missing") from None
        try:
            for seg_start, seg_end in segments:
                lo = max(seg_start, start)
                hi = min(seg_end, start + len(payload))
                if lo >= hi:
                    continue
                existing = _pread_exact(fd, hi - lo, lo)
                incoming = payload[lo - start : hi - start]
                if existing != incoming:
                    raise SegmentConflict(
                        f"overlapping bytes differ in [{lo}, {hi})"
                    )
        finally:
            os.close(fd)

    def write_segment(self, upload_id: str, total_bytes: int, start: int, payload: bytes) -> None:
        directory = self.upload_dir(upload_id)
        ensure_dir(directory)
        path = self.upload_data_path(upload_id)
        fd = os.open(path, os.O_RDWR | os.O_CREAT, 0o600)
        try:
            current = os.fstat(fd).st_size
            if current != total_bytes:
                os.ftruncate(fd, total_bytes)
            _pwrite_all(fd, payload, start)
            os.fsync(fd)
        finally:
            os.close(fd)
        fsync_dir(directory)

    def ensure_upload_file(self, upload_id: str, total_bytes: int) -> None:
        path = self.upload_data_path(upload_id)
        if path.exists() and path.stat().st_size == total_bytes:
            return
        self.create_upload_file(upload_id, total_bytes)

    def publish_upload(self, upload_id: str, file_id: str) -> Path:
        """Link completed upload bytes into the immutable file tree."""
        source = self.upload_data_path(upload_id)
        target = self.file_path(file_id)
        ensure_dir(target.parent)
        tmp = target.with_name(target.name + ".tmp")
        if tmp.exists():
            tmp.unlink()
        try:
            os.link(source, target)
        except FileExistsError:
            # Leftover link from a publish that crashed before its DB commit.
            # The upload is still pending, so its data file is authoritative.
            target.unlink()
            try:
                os.link(source, target)
            except OSError:
                self._copy_durable(source, tmp, target)
        except OSError:
            # Different filesystem / link unsupported: durable copy fallback.
            self._copy_durable(source, tmp, target)
        fsync_dir(target.parent)
        return target

    @staticmethod
    def _copy_durable(source: Path, tmp: Path, target: Path) -> None:
        with open(source, "rb") as src, open(tmp, "wb") as dst:
            shutil.copyfileobj(src, dst, 1024 * 1024)
            dst.flush()
            os.fsync(dst.fileno())
        os.replace(tmp, target)

    def remove_upload_dir(self, upload_id: str) -> None:
        directory = self.upload_dir(upload_id)
        if directory.exists():
            shutil.rmtree(directory, ignore_errors=True)
            fsync_dir(self.uploads_dir)

    def remove_file(self, file_id: str) -> bool:
        path = self.file_path(file_id)
        try:
            path.unlink()
        except FileNotFoundError:
            pass
        else:
            tmp = path.with_name(path.name + ".tmp")
            if tmp.exists():
                tmp.unlink()
            fsync_dir(path.parent)
            return True
        tmp = path.with_name(path.name + ".tmp")
        if tmp.exists():
            tmp.unlink()
        return False

    # -- orphan discovery -------------------------------------------------
    def iter_upload_dirs(self) -> Iterator[Path]:
        if not self.uploads_dir.exists():
            return iter(())
        for entry in self.uploads_dir.iterdir():
            if entry.is_dir():
                yield entry

    def iter_stored_file_ids(self) -> Iterator[tuple[str, Path]]:
        if not self.files_dir.exists():
            return iter(())
        for shard in self.files_dir.iterdir():
            if not shard.is_dir():
                continue
            for entry in shard.iterdir():
                name = entry.name
                if name.endswith(".tmp"):
                    yield ("", entry)
                elif entry.is_file():
                    yield (name, entry)


class SegmentConflict(Exception):
    pass
