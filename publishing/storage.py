"""Frozen deliverable storage for accepted externalizations.

Layout::

    <root>/outbox/<xx>/<outbox_id>/<position>.bin
    <root>/outbox/<xx>/<outbox_id>/manifest.json
    <root>/outbox/<xx>/<outbox_id>/.staging/...

When an editor's publish is accepted the accepted attachments are *streamed*
(1 MiB chunks) from the attachment service's immutable file tree into an
outbox-specific directory and their length and SHA-256 are re-verified.  Once
the accept transaction commits, these bytes - and not the source article -
are what gets delivered.  Deleting the source article or cleaning up its
files therefore cannot affect an accepted externalization.

Nothing here counts against tenant attachment capacity: these are delivery
copies owned by the workflow, not editor attachments.
"""

from __future__ import annotations

import hashlib
import json
import os
import shutil
from pathlib import Path

CHUNK = 1024 * 1024


def fsync_dir(path: Path) -> None:
    fd = os.open(path, os.O_RDONLY | getattr(os, "O_DIRECTORY", 0))
    try:
        os.fsync(fd)
    finally:
        os.close(fd)


def ensure_dir(path: Path) -> None:
    path.mkdir(parents=True, exist_ok=True)


class OutboxStorage:
    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.dir = self.root / "outbox"

    def ensure_layout(self) -> None:
        ensure_dir(self.root)
        ensure_dir(self.dir)

    def outbox_dir(self, outbox_id: str) -> Path:
        return self.dir / outbox_id[:2] / outbox_id

    def staging_dir(self, outbox_id: str) -> Path:
        return self.outbox_dir(outbox_id) / ".staging"

    def staging_blob(self, outbox_id: str, position: int) -> Path:
        return self.staging_dir(outbox_id) / f"{position}.part"

    def frozen_blob(self, outbox_id: str, position: int) -> Path:
        return self.outbox_dir(outbox_id) / f"{position}.bin"

    def manifest_path(self, outbox_id: str) -> Path:
        return self.outbox_dir(outbox_id) / "manifest.json"

    def prepare_staging(self, outbox_id: str) -> Path:
        staging = self.staging_dir(outbox_id)
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)
        ensure_dir(staging)
        return staging

    def stream_copy(self, source: Path, target: Path, expected_size: int, expected_sha256: str) -> int:
        """Copy ``source`` to ``target`` in fixed-size chunks.

        Raises ``ValueError`` on any length or digest mismatch.  Memory use is
        one chunk regardless of the attachment's total size.
        """
        ensure_dir(target.parent)
        digest = hashlib.sha256()
        total = 0
        fd = os.open(target, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600)
        try:
            with open(source, "rb") as src:
                while True:
                    block = src.read(CHUNK)
                    if not block:
                        break
                    os.write(fd, block)
                    digest.update(block)
                    total += len(block)
            os.fsync(fd)
        finally:
            os.close(fd)
        if total != expected_size:
            raise ValueError(
                f"frozen copy length {total} != expected {expected_size} for {source}"
            )
        if digest.hexdigest() != expected_sha256.lower():
            raise ValueError(f"frozen copy digest mismatch for {source}")
        return total

    def commit_staging(self, outbox_id: str, manifest: list[dict]) -> None:
        """Promote staged parts to their final names and persist the manifest."""
        base = self.outbox_dir(outbox_id)
        staging = self.staging_dir(outbox_id)
        for entry in manifest:
            part = staging / f"{entry['position']}.part"
            final = self.frozen_blob(outbox_id, entry["position"])
            os.replace(part, final)
        tmp_manifest = base / "manifest.json.tmp"
        with open(tmp_manifest, "w", encoding="utf-8") as fh:
            json.dump(manifest, fh, ensure_ascii=False, indent=2)
            fh.flush()
            os.fsync(fh.fileno())
        os.replace(tmp_manifest, self.manifest_path(outbox_id))
        shutil.rmtree(staging, ignore_errors=True)
        fsync_dir(base)

    def discard_staging(self, outbox_id: str) -> None:
        staging = self.staging_dir(outbox_id)
        if staging.exists():
            shutil.rmtree(staging, ignore_errors=True)

    def remove_outbox(self, outbox_id: str) -> bool:
        base = self.outbox_dir(outbox_id)
        if not base.exists():
            return False
        shutil.rmtree(base, ignore_errors=True)
        fsync_dir(base.parent)
        return True

    def iter_outbox_dirs(self):
        if not self.dir.exists():
            return
        for shard in self.dir.iterdir():
            if not shard.is_dir():
                continue
            for entry in shard.iterdir():
                if entry.is_dir():
                    yield entry.name

    def open_frozen_blob(self, outbox_id: str, position: int):
        return open(self.frozen_blob(outbox_id, position), "rb")
