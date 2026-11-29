"""Business logic for tenants, resumable uploads, files and articles.

All mutating methods run inside a single ``BEGIN IMMEDIATE`` SQLite transaction.
The corresponding checks, accounting updates and physical file mutations for
one logical operation therefore have exactly one durable outcome.
"""

from __future__ import annotations

import hashlib
import json
import logging
import re
import sqlite3
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, BinaryIO

from .db import Database, WriteTransaction
from .errors import ServiceError
from .proposal_common import count_open_proposal_retention
from .storage import SegmentConflict, Storage, sha256_file

SHA256_RE = re.compile(r"^[0-9a-f]{64}$")
log = logging.getLogger(__name__)


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def json_text(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


class Replay(Exception):
    """A stored idempotent response is returned instead of re-executing."""

    def __init__(self, status_code: int, body: dict[str, Any]) -> None:
        super().__init__("idempotent replay")
        self.status_code = status_code
        self.body = body


@dataclass(frozen=True)
class Idempotency:
    scope: str
    key: str
    method: str
    path: str
    request_hash: str


def make_idempotency(
    scope: str,
    key: str | None,
    method: str,
    path: str,
    payload: Any,
) -> Idempotency | None:
    if not key:
        return None
    digest = hashlib.sha256(json_text(payload).encode("utf-8")).hexdigest()
    return Idempotency(scope=scope, key=key, method=method, path=path, request_hash=digest)


@dataclass
class DownloadHandle:
    fileobj: BinaryIO
    size_bytes: int
    filename: str | None
    content_type: str | None
    sha256: str
    file_id: str


class AttachmentService:
    def __init__(self, db: Database, storage: Storage) -> None:
        self.db = db
        self.storage = storage
        self._proposals = None

    @property
    def proposals(self):
        """Lazily bound revision-proposal service (avoids an import cycle)."""
        if self._proposals is None:
            from .proposals import ProposalService

            self._proposals = ProposalService(self.db, self.storage)
        return self._proposals

    def initialize(self) -> None:
        self.db.initialize()
        self.storage.ensure_layout()
        self.recover()

    def recover(self) -> dict[str, int]:
        """Reconcile DB state with the filesystem after an abrupt process exit.

        * Completed files whose publish link never landed are re-linked from the
          upload's still-present data file (the DB commit proves the bytes).
        * A completed upload's leftover upload directory is removed.
        * Pending uploads whose data file vanished have their coverage reset;
          the already-acknowledged segment rows no longer describe real bytes.
        * Files/link leftovers with no DB row are removed.
        """
        repaired_files = 0
        removed_upload_dirs = 0
        reset_uploads = 0
        removed_orphans = 0
        with self.db.write_transaction() as tx:
            conn = tx.conn
            completed = conn.execute(
                "SELECT upload_id, file_id, total_bytes FROM uploads WHERE state='completed'"
            ).fetchall()
            for row in completed:
                target = self.storage.file_path(row["file_id"])
                if not target.exists():
                    source = self.storage.upload_data_path(row["upload_id"])
                    if source.exists() and source.stat().st_size == int(row["total_bytes"]):
                        try:
                            self.storage.publish_upload(row["upload_id"], row["file_id"])
                            repaired_files += 1
                        except OSError:
                            log.exception("could not restore file %s", row["file_id"])
                if self.storage.upload_dir(row["upload_id"]).exists():
                    tx.after_commit(self.storage.remove_upload_dir, row["upload_id"])
                    removed_upload_dirs += 1

            pending = conn.execute(
                "SELECT upload_id, total_bytes FROM uploads WHERE state='pending'"
            ).fetchall()
            for row in pending:
                path = self.storage.upload_data_path(row["upload_id"])
                if not path.exists():
                    conn.execute(
                        "DELETE FROM upload_segments WHERE upload_id=?", (row["upload_id"],)
                    )
                    reset_uploads += 1
                elif path.stat().st_size != int(row["total_bytes"]):
                    self.storage.create_upload_file(row["upload_id"], int(row["total_bytes"]))
                    conn.execute(
                        "DELETE FROM upload_segments WHERE upload_id=?", (row["upload_id"],)
                    )
                    reset_uploads += 1

            # Orphan links and temp files: no DB row, or a link whose completion
            # transaction rolled back after the pre-commit publish.
            live_ids = {
                r["file_id"] for r in conn.execute("SELECT file_id FROM files").fetchall()
            }
            for file_id, path in list(self.storage.iter_stored_file_ids()):
                if (file_id == "" or file_id not in live_ids) and file_id not in {
                    r["file_id"] for r in completed
                }:
                    tx.after_commit(self._remove_path, str(path))
                    removed_orphans += 1
        return {
            "repaired_files": repaired_files,
            "removed_upload_dirs": removed_upload_dirs,
            "reset_uploads": reset_uploads,
            "removed_orphans": removed_orphans,
        }

    # ------------------------------------------------------------------
    # Infrastructure helpers
    # ------------------------------------------------------------------
    def _check_idempotency(self, conn: sqlite3.Connection, idem: Idempotency | None) -> None:
        if idem is None:
            return
        row = conn.execute(
            "SELECT method, path, request_hash, status_code, response_json "
            "FROM idempotency WHERE scope=? AND idem_key=?",
            (idem.scope, idem.key),
        ).fetchone()
        if row is None:
            return
        if row["method"] != idem.method or row["path"] != idem.path or row["request_hash"] != idem.request_hash:
            raise ServiceError(
                409,
                "idempotency_key_reuse",
                "the Idempotency-Key was already used for a different request",
            )
        raise Replay(int(row["status_code"]), json.loads(row["response_json"]))

    def _store_idempotency(
        self,
        conn: sqlite3.Connection,
        idem: Idempotency | None,
        status_code: int,
        body: dict[str, Any],
    ) -> None:
        if idem is None:
            return
        conn.execute(
            "INSERT OR REPLACE INTO idempotency"
            "(scope, idem_key, method, path, request_hash, status_code, response_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
            (
                idem.scope,
                idem.key,
                idem.method,
                idem.path,
                idem.request_hash,
                status_code,
                json_text(body),
                utcnow_iso(),
            ),
        )

    def _tenant(self, conn: sqlite3.Connection, tenant_id: str) -> sqlite3.Row:
        row = conn.execute("SELECT * FROM tenants WHERE tenant_id=?", (tenant_id,)).fetchone()
        if row is None:
            raise ServiceError(404, "tenant_not_found", f"tenant {tenant_id!r} does not exist")
        return row

    def _advance_time(self, conn: sqlite3.Connection, tenant_id: str, now: int) -> sqlite3.Row:
        if not isinstance(now, int) or isinstance(now, bool):
            raise ServiceError(422, "invalid_now", "now must be an integer simulated timestamp")
        tenant = self._tenant(conn, tenant_id)
        if now < int(tenant["simulated_now"]):
            raise ServiceError(
                409,
                "time_regression",
                "simulated time must be monotonically non-decreasing per tenant",
                details={"current_now": int(tenant["simulated_now"]), "supplied_now": now},
            )
        if now > int(tenant["simulated_now"]):
            conn.execute("UPDATE tenants SET simulated_now=? WHERE tenant_id=?", (now, tenant_id))
        return tenant

    def _expire_due(
        self, tx: WriteTransaction, tenant_id: str, now: int
    ) -> list[sqlite3.Row]:
        rows = tx.conn.execute(
            "SELECT upload_id, total_bytes FROM uploads "
            "WHERE tenant_id=? AND state='pending' AND deadline <= ?",
            (tenant_id, now),
        ).fetchall()
        for row in rows:
            upload_id = row["upload_id"]
            total = int(row["total_bytes"])
            tx.conn.execute(
                "UPDATE uploads SET state='expired', finished_now=? WHERE upload_id=? AND state='pending'",
                (now, upload_id),
            )
            tx.conn.execute(
                "UPDATE tenants SET reserved_bytes = reserved_bytes - ? WHERE tenant_id=?",
                (total, tenant_id),
            )
            # The fragments are being deleted; do not report them as received.
            tx.conn.execute("DELETE FROM upload_segments WHERE upload_id=?", (upload_id,))
            tx.after_commit(self.storage.remove_upload_dir, upload_id)
        return list(rows)

    def _coverage(self, conn: sqlite3.Connection, upload_id: str) -> list[tuple[int, int]]:
        rows = conn.execute(
            "SELECT start_byte, end_byte FROM upload_segments "
            "WHERE upload_id=? ORDER BY start_byte ASC",
            (upload_id,),
        ).fetchall()
        return [(int(r["start_byte"]), int(r["end_byte"])) for r in rows]

    @staticmethod
    def _covered_total(coverage: list[tuple[int, int]]) -> int:
        return sum(end - start for start, end in coverage)

    @staticmethod
    def _is_complete(coverage: list[tuple[int, int]], total_bytes: int) -> bool:
        if total_bytes == 0:
            return True
        return len(coverage) == 1 and coverage[0] == (0, total_bytes)

    def _upload_row(self, conn: sqlite3.Connection, tenant_id: str, upload_id: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM uploads WHERE upload_id=? AND tenant_id=?",
            (upload_id, tenant_id),
        ).fetchone()
        if row is None:
            # commit=True: a request carrying a simulated time may already have
            # advanced the clock / expired other uploads; that must persist even
            # though this lookup fails.
            raise ServiceError(
                404, "upload_not_found", f"upload {upload_id!r} does not exist", commit=True
            )
        return row

    def _file_row(self, conn: sqlite3.Connection, tenant_id: str, file_id: str) -> sqlite3.Row:
        row = conn.execute(
            "SELECT * FROM files WHERE file_id=? AND tenant_id=?",
            (file_id, tenant_id),
        ).fetchone()
        if row is None:
            raise ServiceError(
                404, "file_not_found", f"file {file_id!r} does not exist", commit=True
            )
        return row

    def _upload_status(self, conn: sqlite3.Connection, row: sqlite3.Row) -> dict[str, Any]:
        coverage = self._coverage(conn, row["upload_id"])
        body: dict[str, Any] = {
            "upload_id": row["upload_id"],
            "tenant_id": row["tenant_id"],
            "total_bytes": int(row["total_bytes"]),
            "sha256": row["sha256"],
            "deadline": int(row["deadline"]),
            "state": row["state"],
            "created_now": int(row["created_now"]),
            "finished_now": None if row["finished_now"] is None else int(row["finished_now"]),
            "file_id": row["file_id"],
            "coverage": [{"start": s, "end": e} for s, e in coverage],
            "received_bytes": self._covered_total(coverage),
            "complete": self._is_complete(coverage, int(row["total_bytes"])),
        }
        return body

    def _file_body(self, row: sqlite3.Row) -> dict[str, Any]:
        return {
            "file_id": row["file_id"],
            "tenant_id": row["tenant_id"],
            "upload_id": row["upload_id"],
            "size_bytes": int(row["size_bytes"]),
            "sha256": row["sha256"],
            "state": row["state"],
            "created_now": int(row["created_now"]),
            "cleanup_marked_now": (
                None if row["cleanup_marked_now"] is None else int(row["cleanup_marked_now"])
            ),
        }

    def _article_body(self, conn: sqlite3.Connection, article: sqlite3.Row) -> dict[str, Any]:
        rows = conn.execute(
            "SELECT f.* FROM article_attachments a "
            "JOIN files f ON f.file_id = a.file_id "
            "WHERE a.article_id=? ORDER BY a.position ASC",
            (article["article_id"],),
        ).fetchall()
        return {
            "article_id": article["article_id"],
            "tenant_id": article["tenant_id"],
            "revision": int(article["revision"]),
            "title": article["title"],
            "attachments": [self._file_body(r) for r in rows],
            "created_at": article["created_at"],
            "updated_at": article["updated_at"],
        }

    # ------------------------------------------------------------------
    # Tenants
    # ------------------------------------------------------------------
    def create_tenant(self, tenant_id: str, capacity_bytes: int, now: int) -> tuple[int, dict[str, Any]]:
        if not tenant_id or len(tenant_id) > 200:
            raise ServiceError(422, "invalid_tenant_id", "tenant_id must be 1..200 characters")
        if not isinstance(capacity_bytes, int) or isinstance(capacity_bytes, bool) or capacity_bytes < 0:
            raise ServiceError(422, "invalid_capacity", "capacity_bytes must be a non-negative integer")
        with self.db.write_transaction() as tx:
            existing = tx.conn.execute("SELECT * FROM tenants WHERE tenant_id=?", (tenant_id,)).fetchone()
            if existing is not None:
                if int(existing["capacity_bytes"]) != capacity_bytes:
                    raise ServiceError(
                        409,
                        "tenant_exists",
                        "tenant already exists with a different capacity",
                    )
                self._advance_time(tx.conn, tenant_id, now)
                return 200, self._tenant_body(tx.conn, tenant_id)
            tx.conn.execute(
                "INSERT INTO tenants(tenant_id, capacity_bytes, used_bytes, reserved_bytes, simulated_now, created_at) "
                "VALUES (?, ?, 0, 0, ?, ?)",
                (tenant_id, capacity_bytes, now, utcnow_iso()),
            )
            return 201, self._tenant_body(tx.conn, tenant_id)

    def get_tenant(self, tenant_id: str) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            return self._tenant_body(conn, tenant_id)

    def _tenant_body(self, conn: sqlite3.Connection, tenant_id: str) -> dict[str, Any]:
        row = self._tenant(conn, tenant_id)
        capacity = int(row["capacity_bytes"])
        used = int(row["used_bytes"])
        reserved = int(row["reserved_bytes"])
        return {
            "tenant_id": row["tenant_id"],
            "capacity_bytes": capacity,
            "used_bytes": used,
            "reserved_bytes": reserved,
            "available_bytes": capacity - used - reserved,
            "simulated_now": int(row["simulated_now"]),
        }

    # ------------------------------------------------------------------
    # Uploads
    # ------------------------------------------------------------------
    def start_upload(
        self,
        tenant_id: str,
        *,
        total_bytes: int,
        sha256: str,
        deadline: int,
        now: int,
        upload_id: str | None = None,
        filename: str | None = None,
        content_type: str | None = None,
        idem: Idempotency | None = None,
    ) -> tuple[int, dict[str, Any]]:
        if not isinstance(total_bytes, int) or isinstance(total_bytes, bool) or total_bytes < 0:
            raise ServiceError(422, "invalid_total_bytes", "total_bytes must be a non-negative integer")
        declared = (sha256 or "").lower()
        if not SHA256_RE.match(declared):
            raise ServiceError(422, "invalid_sha256", "sha256 must be 64 hexadecimal characters")
        if not isinstance(deadline, int) or isinstance(deadline, bool):
            raise ServiceError(422, "invalid_deadline", "deadline must be an integer simulated timestamp")
        if upload_id is not None and (
            not isinstance(upload_id, str) or not upload_id or len(upload_id) > 200
        ):
            raise ServiceError(422, "invalid_upload_id", "upload_id must be 1..200 characters")

        with self.db.write_transaction() as tx:
            self._check_idempotency(tx.conn, idem)
            tenant = self._tenant(tx.conn, tenant_id)

            # A client-provided upload id makes start upload safely retryable.
            if upload_id is not None:
                existing = tx.conn.execute(
                    "SELECT * FROM uploads WHERE upload_id=?", (upload_id,)
                ).fetchone()
                if existing is not None:
                    if (
                        existing["tenant_id"] != tenant_id
                        or int(existing["total_bytes"]) != total_bytes
                        or existing["sha256"] != declared
                        or int(existing["deadline"]) != deadline
                    ):
                        raise ServiceError(
                            409,
                            "upload_id_conflict",
                            "upload_id already exists with different parameters",
                            commit=True,
                        )
                    body = self._upload_status(tx.conn, existing)
                    self._advance_time(tx.conn, tenant_id, now)
                    self._expire_due(tx, tenant_id, now)
                    self._store_idempotency(tx.conn, idem, 200, body)
                    return 200, body

            self._advance_time(tx.conn, tenant_id, now)
            self._expire_due(tx, tenant_id, now)
            tenant = self._tenant(tx.conn, tenant_id)

            if deadline <= now:
                raise ServiceError(
                    422,
                    "deadline_not_future",
                    "deadline must be strictly greater than the current simulated time",
                    details={"now": now, "deadline": deadline},
                    commit=True,
                )

            assert isinstance(deadline, int)  # validated by the HTTP layer / caller
            committed = int(tenant["used_bytes"]) + int(tenant["reserved_bytes"]) + total_bytes
            if committed > int(tenant["capacity_bytes"]):
                raise ServiceError(
                    409,
                    "capacity_exceeded",
                    "tenant capacity would be exceeded by the upload reservation",
                    details={
                        "capacity_bytes": int(tenant["capacity_bytes"]),
                        "used_bytes": int(tenant["used_bytes"]),
                        "reserved_bytes": int(tenant["reserved_bytes"]),
                        "requested_bytes": total_bytes,
                    },
                    commit=True,
                )

            new_upload_id = upload_id or uuid.uuid4().hex
            # Create the real pre-sized file before the reservation is committed.
            # A crash between creation and commit leaves an orphan upload
            # directory, which maintenance removes (it has no DB row).
            self.storage.create_upload_file(new_upload_id, total_bytes)
            tx.conn.execute(
                "INSERT INTO uploads "
                "(upload_id, tenant_id, total_bytes, sha256, deadline, state, created_now, finished_now, "
                " file_id, filename, content_type, created_at) "
                "VALUES (?, ?, ?, ?, ?, 'pending', ?, NULL, NULL, ?, ?, ?)",
                (
                    new_upload_id,
                    tenant_id,
                    total_bytes,
                    declared,
                    deadline,
                    now,
                    filename,
                    content_type,
                    utcnow_iso(),
                ),
            )
            tx.conn.execute(
                "UPDATE tenants SET reserved_bytes = reserved_bytes + ? WHERE tenant_id=?",
                (total_bytes, tenant_id),
            )
            row = self._upload_row(tx.conn, tenant_id, new_upload_id)
            body = self._upload_status(tx.conn, row)
            self._store_idempotency(tx.conn, idem, 201, body)
            return 201, body

    def put_segment(
        self,
        tenant_id: str,
        upload_id: str,
        *,
        start: int,
        end: int,
        payload: bytes,
        now: int,
        idem: Idempotency | None = None,
    ) -> tuple[int, dict[str, Any]]:
        if not isinstance(start, int) or not isinstance(end, int) or isinstance(start, bool) or isinstance(end, bool):
            raise ServiceError(422, "invalid_segment", "segment boundaries must be integers")
        if start < 0 or end <= start:
            raise ServiceError(422, "invalid_segment", "segment must satisfy 0 <= start < end")
        if len(payload) != end - start:
            raise ServiceError(
                422,
                "segment_length_mismatch",
                "the body length does not match the declared half-open byte range",
                details={"start": start, "end": end, "expected_bytes": end - start, "received_bytes": len(payload)},
            )

        with self.db.write_transaction() as tx:
            self._check_idempotency(tx.conn, idem)
            self._advance_time(tx.conn, tenant_id, now)
            self._expire_due(tx, tenant_id, now)
            row = self._upload_row(tx.conn, tenant_id, upload_id)

            if row["state"] == "expired":
                raise ServiceError(
                    410,
                    "upload_expired",
                    "the upload deadline has passed; late segments cannot revive it",
                    commit=True,
                )
            if row["state"] == "cancelled":
                raise ServiceError(
                    409, "upload_cancelled", "the upload was cancelled", commit=True
                )
            if row["state"] == "completed":
                raise ServiceError(
                    409, "upload_completed", "the upload is already completed", commit=True
                )

            total = int(row["total_bytes"])
            if end > total:
                raise ServiceError(
                    422,
                    "segment_out_of_bounds",
                    "segment lies outside the declared total upload length",
                    details={"total_bytes": total, "start": start, "end": end},
                    commit=True,
                )

            coverage = self._coverage(tx.conn, upload_id)
            try:
                self.storage.compare_overlaps(upload_id, coverage, payload, start)
            except SegmentConflict as exc:
                raise ServiceError(
                    409,
                    "segment_conflict",
                    f"overlapping bytes differ; the entire segment was rejected: {exc}",
                    details={"start": start, "end": end},
                    commit=True,
                ) from None
            except FileNotFoundError:
                raise ServiceError(
                    500,
                    "storage_inconsistent",
                    "upload data file is missing",
                    commit=True,
                ) from None

            try:
                self.storage.write_segment(upload_id, total, start, payload)
            except FileNotFoundError:
                # upload directory was lost but no bytes had been acknowledged
                if coverage:
                    raise ServiceError(
                        500, "storage_inconsistent", "upload data file is missing", commit=True
                    ) from None
                self.storage.create_upload_file(upload_id, total)
                self.storage.write_segment(upload_id, total, start, payload)
            except OSError as exc:
                raise ServiceError(
                    507,
                    "storage_write_failed",
                    f"could not persist segment: {exc}",
                    commit=True,
                ) from exc

            merged = self._merge_ranges(coverage, start, end)
            tx.conn.execute("DELETE FROM upload_segments WHERE upload_id=?", (upload_id,))
            tx.conn.executemany(
                "INSERT INTO upload_segments(upload_id, start_byte, end_byte) VALUES (?, ?, ?)",
                [(upload_id, s, e) for s, e in merged],
            )
            row = self._upload_row(tx.conn, tenant_id, upload_id)
            body = self._upload_status(tx.conn, row)
            self._store_idempotency(tx.conn, idem, 200, body)
            return 200, body

    @staticmethod
    def _merge_ranges(
        coverage: list[tuple[int, int]], start: int, end: int
    ) -> list[tuple[int, int]]:
        merged: list[tuple[int, int]] = []
        inserted = False
        for s, e in coverage:
            if e < start:
                merged.append((s, e))
            elif end < s:
                if not inserted:
                    merged.append((start, end))
                    inserted = True
                merged.append((s, e))
            else:  # overlapping or adjacent
                start = min(start, s)
                end = max(end, e)
        if not inserted:
            merged.append((start, end))
        return merged

    def complete_upload(
        self,
        tenant_id: str,
        upload_id: str,
        *,
        now: int,
        idem: Idempotency | None = None,
    ) -> tuple[int, dict[str, Any]]:
        with self.db.write_transaction() as tx:
            self._check_idempotency(tx.conn, idem)
            self._advance_time(tx.conn, tenant_id, now)
            self._expire_due(tx, tenant_id, now)
            row = self._upload_row(tx.conn, tenant_id, upload_id)

            if row["state"] == "completed":
                file_row = self._file_row(tx.conn, tenant_id, row["file_id"])
                body = self._file_body(file_row)
                self._store_idempotency(tx.conn, idem, 200, body)
                return 200, body
            if row["state"] == "expired":
                raise ServiceError(
                    410,
                    "upload_expired",
                    "the upload deadline has passed; it can no longer be completed",
                    commit=True,
                )
            if row["state"] == "cancelled":
                raise ServiceError(
                    409, "upload_cancelled", "the upload was cancelled", commit=True
                )

            total = int(row["total_bytes"])
            coverage = self._coverage(tx.conn, upload_id)
            if not self._is_complete(coverage, total):
                raise ServiceError(
                    409,
                    "upload_incomplete",
                    "the upload does not cover [0, total_bytes) without gaps",
                    details={
                        "total_bytes": total,
                        "coverage": [{"start": s, "end": e} for s, e in coverage],
                    },
                    commit=True,
                )

            data_path = self.storage.upload_data_path(upload_id)
            try:
                actual_sha = sha256_file(data_path)
            except FileNotFoundError:
                raise ServiceError(
                    410,
                    "file_deleted",
                    "the upload data is no longer available",
                    commit=True,
                ) from None
            except OSError as exc:
                raise ServiceError(507, "storage_read_failed", f"could not read upload: {exc}") from exc
            if actual_sha != row["sha256"]:
                raise ServiceError(
                    422,
                    "sha256_mismatch",
                    "the assembled upload does not match the declared SHA-256",
                    details={"expected_sha256": row["sha256"], "actual_sha256": actual_sha},
                    commit=True,
                )

            # Create the immutable link *before* committing the completed state.
            # A committed "completed" row therefore always has readable bytes.
            # If the commit rolls back, the link is an orphan and maintenance
            # removes it (likewise if the process dies before the commit).
            file_id = uuid.uuid4().hex
            try:
                self.storage.publish_upload(upload_id, file_id)
            except OSError as exc:
                raise ServiceError(
                    507,
                    "storage_write_failed",
                    f"could not publish file: {exc}",
                    commit=True,
                ) from exc

            tenant = self._tenant(tx.conn, tenant_id)
            if int(tenant["reserved_bytes"]) < total:
                raise ServiceError(500, "accounting_inconsistent", "reservation is smaller than the upload")
            tx.conn.execute(
                "UPDATE tenants SET reserved_bytes = reserved_bytes - ?, used_bytes = used_bytes + ? "
                "WHERE tenant_id=?",
                (total, total, tenant_id),
            )
            tx.conn.execute(
                "UPDATE uploads SET state='completed', finished_now=?, file_id=? WHERE upload_id=?",
                (now, file_id, upload_id),
            )
            tx.conn.execute(
                "INSERT INTO files"
                "(file_id, tenant_id, upload_id, size_bytes, sha256, state, created_now, "
                " cleanup_marked_now, created_at) "
                "VALUES (?, ?, ?, ?, ?, 'completed', ?, NULL, ?)",
                (file_id, tenant_id, upload_id, total, actual_sha, now, utcnow_iso()),
            )
            tx.after_commit(self.storage.remove_upload_dir, upload_id)

            file_row = self._file_row(tx.conn, tenant_id, file_id)
            body = self._file_body(file_row)
            self._store_idempotency(tx.conn, idem, 200, body)
            return 200, body

    def cancel_upload(
        self,
        tenant_id: str,
        upload_id: str,
        *,
        now: int,
        idem: Idempotency | None = None,
    ) -> tuple[int, dict[str, Any]]:
        with self.db.write_transaction() as tx:
            self._check_idempotency(tx.conn, idem)
            self._advance_time(tx.conn, tenant_id, now)
            self._expire_due(tx, tenant_id, now)
            row = self._upload_row(tx.conn, tenant_id, upload_id)
            if row["state"] == "cancelled":
                body = self._upload_status(tx.conn, row)
                self._store_idempotency(tx.conn, idem, 200, body)
                return 200, body
            if row["state"] == "expired":
                raise ServiceError(410, "upload_expired", "the upload already expired", commit=True)
            if row["state"] == "completed":
                raise ServiceError(
                    409,
                    "upload_completed",
                    "a completed upload cannot be cancelled",
                    commit=True,
                )

            total = int(row["total_bytes"])
            tx.conn.execute(
                "UPDATE uploads SET state='cancelled', finished_now=? WHERE upload_id=?",
                (now, upload_id),
            )
            tx.conn.execute(
                "UPDATE tenants SET reserved_bytes = reserved_bytes - ? WHERE tenant_id=?",
                (total, tenant_id),
            )
            tx.conn.execute("DELETE FROM upload_segments WHERE upload_id=?", (upload_id,))
            # Reclaim all real segment bytes.
            tx.after_commit(self.storage.remove_upload_dir, upload_id)
            row = self._upload_row(tx.conn, tenant_id, upload_id)
            body = self._upload_status(tx.conn, row)
            self._store_idempotency(tx.conn, idem, 200, body)
            return 200, body

    def get_upload(self, tenant_id: str, upload_id: str, now: int | None = None) -> dict[str, Any]:
        if now is None:
            with self.db.read_connection() as conn:
                self._tenant(conn, tenant_id)
                return self._upload_status(conn, self._upload_row(conn, tenant_id, upload_id))
        with self.db.write_transaction() as tx:
            self._advance_time(tx.conn, tenant_id, now)
            self._expire_due(tx, tenant_id, now)
            return self._upload_status(
                tx.conn, self._upload_row(tx.conn, tenant_id, upload_id)
            )

    # ------------------------------------------------------------------
    # Files / download
    # ------------------------------------------------------------------
    def get_file(self, tenant_id: str, file_id: str) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            self._tenant(conn, tenant_id)
            return self._file_body(self._file_row(conn, tenant_id, file_id))

    def open_download(self, tenant_id: str, file_id: str) -> DownloadHandle:
        with self.db.read_connection() as conn:
            self._tenant(conn, tenant_id)
            row = self._file_row(conn, tenant_id, file_id)
            if row["state"] != "completed":
                raise ServiceError(410, "file_pending_cleanup", "file is pending physical cleanup")
            path = self.storage.file_path(file_id)
            try:
                fileobj = open(path, "rb")
            except FileNotFoundError:
                raise ServiceError(410, "file_deleted", "file content is no longer available") from None
            upload = conn.execute(
                "SELECT filename, content_type FROM uploads WHERE upload_id=?",
                (row["upload_id"],),
            ).fetchone()
            return DownloadHandle(
                fileobj=fileobj,
                size_bytes=int(row["size_bytes"]),
                filename=None if upload is None else upload["filename"],
                content_type=None if upload is None else upload["content_type"],
                sha256=row["sha256"],
                file_id=file_id,
            )

    def mark_file_pending_cleanup(
        self,
        tenant_id: str,
        file_id: str,
        *,
        now: int,
        idem: Idempotency | None = None,
    ) -> tuple[int, dict[str, Any]]:
        with self.db.write_transaction() as tx:
            self._check_idempotency(tx.conn, idem)
            self._advance_time(tx.conn, tenant_id, now)
            self._expire_due(tx, tenant_id, now)
            row = self._file_row(tx.conn, tenant_id, file_id)
            if row["state"] == "pending_cleanup":
                body = self._file_body(row)
                self._store_idempotency(tx.conn, idem, 200, body)
                return 200, body

            refs = tx.conn.execute(
                "SELECT article_id FROM article_attachments WHERE file_id=? ORDER BY article_id",
                (file_id,),
            ).fetchall()
            if refs:
                raise ServiceError(
                    409,
                    "file_referenced",
                    "a file referenced by an article cannot be marked for cleanup",
                    details={"article_ids": [r["article_id"] for r in refs]},
                    commit=True,
                )
            retained_by = count_open_proposal_retention(tx.conn, file_id)
            if retained_by:
                # An open proposal preview still needs these bytes: removing the
                # formal reference must not push the file into cleanup.
                raise ServiceError(
                    409,
                    "file_retained_by_proposal",
                    "the file is still needed by an open revision proposal preview",
                    details={"open_proposal_count": retained_by},
                    commit=True,
                )
            tx.conn.execute(
                "UPDATE files SET state='pending_cleanup', cleanup_marked_now=? WHERE file_id=?",
                (now, file_id),
            )
            row = self._file_row(tx.conn, tenant_id, file_id)
            body = self._file_body(row)
            self._store_idempotency(tx.conn, idem, 200, body)
            return 200, body

    # ------------------------------------------------------------------
    # Articles
    # ------------------------------------------------------------------
    def create_article(
        self,
        tenant_id: str,
        *,
        article_id: str,
        title: str | None,
        now: int,
        idem: Idempotency | None = None,
    ) -> tuple[int, dict[str, Any]]:
        if not article_id or len(article_id) > 200:
            raise ServiceError(422, "invalid_article_id", "article_id must be 1..200 characters")
        with self.db.write_transaction() as tx:
            self._check_idempotency(tx.conn, idem)
            self._tenant(tx.conn, tenant_id)
            existing = tx.conn.execute(
                "SELECT * FROM articles WHERE article_id=?", (article_id,)
            ).fetchone()
            if existing is not None:
                if existing["tenant_id"] != tenant_id:
                    raise ServiceError(409, "article_id_conflict", "article belongs to another tenant")
                self._advance_time(tx.conn, tenant_id, now)
                body = self._article_body(tx.conn, existing)
                self._store_idempotency(tx.conn, idem, 200, body)
                return 200, body
            self._advance_time(tx.conn, tenant_id, now)
            stamp = utcnow_iso()
            tx.conn.execute(
                "INSERT INTO articles(article_id, tenant_id, revision, title, last_change_hash, created_at, updated_at) "
                "VALUES (?, ?, 1, ?, NULL, ?, ?)",
                (article_id, tenant_id, title, stamp, stamp),
            )
            article = tx.conn.execute(
                "SELECT * FROM articles WHERE article_id=?", (article_id,)
            ).fetchone()
            body = self._article_body(tx.conn, article)
            self._store_idempotency(tx.conn, idem, 201, body)
            return 201, body

    def get_article(self, tenant_id: str, article_id: str) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            self._tenant(conn, tenant_id)
            return self._article_body(conn, self._article_row(conn, tenant_id, article_id))

    @staticmethod
    def _article_row(conn: sqlite3.Connection, tenant_id: str, article_id: str) -> sqlite3.Row:
        article = conn.execute(
            "SELECT * FROM articles WHERE article_id=? AND tenant_id=?",
            (article_id, tenant_id),
        ).fetchone()
        if article is None:
            raise ServiceError(
                404, "article_not_found", f"article {article_id!r} does not exist", commit=True
            )
        return article

    def delete_article(
        self,
        tenant_id: str,
        article_id: str,
        *,
        expected_revision: int | None,
        now: int,
        idem: Idempotency | None = None,
    ) -> tuple[int, dict[str, Any]]:
        """Delete an article, releasing its references (never the file bytes).

        Files keep their ``completed`` state and stay usable by other articles;
        an unreferenced file still requires an explicit pending-cleanup step.
        """
        with self.db.write_transaction() as tx:
            self._check_idempotency(tx.conn, idem)
            self._advance_time(tx.conn, tenant_id, now)
            self._expire_due(tx, tenant_id, now)
            article = self._article_row(tx.conn, tenant_id, article_id)
            if expected_revision is not None and int(article["revision"]) != expected_revision:
                raise ServiceError(
                    409,
                    "revision_conflict",
                    "the article revision does not match expected_revision",
                    details={
                        "current_revision": int(article["revision"]),
                        "expected_revision": expected_revision,
                    },
                    commit=True,
                )
            tx.conn.execute("DELETE FROM article_attachments WHERE article_id=?", (article_id,))
            # Closing the article immediately closes every open proposal, in the
            # same serial transaction.  If the article id is ever reused, the old
            # proposals stay closed and can neither be previewed nor merged.
            closed = self.proposals.close_open_for_article(tx, tenant_id, article_id, now)
            tx.conn.execute("DELETE FROM articles WHERE article_id=?", (article_id,))
            body = {
                "article_id": article_id,
                "tenant_id": tenant_id,
                "deleted": True,
                "closed_proposals": closed,
            }
            self._store_idempotency(tx.conn, idem, 200, body)
            return 200, body

    def replace_article_attachments(
        self,
        tenant_id: str,
        article_id: str,
        *,
        expected_revision: int,
        file_ids: list[str],
        now: int,
        idem: Idempotency | None = None,
    ) -> tuple[int, dict[str, Any]]:
        if not isinstance(expected_revision, int) or isinstance(expected_revision, bool) or expected_revision < 1:
            raise ServiceError(422, "invalid_revision", "expected_revision must be a positive integer")
        if not isinstance(file_ids, list) or any(not isinstance(f, str) for f in file_ids):
            raise ServiceError(422, "invalid_file_list", "file_ids must be a list of strings")
        if len(set(file_ids)) != len(file_ids):
            raise ServiceError(422, "duplicate_file_ids", "file_ids must not contain duplicates")
        change_hash = hashlib.sha256(json_text(file_ids).encode("utf-8")).hexdigest()

        with self.db.write_transaction() as tx:
            self._check_idempotency(tx.conn, idem)
            self._advance_time(tx.conn, tenant_id, now)
            self._expire_due(tx, tenant_id, now)
            article = self._article_row(tx.conn, tenant_id, article_id)

            current_revision = int(article["revision"])
            if current_revision != expected_revision:
                # A lost response can be retried with the same expected revision;
                # if the last committed change is exactly this request, replay it.
                if (
                    current_revision == expected_revision + 1
                    and article["last_change_hash"] == change_hash
                ):
                    body = self._article_body(tx.conn, article)
                    self._store_idempotency(tx.conn, idem, 200, body)
                    return 200, body
                raise ServiceError(
                    409,
                    "revision_conflict",
                    "the article revision does not match expected_revision",
                    details={"current_revision": current_revision, "expected_revision": expected_revision},
                    commit=True,
                )

            validated: list[sqlite3.Row] = []
            for file_id in file_ids:
                file_row = tx.conn.execute(
                    "SELECT * FROM files WHERE file_id=? AND tenant_id=?",
                    (file_id, tenant_id),
                ).fetchone()
                if file_row is None:
                    raise ServiceError(
                        422,
                        "attachment_unavailable",
                        "every referenced file must be a completed file of the same tenant",
                        details={"file_id": file_id},
                        commit=True,
                    )
                if file_row["state"] != "completed":
                    raise ServiceError(
                        409,
                        "attachment_pending_cleanup",
                        "a file pending cleanup cannot be newly referenced",
                        details={"file_id": file_id},
                        commit=True,
                    )
                validated.append(file_row)

            old_refs = tx.conn.execute(
                "SELECT file_id FROM article_attachments WHERE article_id=?", (article_id,)
            ).fetchall()
            del old_refs  # old files remain completed and reusable by other articles

            tx.conn.execute("DELETE FROM article_attachments WHERE article_id=?", (article_id,))
            tx.conn.executemany(
                "INSERT INTO article_attachments(article_id, file_id, position) VALUES (?, ?, ?)",
                [(article_id, file_id, pos) for pos, file_id in enumerate(file_ids)],
            )
            new_revision = current_revision + 1
            tx.conn.execute(
                "UPDATE articles SET revision=?, last_change_hash=?, updated_at=? WHERE article_id=?",
                (new_revision, change_hash, utcnow_iso(), article_id),
            )
            article = tx.conn.execute(
                "SELECT * FROM articles WHERE article_id=?", (article_id,)
            ).fetchone()
            body = self._article_body(tx.conn, article)
            self._store_idempotency(tx.conn, idem, 200, body)
            return 200, body

    # ------------------------------------------------------------------
    # Maintenance / cleanup
    # ------------------------------------------------------------------
    def cleanup(self, now: int | None = None) -> dict[str, Any]:
        """Repeatable physical cleanup.

        * optionally advances every tenant's simulated clock and expires due uploads;
        * deletes unreferenced files already in ``pending_cleanup`` and releases
          their logical capacity;
        * removes upload directories whose upload is no longer pending;
        * removes orphan files (e.g. hard links created just before a crash) and
          ``.tmp`` leftovers.
        """
        if now is not None and (not isinstance(now, int) or isinstance(now, bool)):
            raise ServiceError(422, "invalid_now", "now must be an integer simulated timestamp")

        expired_uploads = 0
        deleted_file_ids: list[str] = []
        upload_dirs_to_remove: list[str] = []
        orphan_files_to_remove: list[str] = []
        tmp_files_to_remove: list[str] = []
        freed_bytes = 0
        skipped_referenced = 0

        with self.db.write_transaction() as tx:
            conn = tx.conn
            if now is not None:
                tenants = conn.execute("SELECT tenant_id, simulated_now FROM tenants").fetchall()
                for tenant in tenants:
                    if now < int(tenant["simulated_now"]):
                        continue
                    conn.execute(
                        "UPDATE tenants SET simulated_now=? WHERE tenant_id=?",
                        (now, tenant["tenant_id"]),
                    )
                    expired = self._expire_due(tx, tenant["tenant_id"], now)
                    expired_uploads += len(expired)

            db_file_ids = {
                r["file_id"] for r in conn.execute("SELECT file_id FROM files").fetchall()
            }
            pending = conn.execute(
                "SELECT * FROM files WHERE state='pending_cleanup' ORDER BY file_id"
            ).fetchall()
            for file_row in pending:
                ref_count = conn.execute(
                    "SELECT COUNT(*) AS n FROM article_attachments WHERE file_id=?",
                    (file_row["file_id"],),
                ).fetchone()["n"]
                retained_count = count_open_proposal_retention(conn, file_row["file_id"])
                if ref_count or retained_count:
                    # Defensive: a referenced or preview-retained file must never
                    # be physically removed and its capacity must stay reserved.
                    skipped_referenced += 1
                    continue
                deleted_file_ids.append(file_row["file_id"])
                freed_bytes += int(file_row["size_bytes"])
                conn.execute(
                    "UPDATE tenants SET used_bytes = used_bytes - ? WHERE tenant_id=?",
                    (int(file_row["size_bytes"]), file_row["tenant_id"]),
                )
                conn.execute("DELETE FROM files WHERE file_id=?", (file_row["file_id"],))

            pending_upload_ids = {
                r["upload_id"]
                for r in conn.execute("SELECT upload_id FROM uploads WHERE state='pending'").fetchall()
            }
            for directory in self.storage.iter_upload_dirs():
                if directory.name not in pending_upload_ids:
                    upload_dirs_to_remove.append(directory.name)

            to_delete = set(deleted_file_ids)
            for file_id, path in self.storage.iter_stored_file_ids():
                if file_id == "":
                    tmp_files_to_remove.append(str(path))
                elif file_id not in db_file_ids and file_id not in to_delete:
                    orphan_files_to_remove.append(file_id)

            for file_id in deleted_file_ids:
                tx.after_commit(self.storage.remove_file, file_id)
            for upload_id in upload_dirs_to_remove:
                tx.after_commit(self.storage.remove_upload_dir, upload_id)
            for file_id in orphan_files_to_remove:
                tx.after_commit(self.storage.remove_file, file_id)
            for path in tmp_files_to_remove:
                tx.after_commit(self._remove_path, path)

        return {
            "expired_uploads": expired_uploads,
            "deleted_files": len(deleted_file_ids),
            "freed_bytes": freed_bytes,
            "removed_upload_dirs": len(upload_dirs_to_remove),
            "removed_orphan_files": len(orphan_files_to_remove),
            "removed_temp_files": len(tmp_files_to_remove),
            "skipped_referenced_files": skipped_referenced,
        }

    @staticmethod
    def _remove_path(path: str) -> None:
        from pathlib import Path

        try:
            Path(path).unlink()
        except FileNotFoundError:
            pass
