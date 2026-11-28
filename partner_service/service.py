"""Business logic of the partner publication inbox.

Fencing model
-------------
For every ``(tenant_id, article_no)`` the platform assigns a strictly
increasing ``seq``.  A request whose ``seq`` is not greater than the seq
already durably applied is rejected with ``409 stale_seq``.  Consequently:

* an out-of-order or replayed old publication can never overwrite a newer one;
* after a withdrawal (which itself carries a seq), an old publication replay
  cannot make the article reappear;
* the rule is enforced inside the same ``BEGIN IMMEDIATE`` transaction that
  performs the swap, so there is exactly one serialized winner.

Atomic visibility
-----------------
A publication becomes visible only when *every* manifest entry already has an
ingested blob whose length and SHA-256 match the manifest.  The publication
row and its ordered attachment rows are replaced in one transaction; if the
manifest cannot be validated nothing changes and the previously published
revision stays readable.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import uuid
from dataclasses import dataclass
from datetime import datetime, timezone
from typing import Any, BinaryIO

from .db import Database
from .errors import ServiceError
from .storage import PartnerStorage

log = logging.getLogger(__name__)


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


def json_text(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


@dataclass
class DownloadHandle:
    fileobj: BinaryIO
    size_bytes: int
    sha256: str
    filename: str | None
    content_type: str | None


class Replay(Exception):
    """Raised when a stored idempotent response must be returned."""

    def __init__(self, status_code: int, body: dict[str, Any]) -> None:
        super().__init__("idempotent replay")
        self.status_code = status_code
        self.body = body


class BlobIngestSession:
    """A streaming blob upload held outside any database transaction.

    The HTTP layer feeds fixed-size chunks with :meth:`write` (each call runs
    in a worker thread).  Only :meth:`commit` opens a short write transaction,
    so very large attachments never hold the SQLite write lock and never
    accumulate in memory.
    """

    def __init__(
        self,
        service: "PartnerService",
        blob_key: str,
        declared_size: int,
        declared_sha256: str,
        *,
        already_exists: dict[str, Any] | None = None,
    ) -> None:
        self.service = service
        self.blob_key = blob_key
        self.declared_size = declared_size
        self.declared_sha256 = declared_sha256
        self.already_exists = already_exists
        self._fd = None
        self._digest = hashlib.sha256()
        self._size = 0
        self._aborted = False

    def write(self, chunk: bytes) -> None:
        if self._fd is None:
            path = self.service.storage.temp_path(self.blob_key)
            path.parent.mkdir(parents=True, exist_ok=True)
            self._fd = open(path, "wb", buffering=0)
        os.write(self._fd.fileno(), chunk)
        self._digest.update(chunk)
        self._size += len(chunk)

    def abort(self) -> None:
        self._close()
        self._aborted = True
        self.service.storage.discard_temp(self.blob_key)

    def _close(self) -> None:
        if self._fd is not None:
            os.fsync(self._fd.fileno())
            self._fd.close()
            self._fd = None

    def commit(
        self, request_id: str | None, request_hash: str | None
    ) -> tuple[int, dict[str, Any]]:
        if self._aborted:
            raise ServiceError(422, "blob_aborted", "the upload was aborted before commit")
        self._close()
        if self._size != self.declared_size:
            self.service.storage.discard_temp(self.blob_key)
            raise ServiceError(
                422,
                "blob_length_mismatch",
                "received byte count does not match the declared length",
                details={"declared_bytes": self.declared_size, "received_bytes": self._size},
            )
        actual_sha = self._digest.hexdigest()
        if actual_sha != self.declared_sha256:
            self.service.storage.discard_temp(self.blob_key)
            raise ServiceError(
                422,
                "blob_sha256_mismatch",
                "the streamed bytes do not match the declared SHA-256",
                details={"declared_sha256": self.declared_sha256, "actual_sha256": actual_sha},
            )
        storage = self.service.storage
        db = self.service.db
        with db.write_transaction() as tx:
            conn = tx.conn
            if request_id is not None:
                self.service._check_ledger(conn, request_id, request_hash or "", "blob")
            row = conn.execute(
                "SELECT * FROM blobs WHERE blob_key=?", (self.blob_key,)
            ).fetchone()
            if row is not None:
                # A lost-response retry already committed the bytes.
                storage.discard_temp(self.blob_key)
                if (
                    int(row["size_bytes"]) != self.declared_size
                    or row["sha256"] != self.declared_sha256
                ):
                    raise ServiceError(
                        409,
                        "blob_key_conflict",
                        "blob_key already exists with different length or digest",
                    )
                body = self.service._blob_body(row)
                self.service._store_ledger(
                    conn, request_id, "blob", request_hash or "", 200, body
                )
                return 200, body
            storage.commit_temp(self.blob_key)
            conn.execute(
                "INSERT INTO blobs(blob_key, size_bytes, sha256, refcount, created_at) "
                "VALUES (?, ?, ?, 0, ?)",
                (self.blob_key, self.declared_size, self.declared_sha256, utcnow_iso()),
            )
            row = conn.execute(
                "SELECT * FROM blobs WHERE blob_key=?", (self.blob_key,)
            ).fetchone()
            body = self.service._blob_body(row)
            self.service._store_ledger(conn, request_id, "blob", request_hash or "", 201, body)
            return 201, body


class PartnerService:
    def __init__(self, db: Database, storage: PartnerStorage) -> None:
        self.db = db
        self.storage = storage

    def initialize(self) -> dict[str, int]:
        self.db.initialize()
        self.storage.ensure_layout()
        return self.recover()

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------
    def recover(self) -> dict[str, int]:
        """Sweep partial uploads and blob files with no database row."""
        removed_temps = self.storage.remove_temp_orphans()
        removed_orphans = 0
        with self.db.read_connection() as conn:
            known = {r["blob_key"] for r in conn.execute("SELECT blob_key FROM blobs")}
        for blob_key in list(self.storage.iter_stored_blob_keys()):
            if blob_key not in known:
                self.storage.remove_blob(blob_key)
                removed_orphans += 1
        return {"removed_temp_files": removed_temps, "removed_orphan_blobs": removed_orphans}

    # ------------------------------------------------------------------
    # Idempotency ledger
    # ------------------------------------------------------------------
    def _check_ledger(self, conn, request_id: str | None, request_hash: str, kind: str) -> None:
        if not request_id:
            return
        row = conn.execute(
            "SELECT kind, request_hash, status_code, response_json "
            "FROM request_ledger WHERE request_id=?",
            (request_id,),
        ).fetchone()
        if row is None:
            return
        if row["kind"] != kind or row["request_hash"] != request_hash:
            raise ServiceError(
                409,
                "request_id_reuse",
                "the request id was already used with different parameters",
                details={"request_id": request_id},
            )
        raise Replay(int(row["status_code"]), json.loads(row["response_json"]))

    def _store_ledger(
        self,
        conn,
        request_id: str | None,
        kind: str,
        request_hash: str,
        status_code: int,
        body: dict[str, Any],
    ) -> None:
        if not request_id:
            return
        conn.execute(
            "INSERT OR REPLACE INTO request_ledger"
            "(request_id, kind, request_hash, status_code, response_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?)",
            (request_id, kind, request_hash, status_code, json_text(body), utcnow_iso()),
        )

    # ------------------------------------------------------------------
    # Blob ingestion (streaming, bounded memory)
    # ------------------------------------------------------------------
    def begin_blob_ingest(
        self, blob_key: str, declared_size: int, declared_sha256: str
    ) -> BlobIngestSession:
        """Validate headers and start a streaming ingest session.

        If the blob is already stored with the same declared identity the
        returned session carries ``already_exists`` so the caller can answer
        immediately without consuming the request body stream.
        """
        if not blob_key or len(blob_key) > 200:
            raise ServiceError(422, "invalid_blob_key", "blob_key must be 1..200 characters")
        if not isinstance(declared_size, int) or isinstance(declared_size, bool) or declared_size < 0:
            raise ServiceError(422, "invalid_size", "size_bytes must be a non-negative integer")
        declared_sha256 = (declared_sha256 or "").lower()
        if len(declared_sha256) != 64:
            raise ServiceError(422, "invalid_sha256", "sha256 must be 64 hexadecimal characters")

        with self.db.read_connection() as conn:
            existing = conn.execute(
                "SELECT * FROM blobs WHERE blob_key=?", (blob_key,)
            ).fetchone()
        if existing is not None:
            if int(existing["size_bytes"]) != declared_size or existing["sha256"] != declared_sha256:
                raise ServiceError(
                    409,
                    "blob_key_conflict",
                    "blob_key already exists with different length or digest",
                )
            return BlobIngestSession(
                self,
                blob_key,
                declared_size,
                declared_sha256,
                already_exists=self._blob_body(existing),
            )
        return BlobIngestSession(self, blob_key, declared_size, declared_sha256)

    @staticmethod
    def _blob_body(row) -> dict[str, Any]:
        return {
            "blob_key": row["blob_key"],
            "size_bytes": int(row["size_bytes"]),
            "sha256": row["sha256"],
            "refcount": int(row["refcount"]),
        }

    # ------------------------------------------------------------------
    # Publication / withdrawal
    # ------------------------------------------------------------------
    def _fence_check(self, conn, tenant_id: str, article_no: str, seq: int) -> None:
        row = conn.execute(
            "SELECT seq FROM publications WHERE tenant_id=? AND article_no=?",
            (tenant_id, article_no),
        ).fetchone()
        if row is not None and int(row["seq"]) >= seq:
            raise ServiceError(
                409,
                "stale_seq",
                "a request with an equal or newer sequence is already in effect",
                details={
                    "tenant_id": tenant_id,
                    "article_no": article_no,
                    "incoming_seq": seq,
                    "current_seq": int(row["seq"]),
                },
            )

    def publish(
        self,
        *,
        tenant_id: str,
        article_no: str,
        seq: int,
        title: str | None,
        generation_id: str,
        manifest: list[dict[str, Any]],
        request_id: str,
    ) -> tuple[int, dict[str, Any]]:
        self._validate_seq(seq)
        self._validate_manifest(manifest)
        request_hash = json_text(
            {
                "tenant_id": tenant_id,
                "article_no": article_no,
                "seq": seq,
                "title": title,
                "generation_id": generation_id,
                "manifest": manifest,
            }
        )

        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._check_ledger(conn, request_id, request_hash, "publish")
            self._fence_check(conn, tenant_id, article_no, seq)

            # Validate every entry against an ingested blob *before* touching
            # the visible publication rows.
            validated: list[dict[str, Any]] = []
            seen_keys: set[str] = set()
            for position, entry in enumerate(manifest):
                if int(entry["position"]) != position:
                    raise ServiceError(
                        422,
                        "invalid_manifest",
                        "manifest positions must be a dense 0-based ordering",
                        details={"expected_position": position, "got": entry["position"]},
                    )
                blob = conn.execute(
                    "SELECT * FROM blobs WHERE blob_key=?", (entry["blob_key"],)
                ).fetchone()
                if blob is None:
                    raise ServiceError(
                        422,
                        "blob_not_ingested",
                        "every manifest blob must be fully uploaded before publication",
                        details={"blob_key": entry["blob_key"]},
                    )
                if (
                    int(blob["size_bytes"]) != int(entry["size_bytes"])
                    or blob["sha256"] != entry["sha256"].lower()
                ):
                    raise ServiceError(
                        422,
                        "manifest_blob_mismatch",
                        "manifest length/digest does not match the ingested blob",
                        details={"blob_key": entry["blob_key"]},
                    )
                if entry["blob_key"] not in seen_keys:
                    validated.append(entry)
                    seen_keys.add(entry["blob_key"])

            self._detach_current(tx, tenant_id, article_no)

            stamp = utcnow_iso()
            conn.execute(
                "INSERT INTO publications"
                "(tenant_id, article_no, state, seq, title, generation_id, manifest_json, "
                " published_at, updated_at) "
                "VALUES (?, ?, 'published', ?, ?, ?, ?, ?, ?) "
                "ON CONFLICT(tenant_id, article_no) DO UPDATE SET "
                " state='published', seq=excluded.seq, title=excluded.title, "
                " generation_id=excluded.generation_id, manifest_json=excluded.manifest_json, "
                " updated_at=excluded.updated_at",
                (
                    tenant_id,
                    article_no,
                    seq,
                    title,
                    generation_id,
                    json_text(manifest),
                    stamp,
                    stamp,
                ),
            )
            conn.executemany(
                "INSERT INTO publication_attachments"
                "(tenant_id, article_no, position, blob_key, filename, content_type, size_bytes, sha256) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                [
                    (
                        tenant_id,
                        article_no,
                        position,
                        entry["blob_key"],
                        entry.get("filename"),
                        entry.get("content_type"),
                        int(entry["size_bytes"]),
                        entry["sha256"].lower(),
                    )
                    for position, entry in enumerate(manifest)
                ],
            )
            for entry in validated:
                conn.execute(
                    "UPDATE blobs SET refcount = refcount + 1 WHERE blob_key=?",
                    (entry["blob_key"],),
                )

            body = self._article_body(
                conn,
                conn.execute(
                    "SELECT * FROM publications WHERE tenant_id=? AND article_no=?",
                    (tenant_id, article_no),
                ).fetchone(),
            )
            self._store_ledger(conn, request_id, "publish", request_hash, 200, body)
            return 200, body

    def withdraw(
        self,
        *,
        tenant_id: str,
        article_no: str,
        seq: int,
        request_id: str,
    ) -> tuple[int, dict[str, Any]]:
        self._validate_seq(seq)
        request_hash = json_text(
            {"tenant_id": tenant_id, "article_no": article_no, "seq": seq, "kind": "withdraw"}
        )
        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._check_ledger(conn, request_id, request_hash, "withdraw")
            self._fence_check(conn, tenant_id, article_no, seq)

            self._detach_current(tx, tenant_id, article_no)
            stamp = utcnow_iso()
            generation_id = uuid.uuid4().hex
            conn.execute(
                "INSERT INTO publications"
                "(tenant_id, article_no, state, seq, title, generation_id, manifest_json, "
                " published_at, updated_at) "
                "VALUES (?, ?, 'withdrawn', ?, NULL, ?, NULL, ?, ?) "
                "ON CONFLICT(tenant_id, article_no) DO UPDATE SET "
                " state='withdrawn', seq=excluded.seq, title=NULL, "
                " generation_id=excluded.generation_id, manifest_json=NULL, "
                " updated_at=excluded.updated_at",
                (tenant_id, article_no, seq, generation_id, stamp, stamp),
            )
            body = self._article_body(
                conn,
                conn.execute(
                    "SELECT * FROM publications WHERE tenant_id=? AND article_no=?",
                    (tenant_id, article_no),
                ).fetchone(),
            )
            self._store_ledger(conn, request_id, "withdraw", request_hash, 200, body)
            return 200, body

    def _detach_current(self, tx, tenant_id: str, article_no: str) -> None:
        """Drop the current generation's attachments and release blob refs.

        Blobs whose refcount reaches zero are physically removed after the
        transaction commits; the visible rows disappear at commit time.
        """
        conn = tx.conn
        current = conn.execute(
            "SELECT state FROM publications WHERE tenant_id=? AND article_no=?",
            (tenant_id, article_no),
        ).fetchone()
        if current is None or current["state"] != "published":
            # A withdrawn row has no attachment rows.
            conn.execute(
                "DELETE FROM publication_attachments WHERE tenant_id=? AND article_no=?",
                (tenant_id, article_no),
            )
            return
        old_entries = conn.execute(
            "SELECT blob_key FROM publication_attachments "
            "WHERE tenant_id=? AND article_no=?",
            (tenant_id, article_no),
        ).fetchall()
        reusable: set[str] = set()
        for row in old_entries:
            conn.execute(
                "UPDATE blobs SET refcount = refcount - 1 WHERE blob_key=?",
                (row["blob_key"],),
            )
            updated = conn.execute(
                "SELECT refcount FROM blobs WHERE blob_key=?", (row["blob_key"],)
            ).fetchone()
            if updated is not None and int(updated["refcount"]) <= 0 and row["blob_key"] not in reusable:
                reusable.add(row["blob_key"])
        conn.execute(
            "DELETE FROM publication_attachments WHERE tenant_id=? AND article_no=?",
            (tenant_id, article_no),
        )
        for blob_key in reusable:
            tx.after_commit(self.storage.remove_blob, blob_key)
            conn.execute("DELETE FROM blobs WHERE blob_key=? AND refcount <= 0", (blob_key,))

    @staticmethod
    def _validate_seq(seq: Any) -> None:
        if not isinstance(seq, int) or isinstance(seq, bool) or seq < 1:
            raise ServiceError(422, "invalid_seq", "seq must be a positive integer")

    @staticmethod
    def _validate_manifest(manifest: Any) -> None:
        if not isinstance(manifest, list):
            raise ServiceError(422, "invalid_manifest", "manifest must be a list")
        for position, entry in enumerate(manifest):
            if not isinstance(entry, dict):
                raise ServiceError(422, "invalid_manifest", "each manifest entry must be an object")
            if entry.get("position") != position:
                raise ServiceError(
                    422,
                    "invalid_manifest",
                    "manifest positions must be a dense 0-based ordering",
                    details={"expected_position": position, "got": entry.get("position")},
                )
            if not isinstance(entry.get("blob_key"), str) or not entry["blob_key"]:
                raise ServiceError(422, "invalid_manifest", "blob_key is required")
            if not isinstance(entry.get("size_bytes"), int) or isinstance(
                entry.get("size_bytes"), bool
            ):
                raise ServiceError(422, "invalid_manifest", "size_bytes must be an integer")
            if not isinstance(entry.get("sha256"), str) or len(entry["sha256"]) != 64:
                raise ServiceError(422, "invalid_manifest", "sha256 must be 64 hex characters")

    # ------------------------------------------------------------------
    # Reader side
    # ------------------------------------------------------------------
    def list_articles(self, tenant_id: str) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            rows = conn.execute(
                "SELECT * FROM publications WHERE tenant_id=? ORDER BY updated_at DESC",
                (tenant_id,),
            ).fetchall()
            return {
                "tenant_id": tenant_id,
                "articles": [self._article_summary(r) for r in rows],
            }

    def get_article(self, tenant_id: str, article_no: str) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM publications WHERE tenant_id=? AND article_no=?",
                (tenant_id, article_no),
            ).fetchone()
            if row is None:
                raise ServiceError(
                    404, "article_not_found", "the partner has never received this article"
                )
            return self._article_body(conn, row)

    def open_attachment(
        self, tenant_id: str, article_no: str, generation_id: str, position: int
    ) -> DownloadHandle:
        with self.db.read_connection() as conn:
            pub = conn.execute(
                "SELECT * FROM publications WHERE tenant_id=? AND article_no=?",
                (tenant_id, article_no),
            ).fetchone()
            if pub is None:
                raise ServiceError(404, "article_not_found", "unknown article")
            if pub["generation_id"] != generation_id:
                # A link minted for an older generation must not open new bytes
                # after a reprint or withdrawal.
                raise ServiceError(
                    410,
                    "generation_superseded",
                    "this download link belongs to a superseded or withdrawn generation",
                )
            if pub["state"] != "published":
                raise ServiceError(410, "article_withdrawn", "the article has been withdrawn")
            entry = conn.execute(
                "SELECT * FROM publication_attachments "
                "WHERE tenant_id=? AND article_no=? AND position=?",
                (tenant_id, article_no, position),
            ).fetchone()
            if entry is None:
                raise ServiceError(404, "attachment_not_found", "no attachment at this position")
            try:
                fileobj = self.storage.open_blob(entry["blob_key"])
            except FileNotFoundError:
                raise ServiceError(
                    500, "blob_missing", "the committed blob is not readable on disk"
                ) from None
            return DownloadHandle(
                fileobj=fileobj,
                size_bytes=int(entry["size_bytes"]),
                sha256=entry["sha256"],
                filename=entry["filename"],
                content_type=entry["content_type"],
            )

    def _article_summary(self, row) -> dict[str, Any]:
        return {
            "tenant_id": row["tenant_id"],
            "article_no": row["article_no"],
            "state": row["state"],
            "seq": int(row["seq"]),
            "title": row["title"],
            "generation_id": row["generation_id"],
            "updated_at": row["updated_at"],
        }

    def _article_body(self, conn, row) -> dict[str, Any]:
        body = self._article_summary(row)
        attachments: list[dict[str, Any]] = []
        if row["state"] == "published":
            entries = conn.execute(
                "SELECT * FROM publication_attachments "
                "WHERE tenant_id=? AND article_no=? ORDER BY position ASC",
                (row["tenant_id"], row["article_no"]),
            ).fetchall()
            for entry in entries:
                attachments.append(
                    {
                        "position": int(entry["position"]),
                        "blob_key": entry["blob_key"],
                        "filename": entry["filename"],
                        "content_type": entry["content_type"],
                        "size_bytes": int(entry["size_bytes"]),
                        "sha256": entry["sha256"],
                        "download_url": (
                            f"/v1/tenants/{row['tenant_id']}/articles/{row['article_no']}"
                            f"/generations/{row['generation_id']}"
                            f"/attachments/{int(entry['position'])}/content"
                        ),
                    }
                )
        body["published_at"] = row["published_at"]
        body["attachments"] = attachments
        return body

    # ------------------------------------------------------------------
    # Maintenance
    # ------------------------------------------------------------------
    def gc(self) -> dict[str, Any]:
        """Delete on-disk blobs that have no database row (crash leftovers)."""
        with self.db.read_connection() as conn:
            known = {r["blob_key"] for r in conn.execute("SELECT blob_key FROM blobs")}
        removed = 0
        for blob_key in list(self.storage.iter_stored_blob_keys()):
            if blob_key not in known:
                if self.storage.remove_blob(blob_key):
                    removed += 1
        return {"removed_orphan_blobs": removed}

    def stats(self) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            return {
                "publications": conn.execute("SELECT COUNT(*) AS n FROM publications").fetchone()["n"],
                "published": conn.execute(
                    "SELECT COUNT(*) AS n FROM publications WHERE state='published'"
                ).fetchone()["n"],
                "withdrawn": conn.execute(
                    "SELECT COUNT(*) AS n FROM publications WHERE state='withdrawn'"
                ).fetchone()["n"],
                "blobs": conn.execute("SELECT COUNT(*) AS n FROM blobs").fetchone()["n"],
                "requests": conn.execute("SELECT COUNT(*) AS n FROM request_ledger").fetchone()["n"],
            }
