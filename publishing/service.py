"""Accept-side logic of the externalization workflow.

Editor operations are accepted locally even when every partner is offline:
they are durably recorded in an outbox and a background syncer delivers them.
Acceptance of a publish *freezes* the accepted revision: its title, ordered
attachment list and real bytes are copied (streamed) into outbox-owned
storage inside the same accept operation, so the source article may be edited
or deleted immediately afterwards without affecting delivery.

Per ``(partner_id, tenant_id, article_no)`` each accepted operation gets a
strictly increasing ``seq`` which is the platform's fencing token on the
wire.  Only the latest intent is ever delivered; older unconfirmed rows are
marked ``superseded`` and their frozen bytes are reclaimed.
"""

from __future__ import annotations

import json
import logging
import uuid
from datetime import datetime, timezone
from typing import Any

from attachment_service.db import Database as AttachmentDatabase
from attachment_service.errors import ServiceError
from attachment_service.service import json_text

from .db import PublishingDatabase
from .storage import OutboxStorage

log = logging.getLogger(__name__)


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class PublishingService:
    def __init__(
        self,
        attachment_db: AttachmentDatabase,
        publishing_db: PublishingDatabase,
        storage: OutboxStorage,
        attachment_storage,
    ) -> None:
        self.attachment_db = attachment_db
        self.db = publishing_db
        self.storage = storage
        # Used only to resolve the immutable source file paths when freezing.
        self.attachment_storage = attachment_storage

    def initialize(self) -> dict[str, int]:
        self.db.initialize()
        self.storage.ensure_layout()
        return self.recover()

    # ------------------------------------------------------------------
    # Recovery
    # ------------------------------------------------------------------
    def recover(self) -> dict[str, int]:
        reset = 0
        reclaimed = 0
        with self.db.write_transaction() as tx:
            # A process killed mid-delivery leaves rows locked in_flight; the
            # partner's own idempotency ledger makes the retry safe.
            reset = tx.conn.execute(
                "UPDATE outbox SET state='queued', last_error="
                "'reset by restart while in_flight' WHERE state='in_flight'"
            ).rowcount
            tx.conn.execute(
                "UPDATE outbox SET next_attempt_at=NULL WHERE state='queued'"
            )

            # Remove frozen directories with no outbox row (accept crashed
            # after copying bytes but before its commit).
            live_dirs = {
                r["outbox_id"] for r in tx.conn.execute("SELECT outbox_id FROM outbox")
            }
            for outbox_id in list(self.storage.iter_outbox_dirs()):
                if outbox_id not in live_dirs:
                    tx.after_commit(self.storage.remove_outbox, outbox_id)
                    reclaimed += 1
        return {"reset_in_flight": reset, "removed_orphan_deliverables": reclaimed}

    # ------------------------------------------------------------------
    # Partner registry (preconfigured partner addresses)
    # ------------------------------------------------------------------
    def register_partner(self, partner_id: str, base_url: str) -> tuple[int, dict[str, Any]]:
        if not partner_id or len(partner_id) > 200:
            raise ServiceError(422, "invalid_partner_id", "partner_id must be 1..200 characters")
        if not base_url.startswith(("http://", "https://")):
            raise ServiceError(422, "invalid_base_url", "base_url must be an http(s) URL")
        with self.db.write_transaction() as tx:
            existing = tx.conn.execute(
                "SELECT * FROM partners WHERE partner_id=?", (partner_id,)
            ).fetchone()
            if existing is not None:
                tx.conn.execute(
                    "UPDATE partners SET base_url=? WHERE partner_id=?",
                    (base_url, partner_id),
                )
                status = 200
            else:
                tx.conn.execute(
                    "INSERT INTO partners(partner_id, base_url, created_at) VALUES (?, ?, ?)",
                    (partner_id, base_url.rstrip("/"), utcnow_iso()),
                )
                status = 201
            row = tx.conn.execute(
                "SELECT * FROM partners WHERE partner_id=?", (partner_id,)
            ).fetchone()
            return status, {"partner_id": row["partner_id"], "base_url": row["base_url"]}

    def list_partners(self) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            rows = conn.execute("SELECT * FROM partners ORDER BY partner_id").fetchall()
            return {"partners": [dict(r) for r in rows]}

    def _partner(self, conn, partner_id: str):
        row = conn.execute(
            "SELECT * FROM partners WHERE partner_id=?", (partner_id,)
        ).fetchone()
        if row is None:
            raise ServiceError(
                404,
                "partner_not_found",
                "the partner is not preconfigured on this platform",
                details={"partner_id": partner_id},
            )
        return row

    def load_partner_seed(self, seed: list[dict[str, Any]]) -> int:
        count = 0
        for entry in seed:
            self.register_partner(entry["partner_id"], entry["base_url"])
            count += 1
        return count

    # ------------------------------------------------------------------
    # Idempotent request ledger (editor-facing request ids)
    # ------------------------------------------------------------------
    def _check_request(self, conn, request_id: str, request_hash: str, kind: str) -> None:
        row = conn.execute(
            "SELECT kind, request_hash, status_code, response_json "
            "FROM publishing_requests WHERE request_id=?",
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
        raise _Replay(int(row["status_code"]), json.loads(row["response_json"]))

    def _peek_request(self, request_id: str, request_hash: str, kind: str) -> None:
        """Read-only pre-check usable before freezing source bytes.

        Raises ``_Replay`` for an exact resend and ``ServiceError`` for a
        request id reused with different parameters.
        """
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT kind, request_hash, status_code, response_json "
                "FROM publishing_requests WHERE request_id=?",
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
        raise _Replay(int(row["status_code"]), json.loads(row["response_json"]))

    def _store_request(
        self, conn, request_id: str, kind: str, request_hash: str,
        status_code: int, body: dict[str, Any],
        tenant_id: str, article_no: str, partner_id: str,
    ) -> None:
        conn.execute(
            "INSERT OR REPLACE INTO publishing_requests"
            "(request_id, tenant_id, article_no, partner_id, kind, request_hash, "
            " status_code, response_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?)",
            (
                request_id, tenant_id, article_no, partner_id, kind, request_hash,
                status_code, json_text(body), utcnow_iso(),
            ),
        )

    # ------------------------------------------------------------------
    # Editor: publish (freeze accepted revision)
    # ------------------------------------------------------------------
    def publish(
        self,
        *,
        request_id: str,
        tenant_id: str,
        article_no: str,
        expected_revision: int,
        partner_id: str,
    ) -> tuple[int, dict[str, Any]]:
        self._validate_request_id(request_id)
        if not isinstance(expected_revision, int) or isinstance(expected_revision, bool) or expected_revision < 1:
            raise ServiceError(422, "invalid_revision", "expected_revision must be a positive integer")
        request_hash = json_text(
            {
                "kind": "publish",
                "tenant_id": tenant_id,
                "article_no": article_no,
                "expected_revision": expected_revision,
                "partner_id": partner_id,
            }
        )
        # Reject a reused request id with different parameters *before*
        # touching the source article or freezing any bytes.  An exact replay
        # is answered here directly with the original acceptance.
        self._peek_request(request_id, request_hash, "publish")

        # Phase 1: read the current source revision and freeze its real bytes.
        # This happens outside any write transaction so streaming large
        # attachments never blocks editor writes on either database.
        with self.attachment_db.read_connection() as conn:
            article = conn.execute(
                "SELECT * FROM articles WHERE article_id=? AND tenant_id=?",
                (article_no, tenant_id),
            ).fetchone()
            if article is None:
                raise ServiceError(
                    404,
                    "article_not_found",
                    "the source article does not exist (or belongs to another tenant)",
                )
            current_revision = int(article["revision"])
            if current_revision != expected_revision:
                raise ServiceError(
                    409,
                    "revision_conflict",
                    "the article revision does not match expected_revision",
                    details={
                        "current_revision": current_revision,
                        "expected_revision": expected_revision,
                    },
                )
            attachment_rows = conn.execute(
                "SELECT f.file_id, f.size_bytes, f.sha256, u.filename, u.content_type, a.position "
                "FROM article_attachments a "
                "JOIN files f ON f.file_id = a.file_id "
                "LEFT JOIN uploads u ON u.upload_id = f.upload_id "
                "WHERE a.article_id=? ORDER BY a.position ASC",
                (article_no,),
            ).fetchall()

        outbox_id = uuid.uuid4().hex
        generation_id = uuid.uuid4().hex

        # Locate source bytes through the attachment service's own Storage
        # layout (its files/ tree is immutable once an upload completes).
        source_storage = self.attachment_storage
        manifest: list[dict[str, Any]] = []
        try:
            self.storage.prepare_staging(outbox_id)
            for row in attachment_rows:
                position = int(row["position"])
                source = source_storage.file_path(row["file_id"])
                target = self.storage.staging_blob(outbox_id, position)
                try:
                    self.storage.stream_copy(
                        source,
                        target,
                        expected_size=int(row["size_bytes"]),
                        expected_sha256=row["sha256"],
                    )
                except FileNotFoundError as exc:
                    raise ServiceError(
                        410,
                        "source_bytes_unavailable",
                        "an accepted attachment's bytes are no longer readable",
                        details={"file_id": row["file_id"]},
                    ) from exc
                except ValueError as exc:
                    raise ServiceError(
                        500, "freeze_failed", f"could not freeze attachment: {exc}"
                    ) from exc
                manifest.append(
                    {
                        "position": position,
                        "blob_key": f"{outbox_id}-{position}",
                        "filename": row["filename"],
                        "content_type": row["content_type"],
                        "size_bytes": int(row["size_bytes"]),
                        "sha256": row["sha256"],
                    }
                )
        except ServiceError:
            self.storage.discard_staging(outbox_id)
            raise

        # Phase 2: one short write transaction records the accepted operation.
        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._check_request(conn, request_id, request_hash, "publish")
            self._partner(conn, partner_id)

            seq_row = conn.execute(
                "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM outbox "
                "WHERE partner_id=? AND tenant_id=? AND article_no=?",
                (partner_id, tenant_id, article_no),
            ).fetchone()
            seq = int(seq_row["next_seq"])

            # Supersede everything still pending for this target; confirmed
            # history is retained for fencing, GC and late-reply handling.
            superseded = conn.execute(
                "SELECT outbox_id FROM outbox "
                "WHERE partner_id=? AND tenant_id=? AND article_no=? "
                "AND state IN ('queued','in_flight')",
                (partner_id, tenant_id, article_no),
            ).fetchall()
            for old in superseded:
                conn.execute(
                    "UPDATE outbox SET state='stale', last_error="
                    "'superseded by a newer accepted operation' WHERE outbox_id=?",
                    (old["outbox_id"],),
                )
                tx.after_commit(self.storage.remove_outbox, old["outbox_id"])

            self.storage.commit_staging(outbox_id, manifest)
            conn.execute(
                "INSERT INTO outbox"
                "(outbox_id, request_id, partner_id, tenant_id, article_no, kind, seq, state, "
                " title, generation_id, manifest_json, attempts, last_error, next_attempt_at, "
                " accepted_at, confirmed_at, recycled_at) "
                "VALUES (?, ?, ?, ?, ?, 'publish', ?, 'queued', ?, ?, ?, 0, NULL, NULL, ?, NULL, NULL)",
                (
                    outbox_id, request_id, partner_id, tenant_id, article_no, seq,
                    article["title"], generation_id, json_text(manifest), utcnow_iso(),
                ),
            )
            conn.executemany(
                "INSERT INTO outbox_blobs(outbox_id, position, blob_key) VALUES (?, ?, ?)",
                [(outbox_id, entry["position"], entry["blob_key"]) for entry in manifest],
            )
            body = self._request_body(
                conn,
                request_id=request_id,
                tenant_id=tenant_id,
                article_no=article_no,
                partner_id=partner_id,
                kind="publish",
                seq=seq,
                generation_id=generation_id,
                title=article["title"],
                manifest=manifest,
            )
            self._store_request(
                conn, request_id, "publish", request_hash, 202, body,
                tenant_id, article_no, partner_id,
            )
            return 202, body

    # ------------------------------------------------------------------
    # Editor: withdraw (works even if the source article was deleted)
    # ------------------------------------------------------------------
    def withdraw(
        self,
        *,
        request_id: str,
        tenant_id: str,
        article_no: str,
        partner_id: str,
    ) -> tuple[int, dict[str, Any]]:
        self._validate_request_id(request_id)
        request_hash = json_text(
            {
                "kind": "withdraw",
                "tenant_id": tenant_id,
                "article_no": article_no,
                "partner_id": partner_id,
            }
        )
        self._peek_request(request_id, request_hash, "withdraw")
        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._check_request(conn, request_id, request_hash, "withdraw")
            self._partner(conn, partner_id)
            seq = int(
                conn.execute(
                    "SELECT COALESCE(MAX(seq), 0) + 1 AS next_seq FROM outbox "
                    "WHERE partner_id=? AND tenant_id=? AND article_no=?",
                    (partner_id, tenant_id, article_no),
                ).fetchone()["next_seq"]
            )
            outbox_id = uuid.uuid4().hex
            generation_id = uuid.uuid4().hex

            superseded = conn.execute(
                "SELECT outbox_id FROM outbox "
                "WHERE partner_id=? AND tenant_id=? AND article_no=? "
                "AND state IN ('queued','in_flight')",
                (partner_id, tenant_id, article_no),
            ).fetchall()
            for old in superseded:
                conn.execute(
                    "UPDATE outbox SET state='stale', last_error="
                    "'superseded by a newer accepted operation' WHERE outbox_id=?",
                    (old["outbox_id"],),
                )
                tx.after_commit(self.storage.remove_outbox, old["outbox_id"])

            conn.execute(
                "INSERT INTO outbox"
                "(outbox_id, request_id, partner_id, tenant_id, article_no, kind, seq, state, "
                " title, generation_id, manifest_json, attempts, last_error, next_attempt_at, "
                " accepted_at, confirmed_at, recycled_at) "
                "VALUES (?, ?, ?, ?, ?, 'withdraw', ?, 'queued', NULL, ?, NULL, 0, NULL, NULL, "
                " ?, NULL, NULL)",
                (outbox_id, request_id, partner_id, tenant_id, article_no, seq,
                 generation_id, utcnow_iso()),
            )
            body = self._request_body(
                conn,
                request_id=request_id,
                tenant_id=tenant_id,
                article_no=article_no,
                partner_id=partner_id,
                kind="withdraw",
                seq=seq,
                generation_id=generation_id,
                title=None,
                manifest=None,
            )
            self._store_request(
                conn, request_id, "withdraw", request_hash, 202, body,
                tenant_id, article_no, partner_id,
            )
            return 202, body

    # ------------------------------------------------------------------
    # Editor: status and outbox inspection
    # ------------------------------------------------------------------
    def get_request(self, request_id: str) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT * FROM publishing_requests WHERE request_id=?", (request_id,)
            ).fetchone()
            if row is None:
                raise ServiceError(
                    404, "request_not_found", "no accepted operation carries this request id"
                )
            outbox = conn.execute(
                "SELECT * FROM outbox WHERE request_id=? ORDER BY seq DESC LIMIT 1",
                (request_id,),
            ).fetchone()
            body = json.loads(row["response_json"])
            body["delivery"] = self._delivery_body(outbox)
            return body

    def list_outbox(self, tenant_id: str, article_no: str | None = None) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            if article_no is None:
                rows = conn.execute(
                    "SELECT * FROM outbox WHERE tenant_id=? ORDER BY accepted_at DESC",
                    (tenant_id,),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT * FROM outbox WHERE tenant_id=? AND article_no=? "
                    "ORDER BY accepted_at DESC",
                    (tenant_id, article_no),
                ).fetchall()
            return {
                "tenant_id": tenant_id,
                "entries": [self._outbox_row_body(r) for r in rows],
            }

    # ------------------------------------------------------------------
    # Reclamation of confirmed, no-longer-needed deliverable copies
    # ------------------------------------------------------------------
    def gc(self) -> dict[str, Any]:
        """Reclaim confirmed outbox copies that need no further delivery.

        Delegates to :func:`recycle_confirmed` so the background syncer can
        run the same logic without a full service instance.
        """
        return recycle_confirmed(self.db, self.storage)

    # ------------------------------------------------------------------
    # Helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _validate_request_id(request_id: str) -> None:
        if not request_id or not isinstance(request_id, str) or len(request_id) > 200:
            raise ServiceError(422, "invalid_request_id", "request_id must be 1..200 characters")

    def _delivery_body(self, outbox) -> dict[str, Any]:
        if outbox is None:
            return {"state": "unknown"}
        state = outbox["state"]
        if state in ("confirmed", "recycled"):
            # Reclamation is an internal storage action; to the editor an
            # accepted-and-confirmed operation remains "confirmed".
            sync_state = "confirmed"
        elif state in ("queued", "in_flight"):
            sync_state = "waiting_sync"
        else:
            sync_state = state
        return {
            "state": sync_state,
            "outbox_id": outbox["outbox_id"],
            "seq": int(outbox["seq"]),
            "attempts": int(outbox["attempts"]),
            "last_error": outbox["last_error"],
            "confirmed_at": outbox["confirmed_at"],
            "recycled_at": outbox["recycled_at"],
        }

    def _request_body(
        self,
        conn,
        *,
        request_id: str,
        tenant_id: str,
        article_no: str,
        partner_id: str,
        kind: str,
        seq: int,
        generation_id: str,
        title: str | None,
        manifest: list[dict[str, Any]] | None,
    ) -> dict[str, Any]:
        outbox = conn.execute(
            "SELECT * FROM outbox WHERE request_id=? AND seq=?", (request_id, seq)
        ).fetchone()
        return {
            "request_id": request_id,
            "tenant_id": tenant_id,
            "article_no": article_no,
            "partner_id": partner_id,
            "kind": kind,
            "accepted": True,
            "delivery": self._delivery_body(outbox),
            "frozen": {
                "generation_id": generation_id,
                "title": title,
                "attachments": manifest or [],
            },
        }

    def _outbox_row_body(self, row) -> dict[str, Any]:
        return {
            "outbox_id": row["outbox_id"],
            "request_id": row["request_id"],
            "partner_id": row["partner_id"],
            "tenant_id": row["tenant_id"],
            "article_no": row["article_no"],
            "kind": row["kind"],
            "seq": int(row["seq"]),
            "state": row["state"],
            "title": row["title"],
            "generation_id": row["generation_id"],
            "manifest": json.loads(row["manifest_json"]) if row["manifest_json"] else [],
            "attempts": int(row["attempts"]),
            "last_error": row["last_error"],
            "accepted_at": row["accepted_at"],
            "confirmed_at": row["confirmed_at"],
            "recycled_at": row["recycled_at"],
        }



class _Replay(Exception):
    """Internal control-flow exception for stored idempotent replies."""

    def __init__(self, status_code: int, body: dict[str, Any]) -> None:
        super().__init__("idempotent replay")
        self.status_code = status_code
        self.body = body


def recycle_confirmed(db: PublishingDatabase, storage: OutboxStorage) -> dict[str, Any]:
    """Reclaim confirmed outbox copies that need no further delivery.

    A row is reclaimable when a newer outbox row for the same target is
    already confirmed (the partner durably holds the latest intent, so the
    older frozen copy can never be sent again), or when the latest confirmed
    row is a withdrawal (it owns no bytes).  Metadata stays in place so a late
    reply can still be interpreted correctly.
    """
    recycled_rows = 0
    removed_dirs = 0
    with db.write_transaction() as tx:
        conn = tx.conn
        latest = conn.execute(
            "SELECT partner_id, tenant_id, article_no, MAX(seq) AS max_seq "
            "FROM outbox WHERE state='confirmed' GROUP BY partner_id, tenant_id, article_no"
        ).fetchall()
        for target in latest:
            old_rows = conn.execute(
                "SELECT outbox_id, kind FROM outbox "
                "WHERE partner_id=? AND tenant_id=? AND article_no=? AND seq < ? "
                "AND state='confirmed' AND recycled_at IS NULL",
                (target["partner_id"], target["tenant_id"],
                 target["article_no"], int(target["max_seq"])),
            ).fetchall()
            for row in old_rows:
                conn.execute(
                    "UPDATE outbox SET state='recycled', recycled_at=? WHERE outbox_id=?",
                    (utcnow_iso(), row["outbox_id"]),
                )
                recycled_rows += 1
                if row["kind"] == "publish":
                    tx.after_commit(storage.remove_outbox, row["outbox_id"])
                    removed_dirs += 1

            newest = conn.execute(
                "SELECT * FROM outbox WHERE partner_id=? AND tenant_id=? AND article_no=? "
                "AND seq=? AND state='confirmed' AND recycled_at IS NULL",
                (target["partner_id"], target["tenant_id"],
                 target["article_no"], int(target["max_seq"])),
            ).fetchone()
            if newest is not None and newest["kind"] == "withdraw":
                conn.execute(
                    "UPDATE outbox SET state='recycled', recycled_at=? WHERE outbox_id=?",
                    (utcnow_iso(), newest["outbox_id"]),
                )
                recycled_rows += 1
    return {"recycled_rows": recycled_rows, "removed_deliverable_dirs": removed_dirs}
