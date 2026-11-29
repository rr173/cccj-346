"""Revision proposals: mergeable drafts over an article revision.

Two editors can start from the same article revision and independently draft
changes.  A proposal captures:

* the article revision it is based on (``base_revision``) and an immutable
  snapshot of the title/attachment order as it was *and* as the proposal would
  make it (previews therefore never drift when the formal article is edited);
* at most one operation (``replace``/``remove``) per original attachment,
  addressed by the original file id, plus an ordered list of appends;
* a retention row for every file an open preview still needs.

Retention integrates with the core service: a file retained by an open
proposal can neither be marked for cleanup nor physically deleted, so dropping
a formal reference never pushes a previewed file into cleanup or returns its
capacity.  Closing a proposal releases only its own claim; files still used by
the formal article or another preview stay available.

All mutations run inside one ``BEGIN IMMEDIATE`` transaction, which is also how
the article-edit / merge / close / cleanup concurrency requirement is met:
every committed result corresponds to some serial order.
"""

from __future__ import annotations

import hashlib
import json
import sqlite3
import uuid
from typing import Any

from .db import WriteTransaction
from .errors import ServiceError
from .proposal_common import (
    check_idempotency,
    require_completed_same_tenant_file,
    store_idempotency,
)
from .service import DownloadHandle, json_text, utcnow_iso


class ProposalService:
    def __init__(self, db, storage) -> None:
        self.db = db
        self.storage = storage

    # ------------------------------------------------------------------
    # Snapshot helpers
    # ------------------------------------------------------------------
    def _file_body(self, conn, file_id: str) -> dict[str, Any]:
        row = conn.execute("SELECT * FROM files WHERE file_id=?", (file_id,)).fetchone()
        if row is None:  # a deleted file in a closed proposal's history
            return {"file_id": file_id, "state": "deleted"}
        return {
            "file_id": row["file_id"],
            "tenant_id": row["tenant_id"],
            "upload_id": row["upload_id"],
            "size_bytes": int(row["size_bytes"]),
            "sha256": row["sha256"],
            "state": row["state"],
            "created_now": int(row["created_now"]),
            "cleanup_marked_now": (
                None
                if row["cleanup_marked_now"] is None
                else int(row["cleanup_marked_now"])
            ),
        }

    def _ordered_article_files(self, conn, article_id: str) -> list[str]:
        rows = conn.execute(
            "SELECT file_id FROM article_attachments WHERE article_id=? ORDER BY position ASC",
            (article_id,),
        ).fetchall()
        return [r["file_id"] for r in rows]

    def _snapshot(self, conn, title: str | None, file_ids: list[str]) -> dict[str, Any]:
        return {
            "title": title,
            "attachments": [
                {"position": pos, "file": self._file_body(conn, fid)}
                for pos, fid in enumerate(file_ids)
            ],
        }

    # ------------------------------------------------------------------
    # Clock
    # ------------------------------------------------------------------
    def _check_clock(self, conn, tenant_id: str, now: int) -> sqlite3.Row:
        """Validate monotonic time without writing.

        Validation-only failures roll the whole request back, so a rejected
        merge/abandon never advances the tenant clock.  The clock is advanced
        explicitly by :meth:`_advance_clock` once the operation is accepted.
        """
        tenant = conn.execute(
            "SELECT * FROM tenants WHERE tenant_id=?", (tenant_id,)
        ).fetchone()
        if tenant is None:
            raise ServiceError(404, "tenant_not_found", f"tenant {tenant_id!r} does not exist")
        if now < int(tenant["simulated_now"]):
            raise ServiceError(
                409,
                "time_regression",
                "simulated time must be monotonically non-decreasing per tenant",
                details={"current_now": int(tenant["simulated_now"]), "supplied_now": now},
            )
        return tenant

    def _advance_clock(self, conn, tenant_id: str, now: int) -> None:
        conn.execute(
            "UPDATE tenants SET simulated_now=? WHERE tenant_id=? AND simulated_now < ?",
            (now, tenant_id, now),
        )

    # ------------------------------------------------------------------
    # Validation
    # ------------------------------------------------------------------
    @staticmethod
    def _validate_request_id(request_id: str) -> None:
        if not isinstance(request_id, str) or not request_id or len(request_id) > 200:
            raise ServiceError(
                422, "invalid_request_id", "request_id must be 1..200 characters"
            )

    @staticmethod
    def _validate_operations(
        operations: list[dict[str, Any]], appends: list[str]
    ) -> list[dict[str, Any]]:
        if not isinstance(operations, list):
            raise ServiceError(422, "invalid_operations", "operations must be a list")
        if not isinstance(appends, list) or any(not isinstance(f, str) for f in appends):
            raise ServiceError(422, "invalid_appends", "append_file_ids must be a list of strings")
        normalized: list[dict[str, Any]] = []
        seen_targets: set[str] = set()
        for index, op in enumerate(operations):
            if not isinstance(op, dict):
                raise ServiceError(422, "invalid_operation", "each operation must be an object")
            kind = op.get("kind")
            target = op.get("target_file_id")
            if kind not in ("replace", "remove"):
                raise ServiceError(
                    422,
                    "invalid_operation",
                    "operation kind must be 'replace' or 'remove'",
                    details={"index": index},
                )
            if not isinstance(target, str) or not target:
                raise ServiceError(
                    422,
                    "invalid_operation",
                    "target_file_id is required and identifies an original attachment",
                    details={"index": index},
                )
            replacement = op.get("replacement_file_id")
            if kind == "replace" and (not isinstance(replacement, str) or not replacement):
                raise ServiceError(
                    422,
                    "invalid_operation",
                    "a replace operation requires a replacement_file_id",
                    details={"index": index, "target_file_id": target},
                )
            if kind == "remove" and replacement is not None:
                raise ServiceError(
                    422,
                    "invalid_operation",
                    "a remove operation must not carry a replacement_file_id",
                    details={"index": index, "target_file_id": target},
                )
            if target in seen_targets:
                raise ServiceError(
                    422,
                    "duplicate_operation_target",
                    "each original attachment allows at most one operation",
                    details={"target_file_id": target},
                )
            seen_targets.add(target)
            normalized.append(
                {
                    "kind": kind,
                    "target_file_id": target,
                    "replacement_file_id": replacement if kind == "replace" else None,
                }
            )
        return normalized

    # ------------------------------------------------------------------
    # Create
    # ------------------------------------------------------------------
    def create_proposal(
        self,
        tenant_id: str,
        *,
        article_id: str,
        base_revision: int,
        title: str | None,
        change_title: bool,
        operations: list[dict[str, Any]],
        append_file_ids: list[str],
        request_id: str,
        now: int,
        method: str,
        path: str,
        payload_hash: str,
    ) -> tuple[int, dict[str, Any]]:
        self._validate_request_id(request_id)
        if (
            not isinstance(base_revision, int)
            or isinstance(base_revision, bool)
            or base_revision < 1
        ):
            raise ServiceError(422, "invalid_revision", "base_revision must be a positive integer")
        normalized_ops = self._validate_operations(operations, append_file_ids)
        if len(set(append_file_ids)) != len(append_file_ids):
            raise ServiceError(422, "duplicate_file_ids", "append_file_ids must not contain duplicates")

        scope = f"{tenant_id}:proposal-request:{request_id}"
        with self.db.write_transaction() as tx:
            conn = tx.conn
            check_idempotency(conn, scope, request_id, method, path, payload_hash)
            self._check_clock(conn, tenant_id, now)

            article = conn.execute(
                "SELECT * FROM articles WHERE article_id=? AND tenant_id=?",
                (article_id, tenant_id),
            ).fetchone()
            if article is None:
                raise ServiceError(
                    404, "article_not_found", f"article {article_id!r} does not exist"
                )
            if int(article["revision"]) != base_revision:
                raise ServiceError(
                    409,
                    "revision_conflict",
                    "the article revision does not match base_revision",
                    details={
                        "current_revision": int(article["revision"]),
                        "base_revision": base_revision,
                    },
                )

            current_files = self._ordered_article_files(conn, article_id)
            current_set = set(current_files)

            # Every operation must address an attachment of the base revision.
            for op in normalized_ops:
                if op["target_file_id"] not in current_set:
                    raise ServiceError(
                        422,
                        "unknown_operation_target",
                        "operations must target an attachment present in the base revision",
                        details={"target_file_id": op["target_file_id"]},
                    )

            # Only same-tenant completed files not yet in cleanup are accepted.
            for op in normalized_ops:
                if op["kind"] == "replace":
                    require_completed_same_tenant_file(
                        conn, tenant_id, op["replacement_file_id"]
                    )
            for fid in append_file_ids:
                require_completed_same_tenant_file(conn, tenant_id, fid)

            # The attachment list produced by the proposal must be duplicate-free.
            preview_files: list[str] = []
            for fid in current_files:
                op = next(
                    (o for o in normalized_ops if o["target_file_id"] == fid), None
                )
                if op is None:
                    preview_files.append(fid)
                elif op["kind"] == "replace":
                    preview_files.append(op["replacement_file_id"])
                # remove -> nothing appended at this position
            preview_files.extend(append_file_ids)
            if len(set(preview_files)) != len(preview_files):
                raise ServiceError(
                    422,
                    "duplicate_file_ids",
                    "the proposal's resulting attachment list must not contain duplicate files",
                )

            preview_title = title if change_title else article["title"]
            self._advance_clock(conn, tenant_id, now)
            proposal_id = uuid.uuid4().hex
            stamp = utcnow_iso()
            base_snapshot = self._snapshot(conn, article["title"], current_files)
            preview_snapshot = self._snapshot(conn, preview_title, preview_files)
            conn.execute(
                "INSERT INTO revision_proposals"
                "(proposal_id, tenant_id, article_id, base_revision, base_title, "
                " preview_title, title_change, state, conclusion, created_now, closed_now, "
                " merged_revision, base_snapshot_json, preview_snapshot_json, "
                " created_at, closed_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, 'open', NULL, ?, NULL, NULL, ?, ?, ?, NULL)",
                (
                    proposal_id,
                    tenant_id,
                    article_id,
                    base_revision,
                    article["title"],
                    preview_title,
                    1 if change_title else 0,
                    now,
                    json_text(base_snapshot),
                    json_text(preview_snapshot),
                    stamp,
                ),
            )
            conn.executemany(
                "INSERT INTO proposal_operations"
                "(proposal_id, position, kind, target_file_id, replacement_file_id) "
                "VALUES (?, ?, ?, ?, ?)",
                [
                    (proposal_id, pos, op["kind"], op["target_file_id"], op["replacement_file_id"])
                    for pos, op in enumerate(normalized_ops)
                ],
            )
            conn.executemany(
                "INSERT INTO proposal_appends(proposal_id, position, file_id) VALUES (?, ?, ?)",
                [(proposal_id, pos, fid) for pos, fid in enumerate(append_file_ids)],
            )
            # Retention: everything the open preview can show or serve bytes for.
            retained = set(preview_files)
            conn.executemany(
                "INSERT OR IGNORE INTO proposal_file_retention(proposal_id, file_id) VALUES (?, ?)",
                [(proposal_id, fid) for fid in sorted(retained)],
            )

            body = self._proposal_body(conn, proposal_id)
            store_idempotency(conn, scope, request_id, method, path, payload_hash, 201, body)
            return 201, body

    # ------------------------------------------------------------------
    # Merge
    # ------------------------------------------------------------------
    def merge_proposal(
        self,
        tenant_id: str,
        proposal_id: str,
        *,
        request_id: str,
        now: int,
        method: str,
        path: str,
        payload_hash: str,
    ) -> tuple[int, dict[str, Any]]:
        self._validate_request_id(request_id)
        scope = f"{tenant_id}:proposal-request:{request_id}"
        with self.db.write_transaction() as tx:
            conn = tx.conn
            check_idempotency(conn, scope, request_id, method, path, payload_hash)
            self._check_clock(conn, tenant_id, now)

            proposal = self._proposal_row(conn, tenant_id, proposal_id)
            if proposal["state"] != "open":
                raise ServiceError(
                    409,
                    "proposal_not_open",
                    "only an open proposal can be merged",
                    details={"state": proposal["state"], "conclusion": proposal["conclusion"]},
                )

            article = conn.execute(
                "SELECT * FROM articles WHERE article_id=? AND tenant_id=?",
                (proposal["article_id"], tenant_id),
            ).fetchone()
            if article is None:
                # The article was deleted and recreated with the same id: the
                # proposal was closed at deletion time and cannot be open here,
                # but keep this defensive branch explicit.
                raise ServiceError(
                    409, "proposal_not_open", "the article no longer exists for this proposal"
                )

            operations = conn.execute(
                "SELECT * FROM proposal_operations WHERE proposal_id=? ORDER BY position ASC",
                (proposal_id,),
            ).fetchall()
            appends = [
                r["file_id"]
                for r in conn.execute(
                    "SELECT file_id FROM proposal_appends WHERE proposal_id=? ORDER BY position ASC",
                    (proposal_id,),
                ).fetchall()
            ]

            current_files = self._ordered_article_files(conn, article["article_id"])
            current_set = set(current_files)
            conflicts: list[dict[str, Any]] = []

            # 1) Every replace/remove target must still be in the formal article.
            for op in operations:
                if op["target_file_id"] not in current_set:
                    conflicts.append(
                        {
                            "type": "target_attachment_missing",
                            "operation": op["kind"],
                            "file_id": op["target_file_id"],
                        }
                    )

            # 2) Divergent title edits: both sides changed it to different values.
            if int(proposal["title_change"]) == 1:
                base_title = proposal["base_title"]
                if article["title"] != base_title and article["title"] != proposal["preview_title"]:
                    conflicts.append(
                        {
                            "type": "title_conflict",
                            "base_title": base_title,
                            "formal_title": article["title"],
                            "proposal_title": proposal["preview_title"],
                        }
                    )

            # 3) Build the resulting list and reject duplicate attachments.
            result_files: list[str] = []
            op_by_target = {op["target_file_id"]: op for op in operations}
            for fid in current_files:
                op = op_by_target.get(fid)
                if op is None:
                    result_files.append(fid)
                elif op["kind"] == "replace":
                    result_files.append(op["replacement_file_id"])
                # remove -> drops out
            result_files.extend(appends)

            duplicates = sorted(
                {fid for fid in result_files if result_files.count(fid) > 1}
            )
            for fid in duplicates:
                conflicts.append({"type": "duplicate_attachment", "file_id": fid})

            # Defence in depth: every result file must still be a live completed
            # file of this tenant (retention makes this virtually always true).
            for fid in set(result_files):
                row = conn.execute(
                    "SELECT state FROM files WHERE file_id=? AND tenant_id=?",
                    (fid, tenant_id),
                ).fetchone()
                if row is None or row["state"] != "completed":
                    conflicts.append(
                        {
                            "type": "attachment_unavailable",
                            "file_id": fid,
                        }
                    )

            if conflicts:
                # A failed merge changes neither the formal article nor the
                # proposal; the request number remains unconsumed until a
                # request actually succeeds (the response is not stored).
                raise ServiceError(
                    409,
                    "merge_conflict",
                    "the proposal cannot be merged against the current formal article",
                    details={
                        "proposal_id": proposal_id,
                        "article_id": article["article_id"],
                        "conflicts": conflicts,
                    },
                )

            # Apply: untouched attachments keep their files and relative order;
            # replacements land exactly where the target currently sits; appends
            # go to the end of the *current* formal article.
            self._advance_clock(conn, tenant_id, now)
            conn.execute(
                "DELETE FROM article_attachments WHERE article_id=?",
                (article["article_id"],),
            )
            conn.executemany(
                "INSERT INTO article_attachments(article_id, file_id, position) VALUES (?, ?, ?)",
                [
                    (article["article_id"], fid, pos)
                    for pos, fid in enumerate(result_files)
                ],
            )
            new_revision = int(article["revision"]) + 1
            new_title = (
                proposal["preview_title"]
                if int(proposal["title_change"]) == 1
                else article["title"]
            )
            change_hash = hashlib.sha256(
                json_text(result_files).encode("utf-8")
            ).hexdigest()
            conn.execute(
                "UPDATE articles SET revision=?, title=?, last_change_hash=?, updated_at=? "
                "WHERE article_id=?",
                (new_revision, new_title, change_hash, utcnow_iso(), article["article_id"]),
            )

            self._close_proposal(
                conn,
                proposal_id,
                state="merged",
                conclusion="merged",
                now=now,
                merged_revision=new_revision,
            )
            body = {
                "proposal_id": proposal_id,
                "article_id": article["article_id"],
                "tenant_id": tenant_id,
                "state": "merged",
                "conclusion": "merged",
                "merged_revision": new_revision,
                "article_revision": new_revision,
                "title": new_title,
                "attachments": [
                    {"position": pos, "file": self._file_body(conn, fid)}
                    for pos, fid in enumerate(result_files)
                ],
            }
            store_idempotency(conn, scope, request_id, method, path, payload_hash, 200, body)
            return 200, body

    # ------------------------------------------------------------------
    # Abandon
    # ------------------------------------------------------------------
    def abandon_proposal(
        self,
        tenant_id: str,
        proposal_id: str,
        *,
        request_id: str,
        now: int,
        method: str,
        path: str,
        payload_hash: str,
    ) -> tuple[int, dict[str, Any]]:
        self._validate_request_id(request_id)
        scope = f"{tenant_id}:proposal-request:{request_id}"
        with self.db.write_transaction() as tx:
            conn = tx.conn
            check_idempotency(conn, scope, request_id, method, path, payload_hash)
            self._check_clock(conn, tenant_id, now)

            proposal = self._proposal_row(conn, tenant_id, proposal_id)
            if proposal["state"] != "open":
                raise ServiceError(
                    409,
                    "proposal_not_open",
                    "only an open proposal can be abandoned",
                    details={"state": proposal["state"], "conclusion": proposal["conclusion"]},
                )
            self._advance_clock(conn, tenant_id, now)
            self._close_proposal(
                conn,
                proposal_id,
                state="abandoned",
                conclusion="abandoned",
                now=now,
            )
            body = self._proposal_body(conn, proposal_id)
            store_idempotency(conn, scope, request_id, method, path, payload_hash, 200, body)
            return 200, body

    # ------------------------------------------------------------------
    # Article deletion hook (runs inside the article service's transaction)
    # ------------------------------------------------------------------
    def close_open_for_article(
        self, tx: WriteTransaction, tenant_id: str, article_id: str, now: int
    ) -> int:
        conn = tx.conn
        rows = conn.execute(
            "SELECT proposal_id FROM revision_proposals "
            "WHERE tenant_id=? AND article_id=? AND state='open'",
            (tenant_id, article_id),
        ).fetchall()
        for row in rows:
            self._close_proposal(
                conn,
                row["proposal_id"],
                state="article_deleted",
                conclusion="article_deleted",
                now=now,
            )
        return len(rows)

    def _close_proposal(
        self,
        conn,
        proposal_id: str,
        *,
        state: str,
        conclusion: str,
        now: int,
        merged_revision: int | None = None,
    ) -> None:
        conn.execute(
            "UPDATE revision_proposals SET state=?, conclusion=?, closed_now=?, "
            "closed_at=?, merged_revision=? WHERE proposal_id=?",
            (state, conclusion, now, utcnow_iso(), merged_revision, proposal_id),
        )
        # Release this proposal's preview retention.  Files still referenced by
        # the formal article or other open previews keep their rows elsewhere.
        conn.execute(
            "DELETE FROM proposal_file_retention WHERE proposal_id=?", (proposal_id,)
        )

    # ------------------------------------------------------------------
    # Reads
    # ------------------------------------------------------------------
    def _proposal_row(self, conn, tenant_id: str, proposal_id: str):
        row = conn.execute(
            "SELECT * FROM revision_proposals WHERE proposal_id=? AND tenant_id=?",
            (proposal_id, tenant_id),
        ).fetchone()
        if row is None:
            raise ServiceError(
                404, "proposal_not_found", f"proposal {proposal_id!r} does not exist"
            )
        return row

    def _proposal_body(self, conn, proposal_id: str) -> dict[str, Any]:
        proposal = conn.execute(
            "SELECT * FROM revision_proposals WHERE proposal_id=?", (proposal_id,)
        ).fetchone()
        if proposal is None:
            raise ServiceError(404, "proposal_not_found", "proposal does not exist")
        operations = [
            {
                "position": int(r["position"]),
                "kind": r["kind"],
                "target_file_id": r["target_file_id"],
                "replacement_file_id": r["replacement_file_id"],
            }
            for r in conn.execute(
                "SELECT * FROM proposal_operations WHERE proposal_id=? ORDER BY position ASC",
                (proposal_id,),
            ).fetchall()
        ]
        appends = [
            {"position": int(r["position"]), "file_id": r["file_id"]}
            for r in conn.execute(
                "SELECT * FROM proposal_appends WHERE proposal_id=? ORDER BY position ASC",
                (proposal_id,),
            ).fetchall()
        ]
        retained = [
            r["file_id"]
            for r in conn.execute(
                "SELECT file_id FROM proposal_file_retention WHERE proposal_id=? "
                "ORDER BY file_id ASC",
                (proposal_id,),
            ).fetchall()
        ]
        return {
            "proposal_id": proposal["proposal_id"],
            "tenant_id": proposal["tenant_id"],
            "article_id": proposal["article_id"],
            "state": proposal["state"],
            "conclusion": proposal["conclusion"],
            "base_revision": int(proposal["base_revision"]),
            "base_title": proposal["base_title"],
            "title_change": bool(proposal["title_change"]),
            "preview_title": proposal["preview_title"],
            "operations": operations,
            "append_file_ids": [a["file_id"] for a in appends],
            "base_snapshot": json.loads(proposal["base_snapshot_json"]),
            "preview": json.loads(proposal["preview_snapshot_json"]),
            "retained_file_ids": retained,
            "created_now": int(proposal["created_now"]),
            "closed_now": (
                None if proposal["closed_now"] is None else int(proposal["closed_now"])
            ),
            "merged_revision": (
                None
                if proposal["merged_revision"] is None
                else int(proposal["merged_revision"])
            ),
            "created_at": proposal["created_at"],
            "closed_at": proposal["closed_at"],
        }

    def get_proposal(self, tenant_id: str, proposal_id: str) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            tenant = conn.execute(
                "SELECT 1 FROM tenants WHERE tenant_id=?", (tenant_id,)
            ).fetchone()
            if tenant is None:
                raise ServiceError(404, "tenant_not_found", f"tenant {tenant_id!r} does not exist")
            self._proposal_row(conn, tenant_id, proposal_id)
            return self._proposal_body(conn, proposal_id)

    def list_proposals(self, tenant_id: str, article_id: str) -> dict[str, Any]:
        with self.db.read_connection() as conn:
            tenant = conn.execute(
                "SELECT 1 FROM tenants WHERE tenant_id=?", (tenant_id,)
            ).fetchone()
            if tenant is None:
                raise ServiceError(404, "tenant_not_found", f"tenant {tenant_id!r} does not exist")
            rows = conn.execute(
                "SELECT proposal_id FROM revision_proposals "
                "WHERE tenant_id=? AND article_id=? ORDER BY created_now ASC, proposal_id ASC",
                (tenant_id, article_id),
            ).fetchall()
            return {
                "tenant_id": tenant_id,
                "article_id": article_id,
                "proposals": [self._proposal_body(conn, r["proposal_id"]) for r in rows],
            }

    # ------------------------------------------------------------------
    # Preview download
    # ------------------------------------------------------------------
    def open_preview_download(self, tenant_id: str, proposal_id: str, file_id: str):
        """Open the real bytes of a file listed by an *open* proposal preview.

        Closed proposals stop serving downloads even though their state and
        conclusion remain queryable.
        """
        with self.db.read_connection() as conn:
            tenant = conn.execute(
                "SELECT 1 FROM tenants WHERE tenant_id=?", (tenant_id,)
            ).fetchone()
            if tenant is None:
                raise ServiceError(404, "tenant_not_found", f"tenant {tenant_id!r} does not exist")
            proposal = self._proposal_row(conn, tenant_id, proposal_id)
            if proposal["state"] != "open":
                raise ServiceError(
                    410,
                    "proposal_closed",
                    "previews of a closed proposal can no longer be downloaded",
                    details={"state": proposal["state"], "conclusion": proposal["conclusion"]},
                )
            retained = conn.execute(
                "SELECT 1 FROM proposal_file_retention WHERE proposal_id=? AND file_id=?",
                (proposal_id, file_id),
            ).fetchone()
            if retained is None:
                raise ServiceError(
                    404,
                    "file_not_in_preview",
                    "the file is not part of this proposal's preview",
                    details={"proposal_id": proposal_id, "file_id": file_id},
                )
            row = conn.execute(
                "SELECT * FROM files WHERE file_id=? AND tenant_id=?",
                (file_id, tenant_id),
            ).fetchone()
            if row is None:
                raise ServiceError(410, "file_deleted", "file content is no longer available")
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
