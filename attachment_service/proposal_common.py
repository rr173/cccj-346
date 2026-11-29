"""Helpers shared by the core article service and the revision-proposal flow.

The proposal state machine lives in :mod:`attachment_service.proposals`; the
core :class:`~attachment_service.service.AttachmentService` calls into it for
file-retention checks and article-deletion bookkeeping.  These tiny helpers
are kept here so neither module needs to import the other.
"""

from __future__ import annotations

import json
import sqlite3
from typing import Any

from .errors import ServiceError


class Replay(Exception):
    """A stored idempotent response is returned instead of re-executing."""

    def __init__(self, status_code: int, body: dict[str, Any]) -> None:
        super().__init__("idempotent replay")
        self.status_code = status_code
        self.body = body


def check_idempotency(
    conn: sqlite3.Connection,
    scope: str | None,
    key: str | None,
    method: str,
    path: str,
    request_hash: str,
) -> None:
    """Raise :class:`Replay` for a stored key, or 409 on key reuse."""
    if not key:
        return
    row = conn.execute(
        "SELECT method, path, request_hash, status_code, response_json "
        "FROM idempotency WHERE scope=? AND idem_key=?",
        (scope, key),
    ).fetchone()
    if row is None:
        return
    if (
        row["method"] != method
        or row["path"] != path
        or row["request_hash"] != request_hash
    ):
        raise ServiceError(
            409,
            "idempotency_key_reuse",
            "the request number was already accepted for a different operation or parameters",
        )
    raise Replay(int(row["status_code"]), json.loads(row["response_json"]))


def store_idempotency(
    conn: sqlite3.Connection,
    scope: str | None,
    key: str | None,
    method: str,
    path: str,
    request_hash: str,
    status_code: int,
    body: dict[str, Any],
) -> None:
    if not key:
        return
    from .service import json_text, utcnow_iso

    conn.execute(
        "INSERT OR REPLACE INTO idempotency"
        "(scope, idem_key, method, path, request_hash, status_code, response_json, created_at) "
        "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
        (
            scope,
            key,
            method,
            path,
            request_hash,
            status_code,
            json_text(body),
            utcnow_iso(),
        ),
    )


def count_open_proposal_retention(conn: sqlite3.Connection, file_id: str) -> int:
    """How many *open* proposals still need ``file_id`` for their preview."""
    row = conn.execute(
        "SELECT COUNT(*) AS n FROM proposal_file_retention r "
        "JOIN revision_proposals p ON p.proposal_id = r.proposal_id "
        "WHERE r.file_id=? AND p.state='open'",
        (file_id,),
    ).fetchone()
    return int(row["n"])


def require_completed_same_tenant_file(
    conn: sqlite3.Connection,
    tenant_id: str,
    file_id: str,
    *,
    commit: bool = True,
) -> sqlite3.Row:
    """Validate that a file may be referenced by a proposal or article.

    Only a ``completed`` file of the same tenant that has not entered cleanup
    qualifies.
    """
    row = conn.execute(
        "SELECT * FROM files WHERE file_id=? AND tenant_id=?",
        (file_id, tenant_id),
    ).fetchone()
    if row is None:
        raise ServiceError(
            422,
            "attachment_unavailable",
            "every referenced file must be a completed file of the same tenant",
            details={"file_id": file_id},
            commit=commit,
        )
    if row["state"] != "completed":
        raise ServiceError(
            409,
            "attachment_pending_cleanup",
            "a file pending cleanup cannot be newly referenced",
            details={"file_id": file_id},
            commit=commit,
        )
    return row
