"""SQLite persistence with explicit, durable write transactions.

Every state change in this service is made inside ``BEGIN IMMEDIATE`` followed
by ``commit``.  That gives us three useful properties:

* writers are serialised, so reference/cleanup races have a single winner;
* SQLite in WAL mode with ``synchronous=FULL`` makes an acknowledged commit
  durable across a hard process kill;
* file mutations for an upload are performed while holding the write lock, so
  two segment writers cannot interleave read/compare/write operations.
"""

from __future__ import annotations

import logging
import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Callable, Iterator

from .errors import ServiceError

log = logging.getLogger(__name__)

SCHEMA = """
CREATE TABLE IF NOT EXISTS service_state (
    key   TEXT PRIMARY KEY,
    value TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS tenants (
    tenant_id      TEXT PRIMARY KEY,
    capacity_bytes INTEGER NOT NULL CHECK (capacity_bytes >= 0),
    used_bytes     INTEGER NOT NULL DEFAULT 0 CHECK (used_bytes >= 0),
    reserved_bytes INTEGER NOT NULL DEFAULT 0 CHECK (reserved_bytes >= 0),
    simulated_now  INTEGER NOT NULL DEFAULT 0,
    created_at     TEXT NOT NULL
);

CREATE TABLE IF NOT EXISTS uploads (
    upload_id    TEXT PRIMARY KEY,
    tenant_id    TEXT NOT NULL REFERENCES tenants(tenant_id),
    total_bytes  INTEGER NOT NULL CHECK (total_bytes >= 0),
    sha256       TEXT NOT NULL,
    deadline     INTEGER NOT NULL,
    state        TEXT NOT NULL CHECK (state IN ('pending','completed','cancelled','expired')),
    created_now  INTEGER NOT NULL,
    finished_now INTEGER,
    file_id      TEXT UNIQUE,
    filename     TEXT,
    content_type TEXT,
    created_at   TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_uploads_tenant_state ON uploads(tenant_id, state);
CREATE INDEX IF NOT EXISTS idx_uploads_pending_deadline ON uploads(state, deadline);

CREATE TABLE IF NOT EXISTS upload_segments (
    upload_id TEXT NOT NULL REFERENCES uploads(upload_id) ON DELETE CASCADE,
    start_byte INTEGER NOT NULL CHECK (start_byte >= 0),
    end_byte   INTEGER NOT NULL CHECK (end_byte > start_byte),
    PRIMARY KEY (upload_id, start_byte, end_byte)
);

CREATE TABLE IF NOT EXISTS files (
    file_id            TEXT PRIMARY KEY,
    tenant_id          TEXT NOT NULL REFERENCES tenants(tenant_id),
    upload_id          TEXT NOT NULL UNIQUE REFERENCES uploads(upload_id),
    size_bytes         INTEGER NOT NULL CHECK (size_bytes >= 0),
    sha256             TEXT NOT NULL,
    state              TEXT NOT NULL CHECK (state IN ('completed','pending_cleanup')),
    created_now        INTEGER NOT NULL,
    cleanup_marked_now INTEGER,
    created_at         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_files_tenant_state ON files(tenant_id, state);

CREATE TABLE IF NOT EXISTS articles (
    article_id       TEXT PRIMARY KEY,
    tenant_id        TEXT NOT NULL REFERENCES tenants(tenant_id),
    revision         INTEGER NOT NULL CHECK (revision >= 1),
    title            TEXT,
    last_change_hash TEXT,
    created_at       TEXT NOT NULL,
    updated_at       TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_articles_tenant ON articles(tenant_id);

CREATE TABLE IF NOT EXISTS article_attachments (
    article_id TEXT NOT NULL REFERENCES articles(article_id) ON DELETE CASCADE,
    file_id    TEXT NOT NULL REFERENCES files(file_id) ON DELETE RESTRICT,
    position   INTEGER NOT NULL CHECK (position >= 0),
    PRIMARY KEY (article_id, file_id),
    UNIQUE (article_id, position)
);
CREATE INDEX IF NOT EXISTS idx_article_attachments_file ON article_attachments(file_id);

CREATE TABLE IF NOT EXISTS idempotency (
    scope         TEXT NOT NULL,
    idem_key      TEXT NOT NULL,
    method        TEXT NOT NULL,
    path          TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    status_code   INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at    TEXT NOT NULL,
    PRIMARY KEY (scope, idem_key)
);

-- Revision proposals: an editor's draft change against a specific article
-- revision.  A proposal is ``open`` until it is merged, abandoned or closed
-- because the article was deleted.  base_revision/title/order are captured at
-- creation time, so previews never change even while the formal article is
-- edited concurrently.
CREATE TABLE IF NOT EXISTS revision_proposals (
    proposal_id       TEXT PRIMARY KEY,
    tenant_id         TEXT NOT NULL REFERENCES tenants(tenant_id),
    article_id        TEXT NOT NULL,
    base_revision     INTEGER NOT NULL CHECK (base_revision >= 1),
    base_title        TEXT,
    preview_title     TEXT,
    title_change      INTEGER NOT NULL CHECK (title_change IN (0, 1)),
    state             TEXT NOT NULL CHECK (state IN
                        ('open','merged','abandoned','article_deleted')),
    conclusion        TEXT CHECK (conclusion IS NULL OR conclusion IN
                        ('merged','abandoned','article_deleted')),
    created_now       INTEGER NOT NULL,
    closed_now        INTEGER,
    merged_revision   INTEGER,
    base_snapshot_json    TEXT NOT NULL,
    preview_snapshot_json TEXT NOT NULL,
    created_at        TEXT NOT NULL,
    closed_at         TEXT
);
CREATE INDEX IF NOT EXISTS idx_proposals_article
    ON revision_proposals(tenant_id, article_id);
CREATE INDEX IF NOT EXISTS idx_proposals_state
    ON revision_proposals(tenant_id, state);

-- One row per attachment operation in proposal order.  For ``replace`` the
-- replacement file is stored in replacement_file_id; ``remove``/``keep``
-- (implicit) need none.  appends live in proposal_appends.
CREATE TABLE IF NOT EXISTS proposal_operations (
    proposal_id          TEXT NOT NULL REFERENCES revision_proposals(proposal_id)
                           ON DELETE CASCADE,
    position             INTEGER NOT NULL CHECK (position >= 0),
    kind                 TEXT NOT NULL CHECK (kind IN ('replace','remove')),
    target_file_id       TEXT NOT NULL,
    replacement_file_id  TEXT,
    PRIMARY KEY (proposal_id, position)
);
CREATE INDEX IF NOT EXISTS idx_proposal_ops_target
    ON proposal_operations(proposal_id, target_file_id);

CREATE TABLE IF NOT EXISTS proposal_appends (
    proposal_id TEXT NOT NULL REFERENCES revision_proposals(proposal_id)
                  ON DELETE CASCADE,
    position    INTEGER NOT NULL CHECK (position >= 0),
    file_id     TEXT NOT NULL,
    PRIMARY KEY (proposal_id, position)
);
CREATE INDEX IF NOT EXISTS idx_proposal_appends_file ON proposal_appends(file_id);

-- Every file the open preview still needs.  A row here blocks both the
-- pending-cleanup transition and physical deletion, so removing a formal
-- reference can never push a previewed file into cleanup or return its
-- capacity early.
CREATE TABLE IF NOT EXISTS proposal_file_retention (
    proposal_id TEXT NOT NULL REFERENCES revision_proposals(proposal_id)
                  ON DELETE CASCADE,
    file_id     TEXT NOT NULL,
    PRIMARY KEY (proposal_id, file_id)
);
CREATE INDEX IF NOT EXISTS idx_proposal_retention_file
    ON proposal_file_retention(file_id);
"""


class WriteTransaction:
    """A write transaction plus callbacks that run only after a commit."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn
        self._after_commit: list[tuple[Callable[..., None], tuple, dict]] = []

    def after_commit(self, fn: Callable[..., None], *args, **kwargs) -> None:
        self._after_commit.append((fn, args, kwargs))

    def run_after_commit(self) -> None:
        pending, self._after_commit = self._after_commit, []
        for fn, args, kwargs in pending:
            try:
                fn(*args, **kwargs)
            except Exception:  # physical cleanup is retried by maintenance
                log.exception("post-commit action failed: %s", getattr(fn, "__name__", fn))


class Database:
    def __init__(self, path: str | Path, busy_timeout_ms: int = 30_000) -> None:
        self.path = Path(path)
        self.busy_timeout_ms = int(busy_timeout_ms)

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self.path),
            timeout=self.busy_timeout_ms / 1000.0,
            isolation_level=None,  # we issue BEGIN/COMMIT ourselves
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = FULL")
        return conn

    def initialize(self) -> None:
        self.path.parent.mkdir(parents=True, exist_ok=True)
        conn = self.connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(SCHEMA)
            conn.execute(
                "INSERT OR IGNORE INTO service_state(key, value) VALUES('simulated_now', '0')"
            )
            conn.commit()
        finally:
            conn.close()

    @contextmanager
    def read_connection(self) -> Iterator[sqlite3.Connection]:
        conn = self.connect()
        try:
            yield conn
        finally:
            conn.close()

    @contextmanager
    def write_transaction(self) -> Iterator[WriteTransaction]:
        conn = self.connect()
        tx = WriteTransaction(conn)
        committed = False
        try:
            conn.execute("BEGIN IMMEDIATE")
            yield tx
            conn.commit()
            committed = True
        except ServiceError as exc:
            # ServiceError(commit=True) is used when an operation advanced the
            # simulated clock or expired uploads before rejecting the request:
            # those side effects must survive the failed request.
            if getattr(exc, "commit", False):
                try:
                    conn.commit()
                    committed = True
                except Exception:
                    conn.rollback()
                    committed = False
                    raise
            else:
                conn.rollback()
            raise
        except Exception:
            conn.rollback()
            raise
        finally:
            if committed:
                tx.run_after_commit()
            conn.close()
