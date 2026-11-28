"""SQLite schema for the outbound publication workflow.

The tables live in the attachment service's SQLite database file but are fully
owned by this package; the attachment service never references them.

Outbox lifecycle (``state``)::

    queued       accepted locally, waiting to be delivered / confirmed
    in_flight    the syncer is currently talking to the partner
    confirmed    the partner durably applied the operation
    stale        the partner rejected it because a newer seq is in effect
    failed       a permanent protocol error (not retried automatically)
    recycled     deliverable bytes reclaimed; metadata retained for late replies
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from attachment_service.errors import ServiceError

SCHEMA = """
CREATE TABLE IF NOT EXISTS partners (
    partner_id  TEXT PRIMARY KEY,
    base_url    TEXT NOT NULL,
    created_at  TEXT NOT NULL
);

-- One row per editor-accepted operation, keyed by the editor's request id.
CREATE TABLE IF NOT EXISTS publishing_requests (
    request_id     TEXT PRIMARY KEY,
    tenant_id      TEXT NOT NULL,
    article_no     TEXT NOT NULL,
    partner_id     TEXT NOT NULL,
    kind           TEXT NOT NULL CHECK (kind IN ('publish','withdraw')),
    request_hash   TEXT NOT NULL,
    status_code    INTEGER NOT NULL,
    response_json  TEXT NOT NULL,
    created_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_pubreq_article
    ON publishing_requests(partner_id, tenant_id, article_no);

-- Durable per-article fence and outbox of what still has to reach a partner.
CREATE TABLE IF NOT EXISTS outbox (
    outbox_id      TEXT PRIMARY KEY,
    request_id     TEXT NOT NULL,
    partner_id     TEXT NOT NULL,
    tenant_id      TEXT NOT NULL,
    article_no     TEXT NOT NULL,
    kind           TEXT NOT NULL CHECK (kind IN ('publish','withdraw')),
    seq            INTEGER NOT NULL CHECK (seq >= 1),
    state          TEXT NOT NULL CHECK (state IN
                     ('queued','in_flight','confirmed','stale','failed','recycled')),
    title          TEXT,
    generation_id  TEXT NOT NULL,
    manifest_json  TEXT,
    attempts       INTEGER NOT NULL DEFAULT 0,
    last_error     TEXT,
    next_attempt_at REAL,
    accepted_at    TEXT NOT NULL,
    confirmed_at   TEXT,
    recycled_at    TEXT,
    UNIQUE (partner_id, tenant_id, article_no, seq)
);
CREATE INDEX IF NOT EXISTS idx_outbox_dispatch
    ON outbox(state, next_attempt_at);
CREATE INDEX IF NOT EXISTS idx_outbox_article
    ON outbox(partner_id, tenant_id, article_no, seq);

-- Which frozen blobs each publish outbox row owns (many-to-one for GC).
CREATE TABLE IF NOT EXISTS outbox_blobs (
    outbox_id  TEXT NOT NULL,
    position   INTEGER NOT NULL CHECK (position >= 0),
    blob_key   TEXT NOT NULL,
    PRIMARY KEY (outbox_id, position)
);
"""


class PublishingDatabase:
    """Thin connection/transaction helper bound to the attachment DB file."""

    def __init__(self, path: str | Path, busy_timeout_ms: int = 30_000) -> None:
        self.path = Path(path)
        self.busy_timeout_ms = int(busy_timeout_ms)

    def connect(self) -> sqlite3.Connection:
        conn = sqlite3.connect(
            str(self.path),
            timeout=self.busy_timeout_ms / 1000.0,
            isolation_level=None,
        )
        conn.row_factory = sqlite3.Row
        conn.execute(f"PRAGMA busy_timeout = {self.busy_timeout_ms}")
        conn.execute("PRAGMA foreign_keys = ON")
        conn.execute("PRAGMA synchronous = FULL")
        return conn

    def initialize(self) -> None:
        conn = self.connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(SCHEMA)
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
    def write_transaction(self):
        conn = self.connect()
        after_commit: list = []
        committed = False
        try:
            conn.execute("BEGIN IMMEDIATE")

            class TX:
                pass

            tx = TX()
            tx.conn = conn
            tx.after_commit = lambda fn, *a, **k: after_commit.append((fn, a, k))
            yield tx
            conn.commit()
            committed = True
        except ServiceError:
            conn.rollback()
            raise
        except Exception:
            conn.rollback()
            raise
        finally:
            if committed:
                for fn, args, kwargs in after_commit:
                    try:
                        fn(*args, **kwargs)
                    except Exception:
                        pass
            conn.close()
