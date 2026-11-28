"""SQLite persistence for the partner inbox.

Writers use ``BEGIN IMMEDIATE`` so each publication swap / withdrawal is one
serialized durable transaction.  WAL + ``synchronous=FULL`` makes an
acknowledged response survive a hard process kill.
"""

from __future__ import annotations

import sqlite3
from contextlib import contextmanager
from pathlib import Path
from typing import Iterator

from .errors import ServiceError

SCHEMA = """
CREATE TABLE IF NOT EXISTS publications (
    tenant_id       TEXT NOT NULL,
    article_no      TEXT NOT NULL,
    state           TEXT NOT NULL CHECK (state IN ('published','withdrawn')),
    seq             INTEGER NOT NULL,
    title           TEXT,
    generation_id   TEXT NOT NULL,
    manifest_json   TEXT,
    published_at    TEXT NOT NULL,
    updated_at      TEXT NOT NULL,
    PRIMARY KEY (tenant_id, article_no)
);

-- Ordered attachment list of the currently published generation.
CREATE TABLE IF NOT EXISTS publication_attachments (
    tenant_id     TEXT NOT NULL,
    article_no    TEXT NOT NULL,
    position      INTEGER NOT NULL CHECK (position >= 0),
    blob_key      TEXT NOT NULL,
    filename      TEXT,
    content_type  TEXT,
    size_bytes    INTEGER NOT NULL CHECK (size_bytes >= 0),
    sha256        TEXT NOT NULL,
    PRIMARY KEY (tenant_id, article_no, position)
);

-- Every ingested blob, addressed by the platform's stable blob_key.
CREATE TABLE IF NOT EXISTS blobs (
    blob_key     TEXT PRIMARY KEY,
    size_bytes   INTEGER NOT NULL CHECK (size_bytes >= 0),
    sha256       TEXT NOT NULL,
    refcount     INTEGER NOT NULL DEFAULT 0 CHECK (refcount >= 0),
    created_at   TEXT NOT NULL
);

-- Idempotency ledger for every mutating ingress request.
CREATE TABLE IF NOT EXISTS request_ledger (
    request_id    TEXT PRIMARY KEY,
    kind          TEXT NOT NULL,
    request_hash  TEXT NOT NULL,
    status_code   INTEGER NOT NULL,
    response_json TEXT NOT NULL,
    created_at    TEXT NOT NULL
);
"""


class Database:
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
        self.path.parent.mkdir(parents=True, exist_ok=True)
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

            def after_commit_register(fn, *args, **kwargs):
                after_commit.append((fn, args, kwargs))

            tx.after_commit = after_commit_register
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
                    except Exception:  # physical GC is repeated by maintenance / restart
                        pass
            conn.close()
