"""Database access helpers for the royalty settlement ledger."""

from __future__ import annotations

import sqlite3
from datetime import datetime, timezone

# Re-use the platform's durable write-transaction discipline: every write runs
# in ``BEGIN IMMEDIATE`` with ``synchronous=FULL`` in WAL mode.  That makes
# concurrent settlement requests serialize against each other and keeps every
# acknowledged result durable across a hard process kill.
from attachment_service.db import Database as _PlatformDatabase

from .db import SCHEMA


def utcnow_iso() -> str:
    return datetime.now(timezone.utc).isoformat(timespec="microseconds")


class RemunerationDatabase(_PlatformDatabase):
    """Platform database extended with the settlement schema."""

    def initialize(self) -> None:
        super().initialize()
        conn = self.connect()
        try:
            conn.execute("PRAGMA journal_mode = WAL")
            conn.executescript(SCHEMA)
            conn.commit()
        finally:
            conn.close()

    def read(self) -> "_ReadConnection":
        return _ReadConnection(self.connect())


class _ReadConnection:
    """Small context manager so ``with db.read() as conn`` stays explicit."""

    def __init__(self, conn: sqlite3.Connection) -> None:
        self.conn = conn

    def __enter__(self) -> sqlite3.Connection:
        return self.conn

    def __exit__(self, exc_type, exc, tb) -> None:
        self.conn.close()

