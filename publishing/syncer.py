"""Background delivery of the outbox over HTTP.

Design properties required by the workflow:

* The loop is an ``asyncio`` task; waiting on a slow or offline partner never
  blocks the editor-facing API, which keeps accepting operations.
* Each outbox row is delivered by its own task with bounded concurrency, and
  each HTTP call has its own timeout - one unreachable partner or one stuck
  article never blocks delivery to other partners / articles.
* Blob bytes are streamed from frozen files in fixed-size chunks via an async
  generator, so per-delivery memory stays constant regardless of file size.
* Only the *latest* non-terminal row per ``(partner, tenant, article)`` is
  dispatched; older rows are marked ``stale`` and never leave the platform.
* Partner replies carrying ``409 stale_seq`` prove a newer intent is already
  in effect there, so the row is terminal (``stale``).  Lost responses are
  harmless: every request carries the same id on retry and the partner's
  idempotency ledger replays its original acceptance.
"""

from __future__ import annotations

import asyncio
import json
import logging
import time
from typing import Any

import httpx

from .db import PublishingDatabase
from .storage import OutboxStorage

log = logging.getLogger(__name__)

CHUNK = 1024 * 1024


class OutboxSyncer:
    def __init__(
        self,
        db: PublishingDatabase,
        storage: OutboxStorage,
        *,
        poll_interval: float = 0.5,
        request_timeout: float = 30.0,
        max_concurrency: int = 4,
        max_backoff: float = 30.0,
        fault_header: str | None = None,
    ) -> None:
        self.db = db
        self.storage = storage
        self.poll_interval = poll_interval
        self.request_timeout = request_timeout
        self.max_concurrency = max_concurrency
        self.max_backoff = max_backoff
        # Optional test hook, forwarded as X-Fault on every ingress call.
        self.fault_header = fault_header
        self._task: asyncio.Task | None = None
        self._stop = asyncio.Event()
        self._inflight: set[str] = set()
        self._semaphore = asyncio.Semaphore(max_concurrency)

    def start(self) -> None:
        if self._task is None:
            self._stop.clear()
            self._task = asyncio.create_task(self._run(), name="outbox-syncer")

    async def stop(self) -> None:
        self._stop.set()
        if self._task is not None:
            self._task.cancel()
            try:
                await self._task
            except (asyncio.CancelledError, Exception):  # noqa: BLE001
                pass
            self._task = None

    async def _run(self) -> None:
        while not self._stop.is_set():
            try:
                await self._tick()
            except asyncio.CancelledError:
                raise
            except Exception:  # the loop must survive transient DB/HTTP errors
                log.exception("syncer tick failed")
            try:
                await asyncio.wait_for(self._stop.wait(), timeout=self.poll_interval)
            except asyncio.TimeoutError:
                pass

    async def _tick(self) -> None:
        due = await asyncio.to_thread(self._claim_due)
        tasks = []
        for row in due:
            if row["outbox_id"] in self._inflight:
                continue
            self._inflight.add(row["outbox_id"])
            tasks.append(asyncio.create_task(self._deliver(row)))
        if tasks:
            await asyncio.gather(*tasks, return_exceptions=True)

    # ------------------------------------------------------------------
    # Claim logic (short serialized SQLite transactions)
    # ------------------------------------------------------------------
    def _claim_due(self) -> list[dict[str, Any]]:
        now = time.monotonic()
        with self.db.write_transaction() as tx:
            conn = tx.conn
            # Rows superseded before they were ever picked up.
            conn.execute(
                "UPDATE outbox SET state='stale', "
                "last_error='superseded by a newer accepted operation' "
                "WHERE state='queued' AND outbox_id IN ("
                "  SELECT o.outbox_id FROM outbox o "
                "  WHERE o.state='queued' AND EXISTS ("
                "    SELECT 1 FROM outbox n "
                "    WHERE n.partner_id=o.partner_id AND n.tenant_id=o.tenant_id "
                "      AND n.article_no=o.article_no AND n.seq > o.seq "
                "      AND n.state IN ('queued','in_flight','confirmed')))"
            )
            rows = conn.execute(
                "SELECT o.* FROM outbox o "
                "WHERE o.state='queued' AND "
                "  (o.next_attempt_at IS NULL OR o.next_attempt_at <= ?) "
                "  AND NOT EXISTS ("
                "    SELECT 1 FROM outbox n "
                "    WHERE n.partner_id=o.partner_id AND n.tenant_id=o.tenant_id "
                "      AND n.article_no=o.article_no AND n.seq > o.seq "
                "      AND n.state IN ('queued','in_flight')) "
                "ORDER BY o.seq ASC",
                (now,),
            ).fetchall()
            claimed: list[dict[str, Any]] = []
            for row in rows:
                conn.execute(
                    "UPDATE outbox SET state='in_flight', attempts=attempts+1 "
                    "WHERE outbox_id=? AND state='queued'",
                    (row["outbox_id"],),
                )
                claimed.append(dict(row))
            return claimed

    # ------------------------------------------------------------------
    # Delivery
    # ------------------------------------------------------------------
    async def _deliver(self, row: dict[str, Any]) -> None:
        async with self._semaphore:
            try:
                base_url = await asyncio.to_thread(self._partner_base_url, row["partner_id"])
                if base_url is None:
                    await asyncio.to_thread(
                        self._mark_failed, row["outbox_id"], "partner is no longer registered"
                    )
                    return
                timeout = httpx.Timeout(self.request_timeout)
                async with httpx.AsyncClient(base_url=base_url, timeout=timeout) as client:
                    if row["kind"] == "publish":
                        await self._deliver_publish(client, row)
                    else:
                        await self._deliver_withdraw(client, row)
                await asyncio.to_thread(self._mark_confirmed, row)
            except _Stale as exc:
                await asyncio.to_thread(self._mark_stale, row["outbox_id"], str(exc))
            except _Permanent as exc:
                # A non-retriable protocol rejection (other 4xx): park the row
                # as failed instead of hammering the partner on every tick.
                await asyncio.to_thread(self._mark_failed, row["outbox_id"], str(exc))
            except (httpx.HTTPError, asyncio.TimeoutError) as exc:
                await asyncio.to_thread(self._retry_later, row["outbox_id"], repr(exc))
            except Exception:  # noqa: BLE001 - never let a task kill the loop
                log.exception("delivery of outbox row %s failed", row["outbox_id"])
                await asyncio.to_thread(self._retry_later, row["outbox_id"], "unexpected error")
            finally:
                self._inflight.discard(row["outbox_id"])

    def _partner_base_url(self, partner_id: str) -> str | None:
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT base_url FROM partners WHERE partner_id=?", (partner_id,)
            ).fetchone()
            return None if row is None else row["base_url"]

    def _headers(self, extra: dict[str, str] | None = None) -> dict[str, str]:
        headers = dict(extra or {})
        if self.fault_header:
            headers["X-Fault"] = self.fault_header
        return headers

    async def _deliver_publish(self, client: httpx.AsyncClient, row: dict[str, Any]) -> None:
        manifest = json.loads(row["manifest_json"])
        # 1. stream every frozen blob, one chunked upload per attachment.
        for entry in manifest:
            position = int(entry["position"])
            path = self.storage.frozen_blob(row["outbox_id"], position)

            async def chunk_iter(target_path=path):
                # Blocking disk reads run in worker threads; only one fixed
                # size chunk is buffered at a time regardless of file size.
                def read_block(fh):
                    return fh.read(CHUNK)

                fh = await asyncio.to_thread(open, target_path, "rb")
                try:
                    while True:
                        block = await asyncio.to_thread(read_block, fh)
                        if not block:
                            break
                        yield block
                finally:
                    await asyncio.to_thread(fh.close)

            response = await client.put(
                f"/v1/ingress/blobs/{entry['blob_key']}",
                content=chunk_iter(),
                headers=self._headers(
                    {
                        "X-Blob-Size": str(entry["size_bytes"]),
                        "X-Blob-SHA256": entry["sha256"],
                        "X-Request-Id": f"{row['request_id']}:blob:{position}",
                        "Content-Length": str(entry["size_bytes"]),
                    }
                ),
            )
            self._raise_for_protocol(response, row)

        # 2. atomic publication commit on the partner.
        body = {
            "request_id": row["request_id"],
            "tenant_id": row["tenant_id"],
            "article_no": row["article_no"],
            "seq": int(row["seq"]),
            "title": row["title"],
            "generation_id": row["generation_id"],
            "manifest": manifest,
        }
        response = await client.post(
            "/v1/ingress/publications", json=body, headers=self._headers()
        )
        self._raise_for_protocol(response, row)

    async def _deliver_withdraw(self, client: httpx.AsyncClient, row: dict[str, Any]) -> None:
        body = {
            "request_id": row["request_id"],
            "tenant_id": row["tenant_id"],
            "article_no": row["article_no"],
            "seq": int(row["seq"]),
        }
        response = await client.post(
            "/v1/ingress/withdrawals", json=body, headers=self._headers()
        )
        self._raise_for_protocol(response, row)

    @staticmethod
    def _raise_for_protocol(response: httpx.Response, row: dict[str, Any]) -> None:
        if response.status_code in (200, 201):
            return
        if response.status_code == 409:
            try:
                code = response.json().get("error", {}).get("code", "")
            except Exception:  # noqa: BLE001
                code = ""
            if code == "stale_seq":
                # The partner already applies a newer intent: this row can
                # never become current.  Terminal, no further delivery.
                raise _Stale("partner rejected stale_seq")
            if code == "request_id_reuse":
                # Our request id collided with different parameters on the
                # partner side; retrying cannot succeed.
                raise _Stale("partner rejected request_id_reuse")
        # 5xx / connection-layer problems are retried; other 4xx indicate a
        # real protocol bug and surface as a failed row instead of a hot loop.
        if 400 <= response.status_code < 500:
            raise _Permanent(
                f"permanent HTTP {response.status_code}: {response.text[:300]}"
            )
        response.raise_for_status()

    # ------------------------------------------------------------------
    # Terminal state transitions
    # ------------------------------------------------------------------
    def _mark_confirmed(self, row: dict[str, Any]) -> None:
        from datetime import datetime, timezone

        from .service import recycle_confirmed

        stamp = datetime.now(timezone.utc).isoformat(timespec="microseconds")
        with self.db.write_transaction() as tx:
            updated = tx.conn.execute(
                "UPDATE outbox SET state='confirmed', confirmed_at=?, last_error=NULL, "
                "next_attempt_at=NULL WHERE outbox_id=? AND state='in_flight'",
                (stamp, row["outbox_id"]),
            ).rowcount
            if not updated:
                # A late confirmation after the row was superseded locally:
                # record the fact but never overwrite the newer local intent.
                log.info("ignoring late confirmation for %s", row["outbox_id"])
                return
        # Best-effort reclamation; safe to repeat and restart independently.
        try:
            recycle_confirmed(self.db, self.storage)
        except Exception:  # noqa: BLE001
            log.exception("post-confirm GC failed; it will run again")

    def _mark_stale(self, outbox_id: str, reason: str) -> None:
        with self.db.write_transaction() as tx:
            tx.conn.execute(
                "UPDATE outbox SET state='stale', last_error=?, next_attempt_at=NULL "
                "WHERE outbox_id=? AND state='in_flight'",
                (reason, outbox_id),
            )
            tx.after_commit(self.storage.remove_outbox, outbox_id)

    def _mark_failed(self, outbox_id: str, reason: str) -> None:
        with self.db.write_transaction() as tx:
            tx.conn.execute(
                "UPDATE outbox SET state='failed', last_error=?, next_attempt_at=NULL "
                "WHERE outbox_id=? AND state='in_flight'",
                (reason, outbox_id),
            )

    def _retry_later(self, outbox_id: str, error: str) -> None:
        with self.db.read_connection() as conn:
            row = conn.execute(
                "SELECT attempts FROM outbox WHERE outbox_id=?", (outbox_id,)
            ).fetchone()
            attempts = int(row["attempts"]) if row is not None else 1
        backoff = min(self.max_backoff, 0.5 * (2 ** min(attempts, 6)))
        with self.db.write_transaction() as tx:
            tx.conn.execute(
                "UPDATE outbox SET state='queued', last_error=?, next_attempt_at=? "
                "WHERE outbox_id=? AND state='in_flight'",
                (error, time.monotonic() + backoff, outbox_id),
            )


class _Stale(Exception):
    """Terminal: a newer intent is already in effect at the partner."""


class _Permanent(Exception):
    """Terminal: the partner rejected the request with a non-retriable 4xx."""
