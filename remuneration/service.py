"""Royalty settlement (稿酬结算) for confirmed finalized externalizations.

The partner publication pays the platform per finalized article it carries.
Finance records the money received, any refunds, and the bank outcome of each
payment line.  This package owns that ledger; it never talks to a bank and
never touches the partner inbox.

Model in one paragraph: a *split* (分成) is registered once per confirmed
publish request and maps tenant-scoped author numbers to basis points summing
to exactly 10000.  Every *remittance* (回款) against that publish is then
allocated to the writers in integer cents, with the rounding remainder handed
out one cent at a time by largest fractional part (ties by author number).
Refunds target one remittance, are cumulative per remittance, and claw back
``floor(credit * cumulative_refund / amount_received)`` from each writer, only
the delta versus their previous claw-back; the platform absorbs the rounding
difference.  A payout (付款单) reserves each line's amount against the writer's
available balance before the bank result is known; success converts the
reservation into paid, failure releases it, and a contradictory late result is
refused.

All writes are single ``BEGIN IMMEDIATE`` transactions on the platform's
WAL + ``synchronous=FULL`` SQLite file, so concurrent acceptance is equivalent
to some serial order and every acknowledged result survives a hard restart.
"""

from __future__ import annotations

import json
import uuid
from typing import Any, Iterable

from attachment_service.errors import ServiceError

from .db_access import RemunerationDatabase, utcnow_iso

# A sane upper bound that keeps every derived product comfortably inside a
# signed 64-bit SQLite integer.
MAX_CENTS = 10**12
BASIS_TOTAL = 10_000

SPLIT_KIND = "split"
REMITTANCE_KIND = "remittance"
REFUND_KIND = "refund"
PAYOUT_KIND = "payout"
BANK_KIND = "bank_result"


def _json(value: Any) -> str:
    return json.dumps(value, sort_keys=True, separators=(",", ":"), ensure_ascii=False)


class _Replay(Exception):
    """Internal control-flow signal: return the stored acceptance verbatim."""

    def __init__(self, status_code: int, body: dict[str, Any]) -> None:
        super().__init__("idempotent replay")
        self.status_code = status_code
        self.body = body


# ---------------------------------------------------------------------------
# Value validation (shared by HTTP models and direct service callers)
# ---------------------------------------------------------------------------
def _require_cents(value: Any, field: str) -> int:
    if isinstance(value, bool) or not isinstance(value, int):
        raise ServiceError(422, "invalid_amount", f"{field} must be an integer number of cents")
    if value <= 0:
        raise ServiceError(422, "invalid_amount", f"{field} must be a positive integer")
    if value > MAX_CENTS:
        raise ServiceError(
            422, "invalid_amount", f"{field} must not exceed {MAX_CENTS} cents"
        )
    return int(value)


def _require_text(value: Any, field: str) -> str:
    if not isinstance(value, str) or not value or len(value) > 200:
        raise ServiceError(
            422, "invalid_request", f"{field} must be a non-empty string of at most 200 characters"
        )
    return value


def _require_request_id(value: Any) -> str:
    return _require_text(value, "request_id")


def normalize_shares(shares: Iterable[dict[str, Any]]) -> list[dict[str, Any]]:
    """Validate and canonicalise a split: unique authors, basis points sum 10000."""
    rows: list[dict[str, Any]] = []
    seen: set[str] = set()
    for raw in shares or []:
        if not isinstance(raw, dict):
            raise ServiceError(422, "invalid_shares", "each share must be an object")
        author_no = _require_text(raw.get("author_no"), "author_no")
        basis_points = raw.get("basis_points")
        if isinstance(basis_points, bool) or not isinstance(basis_points, int):
            raise ServiceError(
                422, "invalid_shares", "basis_points must be a positive integer"
            )
        if basis_points <= 0 or basis_points > BASIS_TOTAL:
            raise ServiceError(
                422,
                "invalid_shares",
                f"basis_points must be between 1 and {BASIS_TOTAL}",
                details={"author_no": author_no},
            )
        if author_no in seen:
            raise ServiceError(
                409,
                "duplicate_author",
                "the same author number appears twice in the split",
                details={"author_no": author_no},
            )
        seen.add(author_no)
        rows.append({"author_no": author_no, "basis_points": int(basis_points)})
    if not rows:
        raise ServiceError(422, "invalid_shares", "at least one share is required")
    if sum(row["basis_points"] for row in rows) != BASIS_TOTAL:
        raise ServiceError(
            422,
            "shares_total_mismatch",
            f"basis points must sum to exactly {BASIS_TOTAL}",
            details={"total": sum(row["basis_points"] for row in rows)},
        )
    rows.sort(key=lambda row: row["author_no"])
    return rows


def allocate_cents(amount_cents: int, shares: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Split ``amount_cents`` by basis points.

    Each writer first receives ``floor(amount * bp / 10000)``.  The remaining
    cents (strictly fewer than the number of writers) go one per writer to the
    largest fractional parts, ties broken by ascending author number.
    """
    allocated: list[dict[str, Any]] = []
    remainder_cents = amount_cents
    for row in shares:
        product = amount_cents * row["basis_points"]
        base, fraction = divmod(product, BASIS_TOTAL)
        allocated.append(
            {
                "author_no": row["author_no"],
                "basis_points": row["basis_points"],
                "amount_cents": base,
                "_fraction": fraction,
            }
        )
        remainder_cents -= base
    order = sorted(
        range(len(allocated)),
        key=lambda i: (-allocated[i]["_fraction"], allocated[i]["author_no"]),
    )
    for index in order[:remainder_cents]:
        allocated[index]["amount_cents"] += 1
    for row in allocated:
        row.pop("_fraction", None)
    return allocated


class RemunerationService:
    def __init__(self, db: RemunerationDatabase) -> None:
        self.db = db

    def initialize(self) -> None:
        self.db.initialize()

    # ------------------------------------------------------------------
    # Tenant-unique idempotent write ledger
    # ------------------------------------------------------------------
    def _ledger_check(
        self, conn, tenant_id: str, request_id: str, kind: str, request_hash: str
    ) -> None:
        row = conn.execute(
            "SELECT kind, request_hash, status_code, response_json "
            "FROM remuneration_requests WHERE tenant_id=? AND request_id=?",
            (tenant_id, request_id),
        ).fetchone()
        if row is None:
            return
        if row["kind"] != kind or row["request_hash"] != request_hash:
            raise ServiceError(
                409,
                "request_id_reuse",
                "the request id was already used for a different operation or parameters",
                details={"request_id": request_id, "existing_kind": row["kind"]},
            )
        raise _Replay(int(row["status_code"]), json.loads(row["response_json"]))

    def _ledger_store(
        self,
        conn,
        tenant_id: str,
        request_id: str,
        kind: str,
        request_hash: str,
        status_code: int,
        body: dict[str, Any],
    ) -> None:
        conn.execute(
            "INSERT INTO remuneration_requests"
            "(tenant_id, request_id, kind, request_hash, status_code, response_json, created_at) "
            "VALUES (?, ?, ?, ?, ?, ?, ?)",
            (
                tenant_id,
                request_id,
                kind,
                request_hash,
                status_code,
                _json(body),
                utcnow_iso(),
            ),
        )

    # ------------------------------------------------------------------
    # Publish lookup (confirmed finalizations only, including recycled bytes)
    # ------------------------------------------------------------------
    @staticmethod
    def _publish_row(conn, tenant_id: str, publish_request_id: str):
        return conn.execute(
            "SELECT * FROM outbox WHERE request_id=? AND tenant_id=? "
            "ORDER BY seq DESC LIMIT 1",
            (publish_request_id, tenant_id),
        ).fetchone()

    def _confirmed_publish(self, conn, tenant_id: str, publish_request_id: str):
        row = self._publish_row(conn, tenant_id, publish_request_id)
        if row is None:
            raise ServiceError(
                404,
                "publish_not_found",
                "no externalization request with this id belongs to the tenant",
                details={"publish_request_id": publish_request_id},
            )
        if row["kind"] != "publish":
            raise ServiceError(
                409,
                "not_a_publish",
                "the externalization request is a withdrawal, not a finalized publish",
                details={"publish_request_id": publish_request_id},
            )
        # ``recycled`` only means the frozen delivery bytes were reclaimed after
        # the partner confirmed; the historical confirmation remains valid.
        if row["state"] not in ("confirmed", "recycled") or not row["confirmed_at"]:
            raise ServiceError(
                409,
                "publish_not_confirmed",
                "the externalization request has not been confirmed by the partner",
                details={"publish_request_id": publish_request_id, "state": row["state"]},
            )
        return row

    # ------------------------------------------------------------------
    # Register one split per confirmed finalized publish
    # ------------------------------------------------------------------
    def register_split(
        self,
        *,
        tenant_id: str,
        request_id: str,
        publish_request_id: str,
        shares: list[dict[str, Any]],
    ) -> tuple[int, dict[str, Any]]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        request_id = _require_request_id(request_id)
        publish_request_id = _require_text(publish_request_id, "publish_request_id")
        normalized = normalize_shares(shares)
        request_hash = _json(
            {
                "kind": SPLIT_KIND,
                "publish_request_id": publish_request_id,
                "shares": normalized,
            }
        )
        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._ledger_check(conn, tenant_id, request_id, SPLIT_KIND, request_hash)
            outbox = self._confirmed_publish(conn, tenant_id, publish_request_id)
            existing = conn.execute(
                "SELECT split_id FROM remuneration_splits "
                "WHERE tenant_id=? AND outbox_id=?",
                (tenant_id, outbox["outbox_id"]),
            ).fetchone()
            if existing is not None:
                raise ServiceError(
                    409,
                    "split_exists",
                    "a split is already registered for this finalized publish",
                    details={
                        "publish_request_id": publish_request_id,
                        "split_id": existing["split_id"],
                    },
                )
            split_id = uuid.uuid4().hex
            now = utcnow_iso()
            body = {
                "split_id": split_id,
                "tenant_id": tenant_id,
                "publish_request_id": publish_request_id,
                "outbox_id": outbox["outbox_id"],
                "article_no": outbox["article_no"],
                "partner_id": outbox["partner_id"],
                "shares": normalized,
                "created_at": now,
            }
            conn.execute(
                "INSERT INTO remuneration_splits"
                "(split_id, request_id, tenant_id, outbox_id, publish_request_id, "
                " partner_id, article_no, generation_id, shares_json, response_json, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    split_id,
                    request_id,
                    tenant_id,
                    outbox["outbox_id"],
                    publish_request_id,
                    outbox["partner_id"],
                    outbox["article_no"],
                    outbox["generation_id"],
                    _json(normalized),
                    _json(body),
                    now,
                ),
            )
            self._ledger_store(
                conn, tenant_id, request_id, SPLIT_KIND, request_hash, 201, body
            )
            return 201, body

    # ------------------------------------------------------------------
    # Remittance: received money, allocated to writers
    # ------------------------------------------------------------------
    def record_remittance(
        self,
        *,
        tenant_id: str,
        request_id: str,
        publish_request_id: str,
        amount_cents: int,
    ) -> tuple[int, dict[str, Any]]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        request_id = _require_request_id(request_id)
        publish_request_id = _require_text(publish_request_id, "publish_request_id")
        amount_cents = _require_cents(amount_cents, "amount_cents")
        request_hash = _json(
            {
                "kind": REMITTANCE_KIND,
                "publish_request_id": publish_request_id,
                "amount_cents": amount_cents,
            }
        )
        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._ledger_check(conn, tenant_id, request_id, REMITTANCE_KIND, request_hash)
            outbox = self._confirmed_publish(conn, tenant_id, publish_request_id)
            split = conn.execute(
                "SELECT * FROM remuneration_splits WHERE tenant_id=? AND outbox_id=?",
                (tenant_id, outbox["outbox_id"]),
            ).fetchone()
            if split is None:
                raise ServiceError(
                    409,
                    "split_required",
                    "register the split before recording remittances",
                    details={"publish_request_id": publish_request_id},
                )
            shares = json.loads(split["shares_json"])
            allocated = allocate_cents(amount_cents, shares)
            remittance_id = uuid.uuid4().hex
            now = utcnow_iso()
            conn.execute(
                "INSERT INTO remuneration_remittances"
                "(remittance_id, request_id, tenant_id, outbox_id, publish_request_id, "
                " amount_cents, refunded_cents, response_json, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, 0, '{}', ?)",
                (
                    remittance_id,
                    request_id,
                    tenant_id,
                    outbox["outbox_id"],
                    publish_request_id,
                    amount_cents,
                    now,
                ),
            )
            for credit in allocated:
                conn.execute(
                    "INSERT INTO remuneration_credits"
                    "(remittance_id, tenant_id, author_no, amount_cents, reversed_cents) "
                    "VALUES (?, ?, ?, ?, 0)",
                    (
                        remittance_id,
                        tenant_id,
                        credit["author_no"],
                        credit["amount_cents"],
                    ),
                )
                self._ensure_account(conn, tenant_id, credit["author_no"])
                conn.execute(
                    "UPDATE remuneration_accounts SET gross_earned=gross_earned+?, "
                    "updated_at=? WHERE tenant_id=? AND author_no=?",
                    (
                        credit["amount_cents"],
                        now,
                        tenant_id,
                        credit["author_no"],
                    ),
                )
            body = {
                "remittance_id": remittance_id,
                "tenant_id": tenant_id,
                "publish_request_id": publish_request_id,
                "outbox_id": outbox["outbox_id"],
                "amount_cents": amount_cents,
                "refunded_cents": 0,
                "refundable_cents": amount_cents,
                "credits": [
                    {
                        "author_no": credit["author_no"],
                        "amount_cents": credit["amount_cents"],
                        "reversed_cents": 0,
                    }
                    for credit in allocated
                ],
                "created_at": now,
            }
            conn.execute(
                "UPDATE remuneration_remittances SET response_json=? WHERE remittance_id=?",
                (_json(body), remittance_id),
            )
            self._ledger_store(
                conn, tenant_id, request_id, REMITTANCE_KIND, request_hash, 201, body
            )
            return 201, body

    # ------------------------------------------------------------------
    # Refund: cash back for one remittance, authors clawed back per formula
    # ------------------------------------------------------------------
    def record_refund(
        self,
        *,
        tenant_id: str,
        request_id: str,
        remittance_id: str,
        amount_cents: int,
    ) -> tuple[int, dict[str, Any]]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        request_id = _require_request_id(request_id)
        remittance_id = _require_text(remittance_id, "remittance_id")
        amount_cents = _require_cents(amount_cents, "amount_cents")
        request_hash = _json(
            {
                "kind": REFUND_KIND,
                "remittance_id": remittance_id,
                "amount_cents": amount_cents,
            }
        )
        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._ledger_check(conn, tenant_id, request_id, REFUND_KIND, request_hash)
            remittance = conn.execute(
                "SELECT * FROM remuneration_remittances "
                "WHERE remittance_id=? AND tenant_id=?",
                (remittance_id, tenant_id),
            ).fetchone()
            if remittance is None:
                raise ServiceError(
                    404,
                    "remittance_not_found",
                    "no remittance with this id belongs to the tenant",
                    details={"remittance_id": remittance_id},
                )
            received = int(remittance["amount_cents"])
            previous_cum = int(remittance["refunded_cents"])
            new_cum = previous_cum + amount_cents
            if new_cum > received:
                raise ServiceError(
                    409,
                    "refund_exceeds_remittance",
                    "cumulative refunds cannot exceed the amount received",
                    details={
                        "remittance_id": remittance_id,
                        "amount_cents": received,
                        "refunded_cents": previous_cum,
                        "requested_cents": amount_cents,
                    },
                )
            credits = conn.execute(
                "SELECT * FROM remuneration_credits WHERE remittance_id=? "
                "ORDER BY author_no ASC",
                (remittance_id,),
            ).fetchall()
            reversals: list[dict[str, int]] = []
            total_reversed = 0
            now = utcnow_iso()
            for credit in credits:
                original = int(credit["amount_cents"])
                already = int(credit["reversed_cents"])
                # floor(original * cumulative_refund / amount_received)
                target = original * new_cum // received
                delta = target - already
                if delta:
                    conn.execute(
                        "UPDATE remuneration_credits SET reversed_cents=? "
                        "WHERE remittance_id=? AND author_no=?",
                        (target, remittance_id, credit["author_no"]),
                    )
                    conn.execute(
                        "UPDATE remuneration_accounts SET gross_earned=gross_earned-?, "
                        "updated_at=? WHERE tenant_id=? AND author_no=?",
                        (delta, now, tenant_id, credit["author_no"]),
                    )
                total_reversed += target
                reversals.append(
                    {
                        "author_no": credit["author_no"],
                        "credit_cents": original,
                        "reversed_before_cents": already,
                        "reversed_after_cents": target,
                        "reversed_now_cents": delta,
                    }
                )
            platform_absorbed = amount_cents - sum(r["reversed_now_cents"] for r in reversals)
            conn.execute(
                "UPDATE remuneration_remittances SET refunded_cents=? WHERE remittance_id=?",
                (new_cum, remittance_id),
            )
            refund_id = uuid.uuid4().hex
            body = {
                "refund_id": refund_id,
                "tenant_id": tenant_id,
                "remittance_id": remittance_id,
                "amount_cents": amount_cents,
                "cum_refunded_cents": new_cum,
                "remaining_cents": received - new_cum,
                "author_reversals": reversals,
                "author_reversed_now_cents": sum(
                    r["reversed_now_cents"] for r in reversals
                ),
                "platform_absorbed_cents": platform_absorbed,
                "cum_platform_absorbed_cents": new_cum - total_reversed,
                "fully_refunded": new_cum == received,
                "created_at": now,
            }
            conn.execute(
                "INSERT INTO remuneration_refunds"
                "(refund_id, request_id, tenant_id, remittance_id, amount_cents, "
                " cum_refunded_cents, response_json, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    refund_id,
                    request_id,
                    tenant_id,
                    remittance_id,
                    amount_cents,
                    new_cum,
                    _json(body),
                    now,
                ),
            )
            self._ledger_store(
                conn, tenant_id, request_id, REFUND_KIND, request_hash, 201, body
            )
            return 201, body

    # ------------------------------------------------------------------
    # Payout: reserve every line or reject the whole batch
    # ------------------------------------------------------------------
    def create_payout(
        self, *, tenant_id: str, request_id: str, lines: list[dict[str, Any]]
    ) -> tuple[int, dict[str, Any]]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        request_id = _require_request_id(request_id)
        normalized: list[dict[str, Any]] = []
        seen: set[str] = set()
        if not lines:
            raise ServiceError(422, "invalid_payout", "at least one payout line is required")
        for raw in lines:
            if not isinstance(raw, dict):
                raise ServiceError(422, "invalid_payout", "each payout line must be an object")
            author_no = _require_text(raw.get("author_no"), "author_no")
            amount_cents = _require_cents(raw.get("amount_cents"), "amount_cents")
            if author_no in seen:
                raise ServiceError(
                    409,
                    "duplicate_author",
                    "the same author appears twice in one payout",
                    details={"author_no": author_no},
                )
            seen.add(author_no)
            normalized.append({"author_no": author_no, "amount_cents": amount_cents})
        if len(normalized) > 10_000:
            raise ServiceError(422, "invalid_payout", "too many payout lines")
        request_hash = _json({"kind": PAYOUT_KIND, "lines": normalized})
        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._ledger_check(conn, tenant_id, request_id, PAYOUT_KIND, request_hash)
            shortages: list[dict[str, Any]] = []
            for line in normalized:
                ok, available = self._secure_available(
                    conn, tenant_id, line["author_no"], line["amount_cents"]
                )
                if not ok:
                    shortages.append(
                        {
                            "author_no": line["author_no"],
                            "requested_cents": line["amount_cents"],
                            "available_cents": available,
                        }
                    )
            if shortages:
                raise ServiceError(
                    409,
                    "insufficient_available",
                    "at least one line exceeds the author's payable balance; "
                    "the whole payout was rejected",
                    details={"shortages": shortages},
                )
            payout_id = uuid.uuid4().hex
            now = utcnow_iso()
            total = sum(line["amount_cents"] for line in normalized)
            conn.execute(
                "INSERT INTO remuneration_payouts"
                "(payout_id, request_id, tenant_id, total_cents, response_json, created_at) "
                "VALUES (?, ?, ?, ?, '{}', ?)",
                (payout_id, request_id, tenant_id, total, now),
            )
            out_lines: list[dict[str, Any]] = []
            for line_no, line in enumerate(normalized):
                self._ensure_account(conn, tenant_id, line["author_no"])
                conn.execute(
                    "INSERT INTO remuneration_payout_lines"
                    "(payout_id, line_no, tenant_id, author_no, amount_cents, outcome) "
                    "VALUES (?, ?, ?, ?, ?, 'pending')",
                    (
                        payout_id,
                        line_no,
                        tenant_id,
                        line["author_no"],
                        line["amount_cents"],
                    ),
                )
                conn.execute(
                    "UPDATE remuneration_accounts SET reserved_total=reserved_total+?, "
                    "updated_at=? WHERE tenant_id=? AND author_no=?",
                    (
                        line["amount_cents"],
                        now,
                        tenant_id,
                        line["author_no"],
                    ),
                )
                out_lines.append(
                    {
                        "line_no": line_no,
                        "author_no": line["author_no"],
                        "amount_cents": line["amount_cents"],
                        "outcome": "pending",
                    }
                )
            body = {
                "payout_id": payout_id,
                "tenant_id": tenant_id,
                "total_cents": total,
                "lines": out_lines,
                "created_at": now,
            }
            conn.execute(
                "UPDATE remuneration_payouts SET response_json=? WHERE payout_id=?",
                (_json(body), payout_id),
            )
            self._ledger_store(
                conn, tenant_id, request_id, PAYOUT_KIND, request_hash, 201, body
            )
            return 201, body

    # ------------------------------------------------------------------
    # Bank result per line (out of order, possibly repeated or contradictory)
    # ------------------------------------------------------------------
    def record_bank_result(
        self,
        *,
        tenant_id: str,
        request_id: str,
        payout_id: str,
        line_no: int | None,
        author_no: str | None,
        outcome: str,
    ) -> tuple[int, dict[str, Any]]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        request_id = _require_request_id(request_id)
        payout_id = _require_text(payout_id, "payout_id")
        if outcome not in ("succeeded", "failed"):
            raise ServiceError(
                422, "invalid_outcome", "outcome must be 'succeeded' or 'failed'"
            )
        if (line_no is None) == (author_no is None):
            raise ServiceError(
                422,
                "invalid_line",
                "provide exactly one of line_no or author_no",
            )
        if line_no is not None and (
            isinstance(line_no, bool) or not isinstance(line_no, int) or line_no < 0
        ):
            raise ServiceError(422, "invalid_line", "line_no must be a non-negative integer")
        if author_no is not None:
            author_no = _require_text(author_no, "author_no")
        request_hash = _json(
            {
                "kind": BANK_KIND,
                "payout_id": payout_id,
                "line_no": line_no,
                "author_no": author_no,
                "outcome": outcome,
            }
        )
        with self.db.write_transaction() as tx:
            conn = tx.conn
            self._ledger_check(conn, tenant_id, request_id, BANK_KIND, request_hash)
            payout = conn.execute(
                "SELECT * FROM remuneration_payouts WHERE payout_id=? AND tenant_id=?",
                (payout_id, tenant_id),
            ).fetchone()
            if payout is None:
                raise ServiceError(
                    404,
                    "payout_not_found",
                    "no payout with this id belongs to the tenant",
                    details={"payout_id": payout_id},
                )
            if line_no is not None:
                line = conn.execute(
                    "SELECT * FROM remuneration_payout_lines "
                    "WHERE payout_id=? AND line_no=?",
                    (payout_id, line_no),
                ).fetchone()
            else:
                line = conn.execute(
                    "SELECT * FROM remuneration_payout_lines "
                    "WHERE payout_id=? AND author_no=?",
                    (payout_id, author_no),
                ).fetchone()
            if line is None:
                raise ServiceError(
                    404,
                    "line_not_found",
                    "the payout has no such line",
                    details={"payout_id": payout_id, "line_no": line_no,
                             "author_no": author_no},
                )
            now = utcnow_iso()
            applied = False
            duplicate = False
            amount = int(line["amount_cents"])
            if line["outcome"] == "pending":
                if outcome == "succeeded":
                    conn.execute(
                        "UPDATE remuneration_payout_lines SET outcome='succeeded', "
                        "resolved_at=? WHERE payout_id=? AND line_no=?",
                        (now, payout_id, int(line["line_no"])),
                    )
                    conn.execute(
                        "UPDATE remuneration_accounts SET reserved_total=reserved_total-?, "
                        "paid_total=paid_total+?, updated_at=? "
                        "WHERE tenant_id=? AND author_no=?",
                        (amount, amount, now, tenant_id, line["author_no"]),
                    )
                else:
                    conn.execute(
                        "UPDATE remuneration_payout_lines SET outcome='failed', "
                        "resolved_at=? WHERE payout_id=? AND line_no=?",
                        (now, payout_id, int(line["line_no"])),
                    )
                    conn.execute(
                        "UPDATE remuneration_accounts SET reserved_total=reserved_total-?, "
                        "updated_at=? WHERE tenant_id=? AND author_no=?",
                        (amount, now, tenant_id, line["author_no"]),
                    )
                applied = True
            else:
                if line["outcome"] != outcome:
                    raise ServiceError(
                        409,
                        "conflicting_bank_result",
                        "the line already has the opposite bank outcome",
                        details={
                            "payout_id": payout_id,
                            "line_no": int(line["line_no"]),
                            "author_no": line["author_no"],
                            "recorded_outcome": line["outcome"],
                            "reported_outcome": outcome,
                        },
                    )
                duplicate = True
            conn.execute(
                "INSERT INTO remuneration_bank_results"
                "(tenant_id, request_id, payout_id, line_no, outcome, applied, duplicate, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?, ?)",
                (
                    tenant_id,
                    request_id,
                    payout_id,
                    int(line["line_no"]),
                    outcome,
                    int(applied),
                    int(duplicate),
                    now,
                ),
            )
            body = {
                "payout_id": payout_id,
                "line_no": int(line["line_no"]),
                "author_no": line["author_no"],
                "amount_cents": amount,
                "outcome": outcome,
                "line_outcome": outcome,
                "applied": applied,
                "duplicate": duplicate,
                "resolved_at": now if applied else line["resolved_at"],
            }
            self._ledger_store(
                conn, tenant_id, request_id, BANK_KIND, request_hash, 200, body
            )
            return 200, body

    # ------------------------------------------------------------------
    # Queries
    # ------------------------------------------------------------------
    def get_split(self, tenant_id: str, publish_request_id: str) -> dict[str, Any]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        publish_request_id = _require_text(publish_request_id, "publish_request_id")
        with self.db.read() as conn:
            split = conn.execute(
                "SELECT * FROM remuneration_splits WHERE tenant_id=? AND publish_request_id=?",
                (tenant_id, publish_request_id),
            ).fetchone()
            if split is None:
                raise ServiceError(
                    404,
                    "split_not_found",
                    "no split is registered for this finalized publish",
                    details={"publish_request_id": publish_request_id},
                )
            remittances = conn.execute(
                "SELECT * FROM remuneration_remittances "
                "WHERE tenant_id=? AND outbox_id=? ORDER BY created_at ASC, remittance_id ASC",
                (tenant_id, split["outbox_id"]),
            ).fetchall()
            body = json.loads(split["response_json"])
            body["remittances"] = [
                {
                    "remittance_id": r["remittance_id"],
                    "amount_cents": int(r["amount_cents"]),
                    "refunded_cents": int(r["refunded_cents"]),
                    "refundable_cents": int(r["amount_cents"]) - int(r["refunded_cents"]),
                    "created_at": r["created_at"],
                }
                for r in remittances
            ]
            body["total_received_cents"] = sum(int(r["amount_cents"]) for r in remittances)
            body["total_refunded_cents"] = sum(int(r["refunded_cents"]) for r in remittances)
            return body

    def get_remittance(self, tenant_id: str, remittance_id: str) -> dict[str, Any]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        remittance_id = _require_text(remittance_id, "remittance_id")
        with self.db.read() as conn:
            row = conn.execute(
                "SELECT * FROM remuneration_remittances "
                "WHERE remittance_id=? AND tenant_id=?",
                (remittance_id, tenant_id),
            ).fetchone()
            if row is None:
                raise ServiceError(
                    404,
                    "remittance_not_found",
                    "no remittance with this id belongs to the tenant",
                    details={"remittance_id": remittance_id},
                )
            credits = conn.execute(
                "SELECT * FROM remuneration_credits WHERE remittance_id=? "
                "ORDER BY author_no ASC",
                (remittance_id,),
            ).fetchall()
            refunds = conn.execute(
                "SELECT * FROM remuneration_refunds WHERE tenant_id=? AND remittance_id=? "
                "ORDER BY created_at ASC, refund_id ASC",
                (tenant_id, remittance_id),
            ).fetchall()
            received = int(row["amount_cents"])
            refunded = int(row["refunded_cents"])
            return {
                "remittance_id": remittance_id,
                "tenant_id": tenant_id,
                "publish_request_id": row["publish_request_id"],
                "outbox_id": row["outbox_id"],
                "amount_cents": received,
                "refunded_cents": refunded,
                "refundable_cents": received - refunded,
                "fully_refunded": refunded == received,
                "created_at": row["created_at"],
                "credits": [
                    {
                        "author_no": c["author_no"],
                        "amount_cents": int(c["amount_cents"]),
                        "reversed_cents": int(c["reversed_cents"]),
                        "net_cents": int(c["amount_cents"]) - int(c["reversed_cents"]),
                    }
                    for c in credits
                ],
                "refunds": [json.loads(r["response_json"]) for r in refunds],
            }

    def get_payout(self, tenant_id: str, payout_id: str) -> dict[str, Any]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        payout_id = _require_text(payout_id, "payout_id")
        with self.db.read() as conn:
            payout = conn.execute(
                "SELECT * FROM remuneration_payouts WHERE payout_id=? AND tenant_id=?",
                (payout_id, tenant_id),
            ).fetchone()
            if payout is None:
                raise ServiceError(
                    404,
                    "payout_not_found",
                    "no payout with this id belongs to the tenant",
                    details={"payout_id": payout_id},
                )
            lines = conn.execute(
                "SELECT * FROM remuneration_payout_lines WHERE payout_id=? "
                "ORDER BY line_no ASC",
                (payout_id,),
            ).fetchall()
            results = conn.execute(
                "SELECT * FROM remuneration_bank_results WHERE payout_id=? "
                "ORDER BY created_at ASC, request_id ASC, line_no ASC",
                (payout_id,),
            ).fetchall()
            return {
                "payout_id": payout_id,
                "tenant_id": tenant_id,
                "total_cents": int(payout["total_cents"]),
                "created_at": payout["created_at"],
                "outcomes": {
                    "pending": sum(1 for line in lines if line["outcome"] == "pending"),
                    "succeeded": sum(1 for line in lines if line["outcome"] == "succeeded"),
                    "failed": sum(1 for line in lines if line["outcome"] == "failed"),
                },
                "lines": [
                    {
                        "line_no": int(line["line_no"]),
                        "author_no": line["author_no"],
                        "amount_cents": int(line["amount_cents"]),
                        "outcome": line["outcome"],
                        "resolved_at": line["resolved_at"],
                    }
                    for line in lines
                ],
                "bank_results": [
                    {
                        "request_id": r["request_id"],
                        "line_no": int(r["line_no"]),
                        "outcome": r["outcome"],
                        "applied": bool(r["applied"]),
                        "duplicate": bool(r["duplicate"]),
                        "created_at": r["created_at"],
                    }
                    for r in results
                ],
            }

    def get_author(self, tenant_id: str, author_no: str) -> dict[str, Any]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        author_no = _require_text(author_no, "author_no")
        with self.db.read() as conn:
            account = conn.execute(
                "SELECT * FROM remuneration_accounts WHERE tenant_id=? AND author_no=?",
                (tenant_id, author_no),
            ).fetchone()
            credits = conn.execute(
                "SELECT * FROM remuneration_credits WHERE tenant_id=? AND author_no=? "
                "ORDER BY remittance_id ASC",
                (tenant_id, author_no),
            ).fetchall()
            return self._author_body(tenant_id, author_no, account, credits)

    def list_authors(self, tenant_id: str) -> dict[str, Any]:
        tenant_id = _require_text(tenant_id, "tenant_id")
        with self.db.read() as conn:
            accounts = conn.execute(
                "SELECT * FROM remuneration_accounts WHERE tenant_id=? ORDER BY author_no ASC",
                (tenant_id,),
            ).fetchall()
            return {
                "tenant_id": tenant_id,
                "authors": [
                    self._author_body(tenant_id, row["author_no"], row, [])
                    for row in accounts
                ],
            }

    # ------------------------------------------------------------------
    # Internal helpers
    # ------------------------------------------------------------------
    @staticmethod
    def _ensure_account(conn, tenant_id: str, author_no: str) -> None:
        now = utcnow_iso()
        conn.execute(
            "INSERT OR IGNORE INTO remuneration_accounts"
            "(tenant_id, author_no, gross_earned, paid_total, reserved_total, "
            " created_at, updated_at) VALUES (?, ?, 0, 0, 0, ?, ?)",
            (tenant_id, author_no, now, now),
        )

    @staticmethod
    def _secure_available(
        conn, tenant_id: str, author_no: str, requested: int
    ) -> tuple[bool, int]:
        """Single-statement conditional reservation check.

        The read and the reservation happen in one ``BEGIN IMMEDIATE``
        transaction, so this is already serialized.  Formulating the check as
        one SQL predicate (rather than Python arithmetic) additionally keeps
        it airtight if the surrounding transaction is ever relaxed.
        """
        row = conn.execute(
            "SELECT CASE WHEN gross_earned - paid_total - reserved_total >= ? "
            "THEN 1 ELSE 0 END AS ok, "
            "gross_earned - paid_total - reserved_total AS raw_available "
            "FROM remuneration_accounts WHERE tenant_id=? AND author_no=?",
            (requested, tenant_id, author_no),
        ).fetchone()
        raw = max(0, int(row["raw_available"])) if row is not None else 0
        return bool(row is not None and int(row["ok"])), raw

    def _author_body(self, tenant_id: str, author_no: str, account, credits) -> dict[str, Any]:
        gross = int(account["gross_earned"]) if account is not None else 0
        paid = int(account["paid_total"]) if account is not None else 0
        reserved = int(account["reserved_total"]) if account is not None else 0
        return {
            "tenant_id": tenant_id,
            "author_no": author_no,
            "net_earned_cents": gross,
            "paid_cents": paid,
            "reserved_cents": reserved,
            "debt_cents": max(0, paid - gross),
            "available_cents": max(0, gross - paid - reserved),
            "credits": [
                {
                    "remittance_id": c["remittance_id"],
                    "amount_cents": int(c["amount_cents"]),
                    "reversed_cents": int(c["reversed_cents"]),
                    "net_cents": int(c["amount_cents"]) - int(c["reversed_cents"]),
                }
                for c in credits
            ],
        }
