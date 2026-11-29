"""SQLite schema for the royalty settlement (稿酬结算) ledger.

These tables live in the platform's SQLite file (the same file the attachment
service and the outbound-publication workflow use) but are owned entirely by
this package.  Every monetary column is an integer number of cents (分); no
floating point is ever used for money.

Definitions used throughout:

``gross_earned``
    A writer's cumulative *net* royalty: everything credited by accepted
    remittances minus everything clawed back by refunds.  It is also net of
    the platform-borne rounding remainder, which never belongs to a writer.

``reserved``
    Cents held by payment rows that were accepted but whose bank outcome is
    still unknown.

``paid``
    Cents of payment rows whose bank result is ``succeeded``.

``debt`` (欠额)
    ``max(0, paid - gross_earned)``.  It only ever reflects money already
    paid out in excess of what the writer earned; accepted-but-unresolved
    payments do not create debt.

``available`` (可付余额)
    ``max(0, gross_earned - paid - reserved)``.

A payment row can never be accepted beyond the writer's ``available``, so
``paid`` only exceeds ``gross_earned`` after a refund lands while payments are
already settling.  Future income then has to fill that excess (the debt)
before anything becomes payable again.
"""

from __future__ import annotations

SCHEMA = """
-- The tenant-unique idempotency ledger for *every* settlement write request.
-- ``kind`` distinguishes operations so reusing an id for a different
-- operation (or with different parameters) can be refused.
CREATE TABLE IF NOT EXISTS remuneration_requests (
    tenant_id      TEXT NOT NULL,
    request_id     TEXT NOT NULL,
    kind           TEXT NOT NULL,
    request_hash   TEXT NOT NULL,
    status_code    INTEGER NOT NULL,
    response_json  TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    PRIMARY KEY (tenant_id, request_id)
);

-- One split (分成) may be registered per confirmed finalized publish.  The
-- split is immutable afterwards.
CREATE TABLE IF NOT EXISTS remuneration_splits (
    split_id       TEXT PRIMARY KEY,
    request_id     TEXT NOT NULL,
    tenant_id      TEXT NOT NULL,
    outbox_id      TEXT NOT NULL,
    publish_request_id TEXT NOT NULL,
    partner_id     TEXT NOT NULL,
    article_no     TEXT NOT NULL,
    generation_id  TEXT NOT NULL,
    shares_json    TEXT NOT NULL,
    response_json  TEXT NOT NULL,
    created_at     TEXT NOT NULL,
    UNIQUE (tenant_id, outbox_id)
);
CREATE INDEX IF NOT EXISTS idx_remun_splits_outbox
    ON remuneration_splits(tenant_id, outbox_id);

-- One writer account per (tenant, author).  Author numbers are tenant-scoped
-- and may be shared by any number of finalized articles.
CREATE TABLE IF NOT EXISTS remuneration_accounts (
    tenant_id      TEXT NOT NULL,
    author_no      TEXT NOT NULL,
    gross_earned   INTEGER NOT NULL DEFAULT 0 CHECK (gross_earned >= 0),
    paid_total     INTEGER NOT NULL DEFAULT 0 CHECK (paid_total >= 0),
    reserved_total INTEGER NOT NULL DEFAULT 0 CHECK (reserved_total >= 0),
    created_at     TEXT NOT NULL,
    updated_at     TEXT NOT NULL,
    PRIMARY KEY (tenant_id, author_no)
);
CREATE INDEX IF NOT EXISTS idx_remun_accounts_tenant
    ON remuneration_accounts(tenant_id);

-- A remittance is money actually received for one confirmed publish outbox
-- row.  Several independent remittances may point at the same outbox row.
CREATE TABLE IF NOT EXISTS remuneration_remittances (
    remittance_id  TEXT PRIMARY KEY,
    request_id     TEXT NOT NULL,
    tenant_id      TEXT NOT NULL,
    outbox_id      TEXT NOT NULL,
    publish_request_id TEXT NOT NULL,
    amount_cents   INTEGER NOT NULL CHECK (amount_cents > 0),
    refunded_cents INTEGER NOT NULL DEFAULT 0 CHECK (refunded_cents >= 0),
    response_json  TEXT NOT NULL,
    created_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_remun_remit_outbox
    ON remuneration_remittances(tenant_id, outbox_id);

-- Every writer's entitlement for one accepted remittance, in integer cents.
-- ``reversed_cents`` is the cumulative amount clawed back over all refunds of
-- that remittance.
CREATE TABLE IF NOT EXISTS remuneration_credits (
    remittance_id  TEXT NOT NULL,
    tenant_id      TEXT NOT NULL,
    author_no      TEXT NOT NULL,
    amount_cents   INTEGER NOT NULL CHECK (amount_cents >= 0),
    reversed_cents INTEGER NOT NULL DEFAULT 0 CHECK (reversed_cents >= 0),
    PRIMARY KEY (remittance_id, author_no),
    CHECK (reversed_cents <= amount_cents)
);
CREATE INDEX IF NOT EXISTS idx_remun_credits_author
    ON remuneration_credits(tenant_id, author_no);

-- A refund always targets exactly one remittance.  ``amount_cents`` is the
-- cash refunded *by this operation*; ``cum_refunded_cents`` snapshots the
-- remittance's cumulative refunded total after applying it.
CREATE TABLE IF NOT EXISTS remuneration_refunds (
    refund_id          TEXT PRIMARY KEY,
    request_id         TEXT NOT NULL,
    tenant_id          TEXT NOT NULL,
    remittance_id      TEXT NOT NULL,
    amount_cents       INTEGER NOT NULL CHECK (amount_cents > 0),
    cum_refunded_cents INTEGER NOT NULL CHECK (cum_refunded_cents > 0),
    response_json      TEXT NOT NULL,
    created_at         TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_remun_refunds_remit
    ON remuneration_refunds(tenant_id, remittance_id);

CREATE TABLE IF NOT EXISTS remuneration_payouts (
    payout_id      TEXT PRIMARY KEY,
    request_id     TEXT NOT NULL,
    tenant_id      TEXT NOT NULL,
    total_cents    INTEGER NOT NULL CHECK (total_cents > 0),
    response_json  TEXT NOT NULL,
    created_at     TEXT NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_remun_payouts_tenant
    ON remuneration_payouts(tenant_id);

-- One reservation per payout line.  ``amount_cents`` never changes; only the
-- bank outcome does.
CREATE TABLE IF NOT EXISTS remuneration_payout_lines (
    payout_id      TEXT NOT NULL,
    line_no        INTEGER NOT NULL CHECK (line_no >= 0),
    tenant_id      TEXT NOT NULL,
    author_no      TEXT NOT NULL,
    amount_cents   INTEGER NOT NULL CHECK (amount_cents > 0),
    outcome        TEXT NOT NULL CHECK (outcome IN ('pending','succeeded','failed')),
    resolved_at    TEXT,
    PRIMARY KEY (payout_id, line_no),
    UNIQUE (payout_id, author_no)
);
CREATE INDEX IF NOT EXISTS idx_remun_lines_author
    ON remuneration_payout_lines(tenant_id, author_no);

-- The bank reports outcomes per line, possibly out of order.  Every report is
-- kept for audit; ``applied`` says whether it changed the line, ``duplicate``
-- says it merely repeated an already-known outcome.
CREATE TABLE IF NOT EXISTS remuneration_bank_results (
    tenant_id      TEXT NOT NULL,
    request_id     TEXT NOT NULL,
    payout_id      TEXT NOT NULL,
    line_no        INTEGER NOT NULL,
    outcome        TEXT NOT NULL CHECK (outcome IN ('succeeded','failed')),
    applied        INTEGER NOT NULL CHECK (applied IN (0, 1)),
    duplicate      INTEGER NOT NULL CHECK (duplicate IN (0, 1)),
    created_at     TEXT NOT NULL,
    PRIMARY KEY (tenant_id, request_id, line_no)
);
CREATE INDEX IF NOT EXISTS idx_remun_bank_line
    ON remuneration_bank_results(payout_id, line_no);
"""
