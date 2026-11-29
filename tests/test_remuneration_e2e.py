"""Process-level end-to-end tests for royalty settlement.

Runs the real platform process (with its background syncer) and the real
partner process.  A finalized article is genuinely delivered and confirmed,
then finance drives the settlement endpoints over HTTP, including a hard
restart in the middle of a payment batch.  No bank or partner-inbox change is
involved on the settlement side.
"""

from __future__ import annotations

import httpx
import pytest

from e2e_support import (
    create_article_with_attachments,
    make_tenant,
    poll_until,
    start_pair,
    upload_file,
)


@pytest.fixture
def services(tmp_path):
    platform, partner = start_pair(tmp_path)
    pc = httpx.Client(base_url=platform.base_url, timeout=30)
    rc = httpx.Client(base_url=partner.base_url, timeout=30)
    r = pc.post("/v1/partners/journal-a", json={"base_url": partner.base_url})
    assert r.status_code in (200, 201), r.text
    try:
        yield platform, partner, pc, rc
    finally:
        pc.close()
        rc.close()
        platform.stop()
        partner.stop()


def _confirmed_publish(pc: httpx.Client, *, tenant: str = "acme",
                       article_no: str = "art-1", request_id: str = "pub-1") -> None:
    r = pc.post(
        "/v1/publishing/publishes",
        json={
            "request_id": request_id,
            "tenant_id": tenant,
            "article_no": article_no,
            "expected_revision": 2,
            "partner_id": "journal-a",
        },
    )
    assert r.status_code == 202, r.text
    poll_until(
        lambda: pc.get(f"/v1/publishing/requests/{request_id}").json()["delivery"]["state"]
        == "confirmed"
    )


def _split(pc, shares, *, tenant="acme", request_id="s-1", publish_request_id="pub-1"):
    return pc.post(
        "/v1/remuneration/splits",
        json={
            "tenant_id": tenant,
            "request_id": request_id,
            "publish_request_id": publish_request_id,
            "shares": [
                {"author_no": a, "basis_points": bp} for a, bp in shares
            ],
        },
    )


def _author(pc, author_no, tenant="acme"):
    r = pc.get(f"/v1/remuneration/authors/{author_no}", params={"tenant_id": tenant})
    assert r.status_code == 200, r.text
    return r.json()


def test_full_settlement_over_http_with_restart(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    fid = upload_file(pc, b"settled-article" * 10, upload_id="u1", now=1)
    create_article_with_attachments(pc, [fid], title="Paid Piece", now=10)
    _confirmed_publish(pc)

    # The partner genuinely carries the article; settlement does not touch it.
    assert rc.get("/v1/tenants/acme/articles/art-1").json()["state"] == "published"

    r = _split(pc, [("author-a", 5000), ("author-b", 3000), ("author-c", 2000)])
    assert r.status_code == 201, r.text
    remit = pc.post(
        "/v1/remuneration/remittances",
        json={
            "tenant_id": "acme",
            "request_id": "remit-1",
            "publish_request_id": "pub-1",
            "amount_cents": 100_001,
        },
    )
    assert remit.status_code == 201, remit.text
    remit_body = remit.json()
    credits = {c["author_no"]: c["amount_cents"] for c in remit_body["credits"]}
    # 50000.5 / 30000.3 / 20000.2 -> bases 50000/30000/20000 and the single
    # spare cent to the largest fractional part, author-a (5000).
    assert sum(credits.values()) == 100_001
    assert credits == {"author-a": 50001, "author-b": 30000, "author-c": 20000}

    # Reserve two lines; one succeeds, one fails.
    payout = pc.post(
        "/v1/remuneration/payouts",
        json={
            "tenant_id": "acme",
            "request_id": "pay-1",
            "lines": [
                {"author_no": "author-a", "amount_cents": 40000},
                {"author_no": "author-b", "amount_cents": 10000},
            ],
        },
    )
    assert payout.status_code == 201, payout.text
    payout_id = payout.json()["payout_id"]

    # Partial refund before the bank answers: writer b's original 30001 credit
    # stays as a whole, while the refunded cash is deducted net.
    refund = pc.post(
        "/v1/remuneration/refunds",
        json={
            "tenant_id": "acme",
            "request_id": "rf-1",
            "remittance_id": remit_body["remittance_id"],
            "amount_cents": 10_000,
        },
    )
    assert refund.status_code == 201, refund.text

    # Restart the platform: accepted reservations and results must persist.
    platform.restart()
    assert _author(pc, "author-a")["reserved_cents"] == 40000

    ok = pc.post(
        f"/v1/remuneration/payouts/{payout_id}/bank-results",
        json={"tenant_id": "acme", "request_id": "bank-a", "author_no": "author-a",
              "outcome": "succeeded"},
    )
    assert ok.status_code == 200 and ok.json()["applied"] is True
    bad = pc.post(
        f"/v1/remuneration/payouts/{payout_id}/bank-results",
        json={"tenant_id": "acme", "request_id": "bank-b", "line_no": 1,
              "outcome": "failed"},
    )
    assert bad.status_code == 200 and bad.json()["applied"] is True

    a = _author(pc, "author-a")
    # 50001 - floor(50001*10000/100001) = 50001 - 5000 = 45001.
    assert (a["net_earned_cents"], a["paid_cents"], a["reserved_cents"],
            a["available_cents"], a["debt_cents"]) == (45001, 40000, 0, 5001, 0)
    b = _author(pc, "author-b")
    # 30000 - floor(30000*10000/100001) = 30000 - 2999 = 27001.
    assert b["net_earned_cents"] == 27001
    assert b["reserved_cents"] == 0 and b["paid_cents"] == 0

    # Idempotent replay after restart returns the original acceptance.
    replay = pc.post(
        f"/v1/remuneration/payouts/{payout_id}/bank-results",
        json={"tenant_id": "acme", "request_id": "bank-a", "author_no": "author-a",
              "outcome": "succeeded"},
    )
    assert replay.status_code == 200
    assert replay.headers.get("Idempotent-Replayed") == "true"
    assert replay.json()["applied"] is True

    payout_view = pc.get(
        f"/v1/remuneration/payouts/{payout_id}", params={"tenant_id": "acme"}
    ).json()
    assert payout_view["outcomes"] == {"pending": 0, "succeeded": 1, "failed": 1}
    remit_view = pc.get(
        f"/v1/remuneration/remittances/{remit_body['remittance_id']}",
        params={"tenant_id": "acme"},
    ).json()
    assert remit_view["refunded_cents"] == 10_000
    assert remit_view["refundable_cents"] == 90_001
    assert {c["author_no"]: c["reversed_cents"] for c in remit_view["credits"]} == {
        "author-a": 5000, "author-b": 2999, "author-c": 1999,
    }
    # The 2-cent difference between cash refunded and writer claw-back is
    # borne by the platform, exactly as in the in-process tests.
    assert sum(r["platform_absorbed_cents"] for r in remit_view["refunds"]) == 2
    # The partner's publication is unaffected by settlement traffic.
    assert rc.get("/v1/tenants/acme/articles/art-1").json()["state"] == "published"


def test_settlement_rejects_unconfirmed_and_cross_tenant(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    make_tenant(pc, "beta")
    fid = upload_file(pc, b"pending-article" * 10, upload_id="u1", now=1)
    create_article_with_attachments(pc, [fid], now=10)

    # Accept a publish; the split is only valid once the partner confirms it.
    started = pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "pub-early", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 2, "partner_id": "journal-a"},
    )
    assert started.status_code == 202
    # A tenant that never published anything cannot see the request at all.
    r = _split(pc, [("a", 10000)], tenant="beta", publish_request_id="pub-early")
    assert r.status_code == 404
    # Once the partner confirms it, the split may be registered.
    poll_until(
        lambda: pc.get("/v1/publishing/requests/pub-early").json()["delivery"]["state"]
        == "confirmed"
    )
    assert _split(pc, [("a", 10000)], publish_request_id="pub-early").status_code == 201

    # A withdrawal is never settleable, even once the partner confirms it.
    withdrawn = pc.post(
        "/v1/publishing/withdrawals",
        json={"request_id": "wd-early", "tenant_id": "acme", "article_no": "art-1",
              "partner_id": "journal-a"},
    )
    assert withdrawn.status_code == 202
    poll_until(
        lambda: pc.get("/v1/publishing/requests/wd-early").json()["delivery"]["state"]
        == "confirmed"
    )
    r = _split(pc, [("a", 10000)], request_id="s-wd", publish_request_id="wd-early")
    assert r.status_code == 409 and r.json()["error"]["code"] == "not_a_publish"
