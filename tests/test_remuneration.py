"""Regression tests for royalty settlement (稿酬结算).

In-process, real SQLite and the real FastAPI stack.  These cover the money
arithmetic (splitting, refund claw-back, debt), the payout reservation state
machine with out-of-order bank results, tenant-level request idempotency, and
the required "partial refund meets an unsettled payout" scenario.
"""

from __future__ import annotations

import hashlib

import pytest
from fastapi.testclient import TestClient

from attachment_service.api import create_app
from attachment_service.db import Database
from attachment_service.service import AttachmentService
from attachment_service.storage import Storage
from publishing.api import install_publishing
from remuneration.api import install_remuneration
from remuneration.db_access import utcnow_iso


@pytest.fixture
def platform(tmp_path):
    root = tmp_path / "platform"
    svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    svc.initialize()
    app = create_app(svc)
    install_publishing(app, svc, enable_syncer=False)
    install_remuneration(app, svc)
    with TestClient(app) as c:
        yield c, app, root


def _tenant(c: TestClient, tenant: str = "acme") -> None:
    r = c.post(f"/v1/tenants/{tenant}", json={"capacity_bytes": 10_000_000, "now": 0})
    assert r.status_code in (200, 201), r.text


_CLOCK = {"n": 0}


def _next_now(step: int = 4) -> int:
    _CLOCK["n"] += step
    return _CLOCK["n"] - step


def _confirmed_publish(
    c: TestClient,
    *,
    tenant: str = "acme",
    publish_request_id: str = "pub-1",
    article_no: str = "art-1",
    state: str = "confirmed",
) -> None:
    """Make one real, confirmed publish outbox row through the normal accept path."""
    headers = {"X-Tenant-Id": tenant}
    base = _next_now(4)
    data = b"finalized-bytes"
    upload_id = f"u-{tenant}-{article_no}"
    c.post(
        "/v1/uploads",
        json={
            "total_bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "deadline": 1_000_000,
            "now": base + 1,
            "upload_id": upload_id,
        },
        headers=headers,
    )
    c.put(
        f"/v1/uploads/{upload_id}/segments",
        params={"start": 0, "end": len(data), "now": base + 2},
        content=data,
        headers=headers,
    )
    file_id = c.post(
        f"/v1/uploads/{upload_id}/complete", json={"now": base + 3}, headers=headers
    ).json()["file_id"]
    c.post(
        f"/v1/articles/{article_no}", json={"title": "T", "now": base + 4}, headers=headers
    )
    c.put(
        f"/v1/articles/{article_no}/attachments",
        json={"expected_revision": 1, "file_ids": [file_id], "now": base + 5},
        headers=headers,
    )
    # Partner configuration is not needed when the syncer is off, but the
    # accept path validates the partner id.
    if c.get("/v1/partners").json()["partners"] == []:
        c.post("/v1/partners/j1", json={"base_url": "http://127.0.0.1:9"})
    r = c.post(
        "/v1/publishing/publishes",
        json={
            "request_id": publish_request_id,
            "tenant_id": tenant,
            "article_no": article_no,
            "expected_revision": 2,
            "partner_id": "j1",
        },
    )
    assert r.status_code == 202, r.text
    if state != "queued":
        _set_outbox_state(c, tenant, publish_request_id, state)


def _set_outbox_state(
    c: TestClient, tenant: str, publish_request_id: str, state: str
) -> None:
    svc = c.app.state.publishing
    with svc.db.write_transaction() as tx:
        tx.conn.execute(
            "UPDATE outbox SET state=?, confirmed_at=? WHERE request_id=? AND tenant_id=?",
            (state, utcnow_iso(), publish_request_id, tenant),
        )


def _split(
    c: TestClient,
    shares: list[tuple[str, int]],
    *,
    tenant: str = "acme",
    request_id: str = "split-1",
    publish_request_id: str = "pub-1",
):
    return c.post(
        "/v1/remuneration/splits",
        json={
            "tenant_id": tenant,
            "request_id": request_id,
            "publish_request_id": publish_request_id,
            "shares": [
                {"author_no": author, "basis_points": bp} for author, bp in shares
            ],
        },
    )


def _remit(
    c: TestClient,
    amount: int,
    *,
    tenant: str = "acme",
    request_id: str = "remit-1",
    publish_request_id: str = "pub-1",
):
    return c.post(
        "/v1/remuneration/remittances",
        json={
            "tenant_id": tenant,
            "request_id": request_id,
            "publish_request_id": publish_request_id,
            "amount_cents": amount,
        },
    )


def _refund(
    c: TestClient,
    remittance_id: str,
    amount: int,
    *,
    tenant: str = "acme",
    request_id: str = "refund-1",
):
    return c.post(
        "/v1/remuneration/refunds",
        json={
            "tenant_id": tenant,
            "request_id": request_id,
            "remittance_id": remittance_id,
            "amount_cents": amount,
        },
    )


def _payout(
    c: TestClient,
    lines: list[tuple[str, int]],
    *,
    tenant: str = "acme",
    request_id: str = "payout-1",
):
    return c.post(
        "/v1/remuneration/payouts",
        json={
            "tenant_id": tenant,
            "request_id": request_id,
            "lines": [
                {"author_no": author, "amount_cents": amount}
                for author, amount in lines
            ],
        },
    )


def _bank(
    c: TestClient,
    payout_id: str,
    outcome: str,
    *,
    line_no: int | None = None,
    author_no: str | None = None,
    tenant: str = "acme",
    request_id: str = "bank-1",
):
    body = {
        "tenant_id": tenant,
        "request_id": request_id,
        "outcome": outcome,
    }
    if line_no is not None:
        body["line_no"] = line_no
    if author_no is not None:
        body["author_no"] = author_no
    return c.post(
        f"/v1/remuneration/payouts/{payout_id}/bank-results", json=body
    )


def _author(c: TestClient, author_no: str, tenant: str = "acme") -> dict:
    r = c.get(f"/v1/remuneration/authors/{author_no}", params={"tenant_id": tenant})
    assert r.status_code == 200, r.text
    return r.json()


# ---------------------------------------------------------------------------
# Split registration
# ---------------------------------------------------------------------------
def test_split_requires_confirmed_publish_and_valid_basis_points(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c, publish_request_id="pending", state="queued")
    r = _split(c, [("a1", 6000), ("a2", 4000)], publish_request_id="pending")
    assert r.status_code == 409
    assert r.json()["error"]["code"] == "publish_not_confirmed"

    _confirmed_publish(c, publish_request_id="pub-1", article_no="art-1b")
    for bad in [[("a1", 9999)], [("a1", 5001), ("a2", 5000)], [("a1", 0), ("a2", 10000)]]:
        r = _split(c, bad)
        assert r.status_code == 422, (bad, r.text)
    r = _split(c, [("a1", 5000), ("a1", 5000)])
    assert r.status_code == 409 and r.json()["error"]["code"] == "duplicate_author"

    good = _split(c, [("a2", 4000), ("a1", 6000)])
    assert good.status_code == 201
    assert [s["author_no"] for s in good.json()["shares"]] == ["a1", "a2"]
    # A second split for the same publish is refused, even with a new request id.
    again = _split(c, [("a1", 10000)], request_id="split-2")
    assert again.status_code == 409
    assert again.json()["error"]["code"] == "split_exists"


def test_split_validation_is_per_tenant(platform):
    c, _app, _root = platform
    _tenant(c, "acme")
    _tenant(c, "beta")
    _confirmed_publish(c, publish_request_id="pub-acme", article_no="art-acme")
    # beta cannot see acme's publish.
    r = _split(c, [("a1", 10000)], tenant="beta", publish_request_id="pub-acme")
    assert r.status_code == 404


# ---------------------------------------------------------------------------
# Remittance allocation
# ---------------------------------------------------------------------------
def test_remittance_allocation_rounds_down_then_by_fraction_then_author(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    # 3333/3333/3334 basis points over 100 cents: bases are 33/33/33 and the
    # single spare cent goes to the largest fractional part (c: 3400 vs 3300).
    assert _split(c, [("b", 3333), ("a", 3333), ("c", 3334)]).status_code == 201
    r = _remit(c, 100)
    assert r.status_code == 201, r.text
    credits = {entry["author_no"]: entry["amount_cents"] for entry in r.json()["credits"]}
    assert credits == {"a": 33, "b": 33, "c": 34}
    assert sum(credits.values()) == 100

    # 5000/3000/2000 over 7 cents: bases 3/2/1, one spare cent to fractions
    # 5000/1000/4000 -> the 5000 writer (z).
    _confirmed_publish(c, publish_request_id="pub-2", article_no="art-2")
    assert _split(
        c, [("z", 5000), ("y", 3000), ("x", 2000)],
        request_id="split-2", publish_request_id="pub-2",
    ).status_code == 201
    r = _remit(c, 7, request_id="remit-2", publish_request_id="pub-2")
    assert {e["author_no"]: e["amount_cents"] for e in r.json()["credits"]} == {
        "x": 1, "y": 2, "z": 4,
    }
    assert sum(e["amount_cents"] for e in r.json()["credits"]) == 7

    # Equal fractional parts: 2500 basis points each over 2 cents.  Every base
    # is 0 and every fraction 5000, so the two spare cents go to the two
    # lexicographically smallest author numbers.
    _confirmed_publish(c, publish_request_id="pub-3", article_no="art-3")
    assert _split(
        c, [("d", 2500), ("c", 2500), ("b", 2500), ("a", 2500)],
        request_id="split-3", publish_request_id="pub-3",
    ).status_code == 201
    r = _remit(c, 2, request_id="remit-3", publish_request_id="pub-3")
    assert {e["author_no"]: e["amount_cents"] for e in r.json()["credits"]} == {
        "a": 1, "b": 1, "c": 0, "d": 0,
    }


def test_multiple_remittances_for_one_publish_and_author_shared_across_articles(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c, publish_request_id="pub-1", article_no="art-1")
    _confirmed_publish(c, publish_request_id="pub-2", article_no="art-2")
    assert _split(c, [("a1", 7000), ("a2", 3000)]).status_code == 201
    assert _split(
        c, [("a1", 10000)], request_id="split-2", publish_request_id="pub-2"
    ).status_code == 201

    first = _remit(c, 1000, request_id="r1", publish_request_id="pub-1")
    second = _remit(c, 250, request_id="r2", publish_request_id="pub-1")
    third = _remit(c, 500, request_id="r3", publish_request_id="pub-2")
    assert first.status_code == second.status_code == third.status_code == 201

    split_view = c.get(
        "/v1/remuneration/splits",
        params={"tenant_id": "acme", "publish_request_id": "pub-1"},
    ).json()
    assert len(split_view["remittances"]) == 2
    assert split_view["total_received_cents"] == 1250

    a1 = _author(c, "a1")
    assert a1["net_earned_cents"] == 700 + 175 + 500
    assert _author(c, "a2")["net_earned_cents"] == 300 + 75


def test_remittance_requires_split_and_positive_integer_cents(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    r = _remit(c, 100)
    assert r.status_code == 409 and r.json()["error"]["code"] == "split_required"
    assert _split(c, [("a1", 10000)]).status_code == 201
    assert _remit(c, 0).status_code == 422
    assert _remit(c, -5).status_code == 422
    assert _remit(c, 1.5).status_code == 422
    assert _remit(c, "100").status_code == 422
    assert _remit(c, True).status_code == 422
    bad_share = c.post(
        "/v1/remuneration/splits",
        json={"tenant_id": "acme", "request_id": "s-bad", "publish_request_id": "pub-1",
              "shares": [{"author_no": "a1", "basis_points": 10000.0}]},
    )
    assert bad_share.status_code == 422


# ---------------------------------------------------------------------------
# Refunds
# ---------------------------------------------------------------------------
def test_partial_refund_uses_floor_and_platform_absorbs_the_difference(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a", 5000), ("b", 5000)]).status_code == 201
    remit = _remit(c, 101).json()
    # 101 cents split 50/50 -> floor 50 each, spare cent to "a".
    assert {e["author_no"]: e["amount_cents"] for e in remit["credits"]} == {
        "a": 51, "b": 50,
    }
    # Refund 1 cent: each writer's cumulative claw-back is
    # floor(credit * 1 / 101) = 0 for both; the platform absorbs the cent.
    r = _refund(c, remit["remittance_id"], 1, request_id="rf1")
    assert r.status_code == 201, r.text
    assert r.json()["author_reversed_now_cents"] == 0
    assert r.json()["platform_absorbed_cents"] == 1
    assert _author(c, "a")["net_earned_cents"] == 51

    # Refund another 50 cents (cumulative 51): floor(51*51/101)=25 and
    # floor(50*51/101)=25, so a reverses 25, b reverses 25.
    r = _refund(c, remit["remittance_id"], 50, request_id="rf2")
    assert r.status_code == 201
    by_author = {e["author_no"]: e for e in r.json()["author_reversals"]}
    assert by_author["a"]["reversed_now_cents"] == 25
    assert by_author["b"]["reversed_now_cents"] == 25
    assert _author(c, "a")["net_earned_cents"] == 26
    assert _author(c, "b")["net_earned_cents"] == 25

    # Final 50 cents empties the remittance and claws back every last cent.
    r = _refund(c, remit["remittance_id"], 50, request_id="rf3")
    assert r.status_code == 201
    assert r.json()["fully_refunded"] is True
    assert r.json()["cum_refunded_cents"] == 101
    assert _author(c, "a")["net_earned_cents"] == 0
    assert _author(c, "b")["net_earned_cents"] == 0

    view = c.get(f"/v1/remuneration/remittances/{remit['remittance_id']}",
                 params={"tenant_id": "acme"}).json()
    assert view["refunded_cents"] == 101 and view["refundable_cents"] == 0
    assert all(cr["net_cents"] == 0 for cr in view["credits"])
    assert [rf["amount_cents"] for rf in view["refunds"]] == [1, 50, 50]


def test_refund_cannot_exceed_amount_received(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a1", 10000)]).status_code == 201
    remit = _remit(c, 100).json()
    assert _refund(c, remit["remittance_id"], 60, request_id="rf1").status_code == 201
    too_much = _refund(c, remit["remittance_id"], 41, request_id="rf2")
    assert too_much.status_code == 409
    assert too_much.json()["error"]["code"] == "refund_exceeds_remittance"
    assert too_much.json()["error"]["refunded_cents"] == 60
    # The excess is not partially applied.
    assert _author(c, "a1")["net_earned_cents"] == 40
    # Unknown remittance / cross-tenant is a 404.
    assert _refund(c, "nope", 1, request_id="rf3").status_code == 404


# ---------------------------------------------------------------------------
# Payouts and bank results
# ---------------------------------------------------------------------------
def test_payout_reservation_all_or_nothing_and_bank_outcomes(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a1", 6000), ("a2", 4000)]).status_code == 201
    _remit(c, 1000)
    assert _author(c, "a1")["available_cents"] == 600
    assert _author(c, "a2")["available_cents"] == 400

    # One line exceeds its balance -> nothing is reserved anywhere.
    bad = _payout(c, [("a1", 100), ("a2", 401)])
    assert bad.status_code == 409
    assert bad.json()["error"]["code"] == "insufficient_available"
    assert _author(c, "a1")["reserved_cents"] == 0
    assert _author(c, "a2")["reserved_cents"] == 0

    payout = _payout(c, [("a1", 500), ("a2", 300)], request_id="pay-1")
    assert payout.status_code == 201, payout.text
    payout_id = payout.json()["payout_id"]
    a1 = _author(c, "a1")
    assert (a1["reserved_cents"], a1["paid_cents"], a1["available_cents"]) == (500, 0, 100)

    # A second payout beyond what remains is refused while the first is in flight.
    assert _payout(c, [("a1", 101)], request_id="pay-2").status_code == 409

    # Out-of-order: the second line settles first, then a contradictory report
    # on it is refused, while an exact repeat is a harmless duplicate.
    ok2 = _bank(c, payout_id, "succeeded", author_no="a2", request_id="b-2")
    assert ok2.status_code == 200 and ok2.json()["applied"] is True
    dup = _bank(c, payout_id, "succeeded", line_no=1, request_id="b-2-dup")
    assert dup.status_code == 200 and dup.json()["duplicate"] is True
    conflict = _bank(c, payout_id, "failed", line_no=1, request_id="b-2-bad")
    assert conflict.status_code == 409
    assert conflict.json()["error"]["code"] == "conflicting_bank_result"

    failed1 = _bank(c, payout_id, "failed", line_no=0, request_id="b-1")
    assert failed1.status_code == 200 and failed1.json()["applied"] is True

    a2 = _author(c, "a2")
    assert (a2["reserved_cents"], a2["paid_cents"], a2["available_cents"]) == (0, 300, 100)
    a1 = _author(c, "a1")
    assert (a1["reserved_cents"], a1["paid_cents"], a1["available_cents"]) == (0, 0, 600)

    view = c.get(f"/v1/remuneration/payouts/{payout_id}",
                 params={"tenant_id": "acme"}).json()
    assert view["outcomes"] == {"pending": 0, "succeeded": 1, "failed": 1}
    assert [line["outcome"] for line in view["lines"]] == ["failed", "succeeded"]


def test_partial_refund_with_unsettled_payout_keeps_original_line_amount(platform):
    """The required regression: a refund lands while a payout line is in flight.

    The accepted line must still settle for its original amount, and the
    resulting excess (paid > net earned) becomes debt that later income must
    fill before anything is payable again.
    """
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a1", 10000)]).status_code == 201
    remit = _remit(c, 500).json()

    payout = _payout(c, [("a1", 400)], request_id="pay-1")
    assert payout.status_code == 201
    payout_id = payout.json()["payout_id"]
    assert _author(c, "a1")["available_cents"] == 100

    # Finance books a 300-cent refund before the bank answers.
    refund = _refund(c, remit["remittance_id"], 300, request_id="rf-1")
    assert refund.status_code == 201
    a1 = _author(c, "a1")
    assert a1["net_earned_cents"] == 200
    # 400 is still held for the in-flight line; the balance floors at zero.
    assert (a1["reserved_cents"], a1["available_cents"], a1["debt_cents"]) == (400, 0, 0)
    # No new payout can be accepted on the back of the refund.
    assert _payout(c, [("a1", 1)], request_id="pay-2").status_code == 409

    # The bank now succeeds for the full original 400.
    bank = _bank(c, payout_id, "succeeded", line_no=0, request_id="b-1")
    assert bank.status_code == 200 and bank.json()["applied"] is True
    a1 = _author(c, "a1")
    assert (a1["paid_cents"], a1["net_earned_cents"]) == (400, 200)
    assert a1["debt_cents"] == 200
    assert a1["available_cents"] == 0

    # New income first fills the 200-cent debt; only the excess is payable.
    _remit(c, 300, request_id="r-2")
    a1 = _author(c, "a1")
    assert a1["net_earned_cents"] == 500
    assert a1["debt_cents"] == 0
    assert a1["available_cents"] == 100  # 500 - 400 paid


def test_debt_tracks_only_already_paid_excess_and_can_be_filled_then_paid(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a1", 10000)]).status_code == 201
    remit = _remit(c, 100).json()
    payout_id = _payout(c, [("a1", 100)], request_id="pay-1").json()["payout_id"]
    assert _bank(c, payout_id, "succeeded", line_no=0, request_id="b-1").status_code == 200
    # Pending payout rows are not debt: only settled excess counts.  Here the
    # whole 100 was refunded, so paid(100) - net(0) = 100 debt.
    assert _refund(c, remit["remittance_id"], 100, request_id="rf-1").status_code == 201
    a1 = _author(c, "a1")
    assert (a1["net_earned_cents"], a1["debt_cents"], a1["available_cents"]) == (0, 100, 0)
    assert _payout(c, [("a1", 1)], request_id="pay-2").status_code == 409
    _remit(c, 150, request_id="r-2")
    a1 = _author(c, "a1")
    assert (a1["net_earned_cents"], a1["debt_cents"], a1["available_cents"]) == (150, 0, 50)
    assert _payout(c, [("a1", 50)], request_id="pay-3").status_code == 201


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------
def test_request_ids_are_tenant_unique_and_kind_specific(platform):
    c, _app, _root = platform
    _tenant(c)
    _tenant(c, "beta")
    _confirmed_publish(c)
    _confirmed_publish(c, publish_request_id="pub-beta", article_no="art-beta", tenant="beta")

    first = _split(c, [("a1", 10000)], request_id="same-id")
    replay = _split(c, [("a1", 10000)], request_id="same-id")
    assert replay.status_code == 201
    assert replay.headers.get("Idempotent-Replayed") == "true"
    assert replay.json()["split_id"] == first.json()["split_id"]

    changed = _split(c, [("a2", 10000)], request_id="same-id", publish_request_id="pub-beta")
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "request_id_reuse"

    # Same id, same tenant, different operation.
    crossed = _remit(c, 10, request_id="same-id")
    assert crossed.status_code == 409
    assert crossed.json()["error"]["code"] == "request_id_reuse"

    # Request ids are per tenant, so beta may reuse "same-id" freely.
    beta = _split(c, [("b1", 10000)], tenant="beta", request_id="same-id",
                  publish_request_id="pub-beta")
    assert beta.status_code == 201

    # A failed request does not burn the id: after the split exists, resending
    # the remittance with the original id still succeeds exactly once.
    remit = _remit(c, 10, request_id="fresh")
    assert _remit(c, 10, request_id="fresh").headers.get("Idempotent-Replayed") == "true"
    assert _author(c, "a1")["net_earned_cents"] == 10
    assert remit.status_code == 201


def test_payout_and_bank_replays_are_stable(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a1", 10000)]).status_code == 201
    _remit(c, 100)
    p1 = _payout(c, [("a1", 40)], request_id="pay")
    p2 = _payout(c, [("a1", 40)], request_id="pay")
    assert p2.headers.get("Idempotent-Replayed") == "true"
    assert p2.json()["payout_id"] == p1.json()["payout_id"]
    assert _author(c, "a1")["reserved_cents"] == 40

    payout_id = p1.json()["payout_id"]
    assert _bank(c, payout_id, "succeeded", line_no=0, request_id="b").status_code == 200
    replay = _bank(c, payout_id, "succeeded", line_no=0, request_id="b")
    assert replay.headers.get("Idempotent-Replayed") == "true"
    assert replay.json()["applied"] is True  # the stored original result
    assert _author(c, "a1")["paid_cents"] == 40


# ---------------------------------------------------------------------------
# Historical confirmation survives source lifecycle changes
# ---------------------------------------------------------------------------
def test_confirmed_publish_still_settles_after_recycling_and_source_cleanup(platform):
    c, _app, root = platform
    _tenant(c)
    _confirmed_publish(c, publish_request_id="pub-old", article_no="art-old")
    # Simulate the workflow reclaiming frozen bytes after a newer confirmation;
    # metadata (and thus the historical confirmation) remains.
    _set_outbox_state(c, "acme", "pub-old", "recycled")
    # Source article and bytes can be gone entirely.
    c.delete("/v1/articles/art-old", params={"expected_revision": 2, "now": 50},
             headers={"X-Tenant-Id": "acme"})
    c.post("/v1/maintenance/cleanup", json={"now": 51})

    assert _split(c, [("a1", 10000)], publish_request_id="pub-old").status_code == 201
    remit = _remit(c, 80, publish_request_id="pub-old")
    assert remit.status_code == 201
    assert remit.json()["credits"][0]["amount_cents"] == 80
    assert _refund(c, remit.json()["remittance_id"], 30).status_code == 201
    assert _author(c, "a1")["net_earned_cents"] == 50


def test_withdrawals_and_unconfirmed_rows_cannot_register(platform):
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    if c.get("/v1/partners").json()["partners"] == []:
        c.post("/v1/partners/j1", json={"base_url": "http://127.0.0.1:9"})
    w = c.post("/v1/publishing/withdrawals", json={
        "request_id": "wd-1", "tenant_id": "acme", "article_no": "art-1",
        "partner_id": "j1",
    })
    assert w.status_code == 202
    _set_outbox_state(c, "acme", "wd-1", "confirmed")
    r = _split(c, [("a1", 10000)], request_id="s-wd", publish_request_id="wd-1")
    assert r.status_code == 409 and r.json()["error"]["code"] == "not_a_publish"


# ---------------------------------------------------------------------------
# Isolation and durability
# ---------------------------------------------------------------------------
def test_tenant_isolation_of_settlement_state(platform):
    c, _app, _root = platform
    _tenant(c)
    _tenant(c, "beta")
    _confirmed_publish(c)
    _confirmed_publish(c, publish_request_id="pub-beta", article_no="art-beta", tenant="beta")
    _split(c, [("shared", 10000)], request_id="s", publish_request_id="pub-1")
    _split(c, [("shared", 10000)], tenant="beta", request_id="s",
           publish_request_id="pub-beta")
    _remit(c, 100, request_id="r", publish_request_id="pub-1")
    _remit(c, 7, tenant="beta", request_id="r", publish_request_id="pub-beta")
    assert _author(c, "shared")["net_earned_cents"] == 100
    assert _author(c, "shared", tenant="beta")["net_earned_cents"] == 7
    # beta cannot read acme's remittance.
    remit_id = c.get(
        "/v1/remuneration/splits",
        params={"tenant_id": "acme", "publish_request_id": "pub-1"},
    ).json()["remittances"][0]["remittance_id"]
    assert c.get(
        f"/v1/remuneration/remittances/{remit_id}", params={"tenant_id": "beta"}
    ).status_code == 404
    # The header, when present, must agree with the body tenant.
    r = c.post("/v1/remuneration/remittances", headers={"X-Tenant-Id": "beta"},
               json={"tenant_id": "acme", "request_id": "x",
                     "publish_request_id": "pub-1", "amount_cents": 1})
    assert r.status_code == 409 and r.json()["error"]["code"] == "tenant_mismatch"


def test_settlement_state_survives_restart(tmp_path):
    root = tmp_path / "restart"
    svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    svc.initialize()
    app = create_app(svc)
    install_publishing(app, svc, enable_syncer=False)
    install_remuneration(app, svc)
    with TestClient(app) as c:
        _tenant(c)
        _confirmed_publish(c)
        assert _split(c, [("a1", 6000), ("a2", 4000)]).status_code == 201
        remit = _remit(c, 1000).json()
        payout = _payout(c, [("a1", 100)], request_id="pay-1").json()
        assert _bank(c, payout["payout_id"], "succeeded", line_no=0,
                     request_id="b-1").status_code == 200
        remittance_id = remit["remittance_id"]

    # A fresh process over the same data root sees the committed ledger.
    svc2 = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    svc2.initialize()
    app2 = create_app(svc2)
    install_publishing(app2, svc2, enable_syncer=False)
    install_remuneration(app2, svc2)
    with TestClient(app2) as c2:
        a1 = _author(c2, "a1")
        assert (a1["net_earned_cents"], a1["paid_cents"], a1["available_cents"]) == (600, 100, 500)
        assert _author(c2, "a2")["net_earned_cents"] == 400
        view = c2.get(f"/v1/remuneration/remittances/{remittance_id}",
                      params={"tenant_id": "acme"}).json()
        assert view["credits"][0]["author_no"] == "a1"
        # The id ledger survives too: resending a payout is still a replay.
        replay = _payout(c2, [("a1", 100)], request_id="pay-1")
        assert replay.headers.get("Idempotent-Replayed") == "true"
        assert replay.json()["payout_id"] == payout["payout_id"]


# ---------------------------------------------------------------------------
# Concurrency: acceptance must equal some serial order
# ---------------------------------------------------------------------------
def test_concurrent_payouts_never_over_reserve(platform):
    from concurrent.futures import ThreadPoolExecutor

    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a1", 10000)]).status_code == 201
    _remit(c, 1000)
    assert _author(c, "a1")["available_cents"] == 1000

    def attempt(n: int):
        return _payout(c, [("a1", 600)], request_id=f"pay-{n}").status_code

    with ThreadPoolExecutor(max_workers=8) as pool:
        results = list(pool.map(attempt, range(8)))
    # Serializable: exactly one 600-cent reservation fits in 1000 cents.
    assert results.count(201) == 1, results
    assert results.count(409) == 7, results
    a1 = _author(c, "a1")
    assert (a1["reserved_cents"], a1["available_cents"]) == (600, 400)


def test_concurrent_refunds_cannot_exceed_remittance(platform):
    from concurrent.futures import ThreadPoolExecutor

    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a1", 10000)]).status_code == 201
    remit = _remit(c, 100).json()

    def attempt(n: int):
        return _refund(c, remit["remittance_id"], 30, request_id=f"rf-{n}").status_code

    with ThreadPoolExecutor(max_workers=6) as pool:
        results = list(pool.map(attempt, range(6)))
    # At most three 30-cent refunds fit into 100 cents; the DB serializes them.
    assert results.count(201) == 3, results
    assert results.count(409) == 3, results
    view = c.get(
        f"/v1/remuneration/remittances/{remit['remittance_id']}",
        params={"tenant_id": "acme"},
    ).json()
    assert view["refunded_cents"] == 90
    assert view["refundable_cents"] == 10
    assert _author(c, "a1")["net_earned_cents"] == 10


def test_rejected_request_does_not_consume_its_request_id(platform):
    """A request refused by business rules leaves the id free for a retry."""
    c, _app, _root = platform
    _tenant(c)
    _confirmed_publish(c)
    assert _split(c, [("a1", 10000)]).status_code == 201
    _remit(c, 100)

    refused = _payout(c, [("a1", 500)], request_id="reuse-me")
    assert refused.status_code == 409
    assert _author(c, "a1")["reserved_cents"] == 0

    # More income arrives; the same request id is now acceptable and is the
    # first (non-replayed) acceptance.
    _remit(c, 500, request_id="remit-2")
    accepted = _payout(c, [("a1", 500)], request_id="reuse-me")
    assert accepted.status_code == 201
    assert accepted.headers.get("Idempotent-Replayed") is None
    assert _author(c, "a1")["reserved_cents"] == 500

    # And subsequent resends replay that acceptance.
    replay = _payout(c, [("a1", 500)], request_id="reuse-me")
    assert replay.headers.get("Idempotent-Replayed") == "true"
    assert replay.json()["payout_id"] == accepted.json()["payout_id"]
