"""End-to-end regressions with two real server processes.

Covers: happy path and reader bytes, offline acceptance, lost receipts,
restarts, stale/late requests, reclamation after confirmation, and failure
isolation between partners.  Run with::

    PYTHONPATH=./.pylibs:. python3 -m pytest tests/test_publishing_e2e.py -q
"""

from __future__ import annotations

import hashlib
import time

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
    platform_client = httpx.Client(base_url=platform.base_url, timeout=30)
    partner_client = httpx.Client(base_url=partner.base_url, timeout=30)
    # Preconfigure the partner address on the platform.
    r = platform_client.post(
        "/v1/partners/journal-a", json={"base_url": partner.base_url}
    )
    assert r.status_code in (200, 201), r.text
    try:
        yield platform, partner, platform_client, partner_client
    finally:
        platform_client.close()
        partner_client.close()
        platform.stop()
        partner.stop()


def _partner_article(partner_client: httpx.Client, tenant="acme", article="art-1"):
    return partner_client.get(f"/v1/tenants/{tenant}/articles/{article}")


def _request_state(platform_client: httpx.Client, request_id: str) -> str:
    response = platform_client.get(f"/v1/publishing/requests/{request_id}")
    assert response.status_code == 200, f"{request_id}: {response.status_code} {response.text}"
    return response.json()["delivery"]["state"]


def test_happy_path_freezes_revision_and_reader_gets_real_bytes(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    data = b"final-version-1" * 50
    file_id = upload_file(pc, data, upload_id="u1", now=1)
    create_article_with_attachments(pc, [file_id], title="Title v1", now=10)

    r = pc.post(
        "/v1/publishing/publishes",
        json={
            "request_id": "pub-1",
            "tenant_id": "acme",
            "article_no": "art-1",
            "expected_revision": 2,
            "partner_id": "journal-a",
        },
    )
    assert r.status_code == 202, r.text
    assert r.json()["delivery"]["state"] == "waiting_sync"
    poll_until(lambda: _request_state(pc, "pub-1") == "confirmed")

    art = _partner_article(rc).json()
    assert art["state"] == "published"
    assert art["seq"] == 1 and art["title"] == "Title v1"
    download = rc.get(art["attachments"][0]["download_url"])
    assert download.status_code == 200
    assert download.content == data
    assert download.headers["X-Content-SHA256"] == hashlib.sha256(data).hexdigest()


def test_article_without_attachments_publishes_and_is_readable(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    headers = {"X-Tenant-Id": "acme"}
    r = pc.post("/v1/articles/art-empty", json={"title": "Text only", "now": 1}, headers=headers)
    assert r.status_code in (200, 201)
    r = pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "empty-pub", "tenant_id": "acme", "article_no": "art-empty",
              "expected_revision": 1, "partner_id": "journal-a"},
    )
    assert r.status_code == 202
    poll_until(lambda: _request_state(pc, "empty-pub") == "confirmed")
    art = rc.get("/v1/tenants/acme/articles/art-empty").json()
    assert art["state"] == "published"
    assert art["title"] == "Text only" and art["attachments"] == []


def test_source_edits_and_deletion_do_not_affect_accepted_externalization(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    v1 = b"v1-bytes" * 100
    fid1 = upload_file(pc, v1, upload_id="u-v1", now=1)
    create_article_with_attachments(pc, [fid1], title="V1", now=10)
    pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "freeze-1", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 2, "partner_id": "journal-a"},
    )
    poll_until(lambda: _request_state(pc, "freeze-1") == "confirmed")

    # Edit the source: replace attachments and title.
    v2 = b"v2-bytes-completely-different" * 40
    fid2 = upload_file(pc, v2, upload_id="u-v2", now=30)
    r = pc.put(
        "/v1/articles/art-1/attachments",
        json={"expected_revision": 2, "file_ids": [fid2], "now": 33},
        headers={"X-Tenant-Id": "acme"},
    )
    assert r.status_code == 200
    assert int(r.json()["revision"]) == 3
    # Then delete the source article entirely and clean up its old attachment.
    r = pc.delete(
        "/v1/articles/art-1",
        params={"expected_revision": 3, "now": 34},
        headers={"X-Tenant-Id": "acme"},
    )
    assert r.status_code == 200
    pc.post(f"/v1/files/{fid1}/pending-cleanup", json={"now": 35},
            headers={"X-Tenant-Id": "acme"})
    cleanup = pc.post("/v1/maintenance/cleanup", json={"now": 36}).json()
    assert cleanup["deleted_files"] >= 1

    # The partner still serves the frozen v1 bytes and title.
    art = _partner_article(rc).json()
    assert art["title"] == "V1"
    got = rc.get(art["attachments"][0]["download_url"]).content
    assert got == v1

    # Withdrawal still works after the source is gone.
    r = pc.post(
        "/v1/publishing/withdrawals",
        json={"request_id": "wd-1", "tenant_id": "acme", "article_no": "art-1",
              "partner_id": "journal-a"},
    )
    assert r.status_code == 202
    poll_until(lambda: _request_state(pc, "wd-1") == "confirmed")
    art = _partner_article(rc).json()
    assert art["state"] == "withdrawn" and art["attachments"] == []


def test_request_id_is_idempotent_and_param_change_is_rejected(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    data = b"idem" * 10
    fid = upload_file(pc, data, upload_id="u-idem", now=1)
    create_article_with_attachments(pc, [fid], now=10)
    body = {"request_id": "same-id", "tenant_id": "acme", "article_no": "art-1",
            "expected_revision": 2, "partner_id": "journal-a"}
    first = pc.post("/v1/publishing/publishes", json=body)
    assert first.status_code == 202
    second = pc.post("/v1/publishing/publishes", json=body)
    assert second.status_code == 202
    assert second.headers.get("Idempotent-Replayed") == "true"
    assert second.json()["frozen"]["generation_id"] == first.json()["frozen"]["generation_id"]

    changed = dict(body, expected_revision=99)
    r = pc.post("/v1/publishing/publishes", json=changed)
    assert r.status_code == 409 and r.json()["error"]["code"] == "request_id_reuse"


def test_accepts_while_partner_offline_and_syncs_after_recovery(services, tmp_path):
    platform, partner, pc, rc = services
    make_tenant(pc)
    data = b"offline-accept" * 30
    fid = upload_file(pc, data, upload_id="u-off", now=1)
    create_article_with_attachments(pc, [fid], now=10)

    partner.stop()
    r = pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "off-1", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 2, "partner_id": "journal-a"},
    )
    assert r.status_code == 202
    assert r.json()["delivery"]["state"] == "waiting_sync"
    # Editor API stays responsive while the syncer retries a dead partner.
    assert pc.get("/healthz").status_code == 200
    assert pc.get("/v1/tenants/acme").status_code == 200
    # Give the syncer at least one failed attempt with a recorded error.
    time.sleep(1.0)
    entry = pc.get("/v1/publishing/outbox", params={"tenant_id": "acme"}).json()["entries"][0]
    assert entry["attempts"] >= 1 and entry["last_error"]

    partner.start()
    poll_until(lambda: _request_state(pc, "off-1") == "confirmed")
    art = _partner_article(rc).json()
    assert art["state"] == "published"
    assert rc.get(art["attachments"][0]["download_url"]).content == data


def test_lost_receipt_is_retried_and_returns_original_acceptance(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    data = b"lost-receipt" * 20
    fid = upload_file(pc, data, upload_id="u-lost", now=1)
    create_article_with_attachments(pc, [fid], now=10)

    # Every ingress call loses its HTTP response *after* the durable commit.
    platform.stop()
    platform._env["PUBLISHING_FAULT_HEADER"] = "drop-response"
    platform.start()

    r = pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "lost-1", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 2, "partner_id": "journal-a"},
    )
    assert r.status_code == 202
    # Retries hit the partner's idempotency ledger; it eventually confirms and
    # the visible publication exists exactly once.
    poll_until(lambda: _request_state(pc, "lost-1") == "confirmed", timeout=40)
    art = _partner_article(rc).json()
    assert art["seq"] == 1
    assert rc.get(art["attachments"][0]["download_url"]).content == data
    # Only one ledger entry for the publication request, replayed on retry.
    assert rc.get("/v1/stats").json()["requests"] >= 1
    listed = rc.get("/v1/tenants/acme/articles").json()["articles"]
    assert len(listed) == 1


def test_partner_restart_sweeps_partial_upload_and_retries_succeed(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    data = b"partner-restart" * 40
    fid = upload_file(pc, data, upload_id="u-pr", now=1)
    create_article_with_attachments(pc, [fid], now=10)

    # Stop the partner, accept offline, and plant a fake partial upload in its
    # temp directory, as if a blob transfer had been interrupted by a crash.
    partner.stop()
    r = pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "pr-1", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 2, "partner_id": "journal-a"},
    )
    assert r.status_code == 202
    tmp_dir = partner.root / "tmp"
    tmp_dir.mkdir(parents=True, exist_ok=True)
    (tmp_dir / "abandoned.part").write_bytes(b"partial")

    partner.start()  # recover() must sweep the .part file on startup
    assert not (tmp_dir / "abandoned.part").exists()
    poll_until(lambda: _request_state(pc, "pr-1") == "confirmed", timeout=40)
    art = _partner_article(rc).json()
    assert art["state"] == "published"
    assert rc.get(art["attachments"][0]["download_url"]).content == data


def test_platform_restart_resumes_pending_and_survives_lost_responses(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    data = b"restart-me" * 25
    fid = upload_file(pc, data, upload_id="u-r", now=1)
    create_article_with_attachments(pc, [fid], now=10)

    # Partner commits but never answers; platform is then hard-restarted.
    platform.stop()
    platform._env["PUBLISHING_FAULT_HEADER"] = "drop-response"
    platform.start()
    pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "r-1", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 2, "partner_id": "journal-a"},
    )
    time.sleep(1.5)  # let a failed (response-lost) delivery land
    platform.restart()  # SIGTERM + fresh process on the same data root

    poll_until(lambda: _request_state(pc, "r-1") == "confirmed", timeout=40)
    art = _partner_article(rc).json()
    assert rc.get(art["attachments"][0]["download_url"]).content == data


def test_late_old_publish_cannot_overwrite_newer_or_revive_withdrawn(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    d1 = b"first-revision" * 20
    d2 = b"second-revision-xx" * 20
    fid1 = upload_file(pc, d1, upload_id="u-a", now=1)
    create_article_with_attachments(pc, [fid1], title="T1", now=10)
    pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "p1", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 2, "partner_id": "journal-a"},
    )
    poll_until(lambda: _request_state(pc, "p1") == "confirmed")

    fid2 = upload_file(pc, d2, upload_id="u-b", now=30)
    pc.put(
        "/v1/articles/art-1/attachments",
        json={"expected_revision": 2, "file_ids": [fid2], "now": 33},
        headers={"X-Tenant-Id": "acme"},
    )
    pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "p2", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 3, "partner_id": "journal-a"},
    )
    poll_until(lambda: _request_state(pc, "p2") == "confirmed")
    first = rc.get("/v1/tenants/acme/articles/art-1").json()
    assert first["seq"] == 2
    old_url = first["attachments"][0]["download_url"]
    assert rc.get(old_url).content == d2

    # Withdraw (seq 3 on the partner).
    pc.post(
        "/v1/publishing/withdrawals",
        json={"request_id": "w1", "tenant_id": "acme", "article_no": "art-1",
              "partner_id": "journal-a"},
    )
    poll_until(lambda: _request_state(pc, "w1") == "confirmed")
    assert _partner_article(rc).json()["state"] == "withdrawn"
    # Old generation's download link no longer opens new downloads.
    stale = rc.get(old_url)
    assert stale.status_code == 410

    # A late, replayed publish carrying the older seq is refused.
    manifest = [
        {
            "position": 0,
            "blob_key": "late-blob",
            "filename": "late.bin",
            "content_type": "application/octet-stream",
            "size_bytes": len(d1),
            "sha256": hashlib.sha256(d1).hexdigest(),
        }
    ]
    late = rc.post(
        "/v1/ingress/publications",
        json={"request_id": "late-req", "tenant_id": "acme", "article_no": "art-1",
              "seq": 2, "title": "T2", "generation_id": "g-late", "manifest": manifest},
    )
    assert late.status_code == 409 and late.json()["error"]["code"] == "stale_seq"
    assert _partner_article(rc).json()["state"] == "withdrawn"


def test_confirmed_superseded_deliverables_are_reclaimed(services):
    platform, partner, pc, rc = services
    make_tenant(pc)
    d1 = b"recycle-one" * 15
    d2 = b"recycle-two" * 15
    fid1 = upload_file(pc, d1, upload_id="u-gc1", now=1)
    create_article_with_attachments(pc, [fid1], now=10)
    pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "gc-p1", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 2, "partner_id": "journal-a"},
    )
    poll_until(lambda: _request_state(pc, "gc-p1") == "confirmed")

    fid2 = upload_file(pc, d2, upload_id="u-gc2", now=30)
    pc.put(
        "/v1/articles/art-1/attachments",
        json={"expected_revision": 2, "file_ids": [fid2], "now": 33},
        headers={"X-Tenant-Id": "acme"},
    )
    pc.post(
        "/v1/publishing/publishes",
        json={"request_id": "gc-p2", "tenant_id": "acme", "article_no": "art-1",
              "expected_revision": 3, "partner_id": "journal-a"},
    )
    poll_until(lambda: _request_state(pc, "gc-p2") == "confirmed")

    # Reclamation may already have run automatically when gc-p2 confirmed;
    # calling the endpoint again must be idempotent and report no error.
    report = pc.post("/v1/publishing/gc").json()
    assert report["recycled_rows"] >= 0
    entries = pc.get(
        "/v1/publishing/outbox", params={"tenant_id": "acme", "article_no": "art-1"}
    ).json()["entries"]
    old = next(e for e in entries if e["request_id"] == "gc-p1")
    assert old["state"] == "recycled"
    # Its frozen directory is gone while metadata remains.
    outbox_root = platform.root / "outbox"
    remaining = {p.name for p in outbox_root.glob("*/*") if p.is_dir()}
    assert old["outbox_id"] not in remaining
    # The newest confirmed publish keeps its bytes for any retry.
    newest = next(e for e in entries if e["request_id"] == "gc-p2")
    assert newest["state"] == "confirmed"
    assert newest["outbox_id"] in remaining

    # A late reply against the recycled row is handled, not crashed on.
    late = rc.post(
        "/v1/ingress/withdrawals",
        json={"request_id": "gc-late", "tenant_id": "acme", "article_no": "art-1", "seq": 1},
    )
    assert late.status_code == 409 and late.json()["error"]["code"] == "stale_seq"


def test_unreachable_partner_does_not_block_other_partners(services, tmp_path):
    platform, partner_a, pc, rc_a = services
    # Second partner process on a separate data root.
    from e2e_support import ServerHandle, free_port

    partner_b_root = tmp_path / "partner-b-data"
    partner_b_root.mkdir(parents=True, exist_ok=True)
    partner_b = ServerHandle(
        "partner_service",
        partner_b_root,
        free_port(),
        env={"PARTNER_ROOT": str(partner_b_root)},
    ).start()
    rc_b = httpx.Client(base_url=partner_b.base_url, timeout=30)
    # A third, permanently offline partner address (nothing listens there).
    dead_port = free_port()
    pc.post("/v1/partners/journal-dead", json={"base_url": f"http://127.0.0.1:{dead_port}"})
    pc.post("/v1/partners/journal-b", json={"base_url": partner_b.base_url})

    make_tenant(pc)
    data = b"fan-out" * 33
    fid = upload_file(pc, data, upload_id="u-fan", now=1)
    create_article_with_attachments(pc, [fid], now=10)
    for partner_id, request_id in [
        ("journal-dead", "fan-dead"),
        ("journal-a", "fan-a"),
        ("journal-b", "fan-b"),
    ]:
        r = pc.post(
            "/v1/publishing/publishes",
            json={"request_id": request_id, "tenant_id": "acme", "article_no": "art-1",
                  "expected_revision": 2, "partner_id": partner_id},
        )
        assert r.status_code == 202

    poll_until(lambda: _request_state(pc, "fan-a") == "confirmed")
    poll_until(lambda: _request_state(pc, "fan-b") == "confirmed")
    # The dead one is still waiting with retries, but it did not block the rest.
    assert _request_state(pc, "fan-dead") == "waiting_sync"
    for client in (rc_a, rc_b):
        art = client.get("/v1/tenants/acme/articles/art-1").json()
        assert art["state"] == "published"
        assert client.get(art["attachments"][0]["download_url"]).content == data

    rc_b.close()
    partner_b.stop()
