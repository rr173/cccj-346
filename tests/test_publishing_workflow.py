"""In-process tests for the platform-side externalization state machine.

The background syncer is disabled (``ATTACHMENT_SYNC_ENABLED=0``) so these
tests deterministically cover acceptance, freezing, fencing and reclamation
without depending on a partner process.  HTTP delivery itself is covered by
the process-level e2e suite.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from attachment_service.api import create_app
from attachment_service.db import Database
from attachment_service.service import AttachmentService
from attachment_service.storage import Storage
from publishing.api import install_publishing


@pytest.fixture
def platform(tmp_path: Path):
    root = tmp_path / "platform"
    svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    svc.initialize()
    app = create_app(svc)
    install_publishing(app, svc, enable_syncer=False)
    with TestClient(app) as c:
        yield c, root


def _tenant(c: TestClient) -> None:
    r = c.post("/v1/tenants/acme", json={"capacity_bytes": 10_000_000, "now": 0})
    assert r.status_code in (200, 201)


def _file(c: TestClient, data: bytes, upload_id: str, now: int) -> str:
    headers = {"X-Tenant-Id": "acme"}
    c.post(
        "/v1/uploads",
        json={"total_bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(),
              "deadline": 1_000_000, "now": now, "upload_id": upload_id},
        headers=headers,
    )
    c.put(
        f"/v1/uploads/{upload_id}/segments",
        params={"start": 0, "end": len(data), "now": now + 1},
        content=data, headers=headers,
    )
    return c.post(
        f"/v1/uploads/{upload_id}/complete", json={"now": now + 2}, headers=headers
    ).json()["file_id"]


def _article(c: TestClient, file_ids: list[str], now: int = 10) -> None:
    headers = {"X-Tenant-Id": "acme"}
    c.post("/v1/articles/art-1", json={"title": "T", "now": now}, headers=headers)
    r = c.put(
        "/v1/articles/art-1/attachments",
        json={"expected_revision": 1, "file_ids": file_ids, "now": now + 1},
        headers=headers,
    )
    assert r.status_code == 200


def _partner(c: TestClient, partner_id: str = "j1") -> None:
    r = c.post(f"/v1/partners/{partner_id}", json={"base_url": "http://127.0.0.1:9"})
    assert r.status_code in (200, 201)


def _publish(c: TestClient, request_id: str, revision: int, partner_id: str = "j1"):
    return c.post("/v1/publishing/publishes", json={
        "request_id": request_id, "tenant_id": "acme", "article_no": "art-1",
        "expected_revision": revision, "partner_id": partner_id,
    })


def test_revision_must_match_at_acceptance(platform):
    c, root = platform
    _tenant(c)
    _partner(c)
    fid = _file(c, b"x" * 10, "u1", 1)
    _article(c, [fid])
    r = _publish(c, "bad-rev", revision=99)
    assert r.status_code == 409 and r.json()["error"]["code"] == "revision_conflict"
    # Nothing was frozen or queued.
    assert c.get("/v1/publishing/outbox", params={"tenant_id": "acme"}).json()["entries"] == []


def test_acceptance_freezes_real_bytes_independent_of_source_lifecycle(platform):
    c, root = platform
    _tenant(c)
    _partner(c)
    data = b"freeze-me" * 100
    fid = _file(c, data, "u1", 1)
    _article(c, [fid])
    r = _publish(c, "p1", revision=2)
    assert r.status_code == 202
    outbox_id = r.json()["delivery"]["outbox_id"]

    # The frozen deliverable exists with re-verified length/digest metadata.
    frozen = root / "outbox" / outbox_id[:2] / outbox_id
    blob = frozen / "0.bin"
    assert blob.exists() and blob.read_bytes() == data
    manifest = r.json()["frozen"]["attachments"]
    assert manifest[0]["sha256"] == hashlib.sha256(data).hexdigest()

    # Delete the source article and physically clean up its attachment.
    c.delete("/v1/articles/art-1", params={"expected_revision": 2, "now": 20},
             headers={"X-Tenant-Id": "acme"})
    c.post(f"/v1/files/{fid}/pending-cleanup", json={"now": 21},
           headers={"X-Tenant-Id": "acme"})
    c.post("/v1/maintenance/cleanup", json={"now": 22})
    # Frozen bytes are untouched by attachment cleanup.
    assert blob.read_bytes() == data


def test_seq_increases_and_newer_acceptance_supersedes_pending(platform):
    c, root = platform
    _tenant(c)
    _partner(c)
    fid1 = _file(c, b"a" * 20, "u1", 1)
    _article(c, [fid1])
    assert _publish(c, "p1", revision=2).status_code == 202

    fid2 = _file(c, b"b" * 20, "u2", 30)
    c.put(
        "/v1/articles/art-1/attachments",
        json={"expected_revision": 2, "file_ids": [fid2], "now": 33},
        headers={"X-Tenant-Id": "acme"},
    )
    assert _publish(c, "p2", revision=3).status_code == 202

    entries = c.get(
        "/v1/publishing/outbox", params={"tenant_id": "acme", "article_no": "art-1"}
    ).json()["entries"]
    by_id = {e["request_id"]: e for e in entries}
    assert by_id["p1"]["seq"] == 1 and by_id["p1"]["state"] == "stale"
    assert by_id["p2"]["seq"] == 2 and by_id["p2"]["state"] == "queued"
    # The superseded row's frozen directory was reclaimed.
    assert not (root / "outbox" / by_id["p1"]["outbox_id"][:2]
                / by_id["p1"]["outbox_id"]).exists()


def test_withdraw_after_source_deletion_still_enqueues(platform):
    c, root = platform
    _tenant(c)
    _partner(c)
    fid = _file(c, b"w" * 15, "u1", 1)
    _article(c, [fid])
    c.delete("/v1/articles/art-1", params={"expected_revision": 2, "now": 20},
             headers={"X-Tenant-Id": "acme"})
    r = c.post("/v1/publishing/withdrawals", json={
        "request_id": "w1", "tenant_id": "acme", "article_no": "art-1",
        "partner_id": "j1",
    })
    assert r.status_code == 202
    entry = c.get(
        "/v1/publishing/outbox", params={"tenant_id": "acme", "article_no": "art-1"}
    ).json()["entries"][0]
    assert entry["kind"] == "withdraw" and entry["seq"] == 1 and entry["state"] == "queued"


def test_request_id_replay_is_stable_and_param_change_rejected(platform):
    c, root = platform
    _tenant(c)
    _partner(c)
    fid = _file(c, b"q" * 12, "u1", 1)
    _article(c, [fid])
    body = {"request_id": "stable", "tenant_id": "acme", "article_no": "art-1",
            "expected_revision": 2, "partner_id": "j1"}
    first = c.post("/v1/publishing/publishes", json=body)
    assert first.status_code == 202
    # An exact resend returns the original acceptance.
    replay = c.post("/v1/publishing/publishes", json=body)
    assert replay.status_code == 202
    assert replay.headers.get("Idempotent-Replayed") == "true"
    assert replay.json()["frozen"]["generation_id"] == first.json()["frozen"]["generation_id"]
    # The same id carrying a different revision must be rejected outright.
    changed = c.post("/v1/publishing/publishes", json=dict(body, expected_revision=3))
    assert changed.status_code == 409
    assert changed.json()["error"]["code"] == "request_id_reuse"


def test_unknown_partner_is_rejected(platform):
    c, root = platform
    _tenant(c)
    fid = _file(c, b"z" * 5, "u1", 1)
    _article(c, [fid])
    r = _publish(c, "no-partner", revision=2, partner_id="ghost")
    assert r.status_code == 404 and r.json()["error"]["code"] == "partner_not_found"


def test_partners_are_independent_fences(platform):
    c, root = platform
    _tenant(c)
    _partner(c, "j1")
    _partner(c, "j2")
    fid = _file(c, b"m" * 9, "u1", 1)
    _article(c, [fid])
    _publish(c, "a1", revision=2, partner_id="j1")
    _publish(c, "b1", revision=2, partner_id="j2")
    entries = c.get("/v1/publishing/outbox", params={"tenant_id": "acme"}).json()["entries"]
    seqs = {(e["partner_id"], e["seq"]) for e in entries}
    # Each partner maintains its own fence starting at seq 1.
    assert seqs == {("j1", 1), ("j2", 1)}


def test_late_acknowledgement_of_old_row_cannot_confirm_newer_operation(platform):
    """A receipt arriving for a superseded in-flight row must not confirm the new one.

    White-box guard: once a newer operation supersedes a row, the row leaves
    the ``in_flight`` state, so the syncer's conditional confirmation update
    (``... WHERE state='in_flight'``) matches nothing even if a delayed HTTP
    response for the old attempt arrives afterwards.
    """
    from publishing.syncer import OutboxSyncer

    c, root = platform
    _tenant(c)
    _partner(c)
    fid1 = _file(c, b"old" * 10, "u1", 1)
    _article(c, [fid1])
    _publish(c, "old-op", revision=2)

    svc = c.app.state.publishing
    syncer = OutboxSyncer(svc.db, svc.storage)

    # Pretend the syncer claimed the first row and is mid-delivery.
    with svc.db.write_transaction() as tx:
        tx.conn.execute(
            "UPDATE outbox SET state='in_flight', attempts=1 WHERE request_id='old-op'"
        )
    with svc.db.read_connection() as conn:
        old_row = dict(
            conn.execute("SELECT * FROM outbox WHERE request_id='old-op'").fetchone()
        )

    # A newer operation is accepted and supersedes the in-flight one.
    fid2 = _file(c, b"new" * 10, "u2", 30)
    c.put(
        "/v1/articles/art-1/attachments",
        json={"expected_revision": 2, "file_ids": [fid2], "now": 33},
        headers={"X-Tenant-Id": "acme"},
    )
    _publish(c, "new-op", revision=3)

    entries = c.get(
        "/v1/publishing/outbox", params={"tenant_id": "acme", "article_no": "art-1"}
    ).json()["entries"]
    by_id = {e["request_id"]: e for e in entries}
    assert by_id["old-op"]["state"] == "stale"
    assert by_id["new-op"]["state"] == "queued"

    # The old attempt's (late) acknowledgement now lands. It must change nothing.
    syncer._mark_confirmed(old_row)
    entries = c.get(
        "/v1/publishing/outbox", params={"tenant_id": "acme", "article_no": "art-1"}
    ).json()["entries"]
    by_id = {e["request_id"]: e for e in entries}
    assert by_id["old-op"]["state"] == "stale"
    assert by_id["new-op"]["state"] == "queued"
    assert c.get("/v1/publishing/requests/new-op").json()["delivery"]["state"] == "waiting_sync"
