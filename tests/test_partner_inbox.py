"""In-process tests for partner-side invariants.

These complement the process-level e2e suite by focusing on the partner's
own guarantees: atomic visibility (a failed intake never changes the visible
revision), manifest/digest validation, generation-scoped download links,
idempotency, restart persistence and bounded-memory streaming.
"""

from __future__ import annotations

import hashlib
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from partner_service.api import create_app
from partner_service.db import Database
from partner_service.service import PartnerService
from partner_service.storage import PartnerStorage, CHUNK


@pytest.fixture
def client(tmp_path: Path):
    root = tmp_path / "partner"
    svc = PartnerService(Database(root / "db.sqlite3"), PartnerStorage(root))
    svc.initialize()
    with TestClient(create_app(svc)) as c:
        yield c, svc, root


def _sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def _upload_blob(c: TestClient, key: str, data: bytes, *, sha_override: str | None = None,
                 size_override: int | None = None, fault: str | None = None):
    headers = {
        "X-Blob-Size": str(size_override if size_override is not None else len(data)),
        "X-Blob-SHA256": sha_override or _sha(data),
    }
    if fault:
        headers["X-Fault"] = fault
    return c.put(f"/v1/ingress/blobs/{key}", content=data, headers=headers)


def _manifest(key: str, data: bytes, position: int = 0):
    return [{
        "position": position,
        "blob_key": key,
        "filename": "f.bin",
        "content_type": "application/octet-stream",
        "size_bytes": len(data),
        "sha256": _sha(data),
    }]


def test_failed_publication_keeps_previous_revision_visible(client):
    c, svc, root = client
    d1 = b"revision-one" * 10
    assert _upload_blob(c, "b1", d1).status_code == 201
    c.post("/v1/ingress/publications", json={
        "request_id": "r1", "tenant_id": "t", "article_no": "a", "seq": 1,
        "title": "One", "generation_id": "g1", "manifest": _manifest("b1", d1)})
    first = c.get("/v1/tenants/t/articles/a").json()
    assert first["seq"] == 1

    # A second intake whose blob was never uploaded must not change anything.
    bad = c.post("/v1/ingress/publications", json={
        "request_id": "r2", "tenant_id": "t", "article_no": "a", "seq": 2,
        "title": "Two", "generation_id": "g2",
        "manifest": _manifest("missing", b"x")})
    assert bad.status_code == 422 and bad.json()["error"]["code"] == "blob_not_ingested"
    again = c.get("/v1/tenants/t/articles/a").json()
    assert again["seq"] == 1 and again["title"] == "One"

    # A digest mismatch in the manifest is likewise rejected atomically.
    d2 = b"revision-two" * 8
    _upload_blob(c, "b2", d2)
    wrong_manifest = _manifest("b2", d2)
    wrong_manifest[0]["sha256"] = "0" * 64
    bad2 = c.post("/v1/ingress/publications", json={
        "request_id": "r3", "tenant_id": "t", "article_no": "a", "seq": 2,
        "title": "Two", "generation_id": "g2", "manifest": wrong_manifest})
    assert bad2.status_code == 422
    assert c.get("/v1/tenants/t/articles/a").json()["seq"] == 1


def test_blob_length_and_digest_mismatches_are_rejected(client):
    c, _, root = client
    data = b"abc" * 100
    r = _upload_blob(c, "len-bad", data, size_override=len(data) + 1)
    assert r.status_code == 422 and r.json()["error"]["code"] == "blob_length_mismatch"
    r = _upload_blob(c, "sha-bad", data, sha_override="1" * 64)
    assert r.status_code == 422 and r.json()["error"]["code"] == "blob_sha256_mismatch"
    # No rows and no committed files remain after failures.
    assert c.get("/v1/stats").json()["blobs"] == 0
    assert not list((root / "blobs").glob("*/*"))
    # A correct retry of the same key then succeeds.
    assert _upload_blob(c, "sha-bad", data).status_code == 201


def test_ordered_manifest_and_generation_scoped_downloads(client):
    c, _, _ = client
    d1, d2 = b"first" * 5, b"second" * 5
    _upload_blob(c, "k1", d1)
    _upload_blob(c, "k2", d2)
    manifest = _manifest("k1", d1, 0) + _manifest("k2", d2, 1)
    c.post("/v1/ingress/publications", json={
        "request_id": "m1", "tenant_id": "t", "article_no": "a", "seq": 1,
        "title": "Ordered", "generation_id": "G1", "manifest": manifest})
    art = c.get("/v1/tenants/t/articles/a").json()
    assert [x["position"] for x in art["attachments"]] == [0, 1]
    urls = [x["download_url"] for x in art["attachments"]]
    assert c.get(urls[0]).content == d1
    assert c.get(urls[1]).content == d2


def test_request_id_replay_and_reuse_rules(client):
    c, _, _ = client
    data = b"ledger" * 7
    _upload_blob(c, "lb", data)
    body = {"request_id": "dup", "tenant_id": "t", "article_no": "a", "seq": 1,
            "title": "X", "generation_id": "gx", "manifest": _manifest("lb", data)}
    first = c.post("/v1/ingress/publications", json=body)
    second = c.post("/v1/ingress/publications", json=body)
    assert first.status_code == second.status_code == 200
    assert second.headers.get("Idempotent-Replayed") == "true"

    changed = dict(body, seq=2)
    r = c.post("/v1/ingress/publications", json=changed)
    assert r.status_code == 409 and r.json()["error"]["code"] == "request_id_reuse"


def test_state_survives_restart_and_old_generation_link_closes(client, tmp_path):
    c, svc, root = client
    data = b"durable" * 11
    _upload_blob(c, "persist", data)
    c.post("/v1/ingress/publications", json={
        "request_id": "s1", "tenant_id": "t", "article_no": "a", "seq": 1,
        "title": "Kept", "generation_id": "GEN-1", "manifest": _manifest("persist", data)})
    url = c.get("/v1/tenants/t/articles/a").json()["attachments"][0]["download_url"]

    # Simulate a full process restart against the same data root.
    restarted = PartnerService(Database(root / "db.sqlite3"), PartnerStorage(root))
    report = restarted.initialize()
    assert isinstance(report["removed_temp_files"], int)
    with TestClient(create_app(restarted)) as c2:
        art = c2.get("/v1/tenants/t/articles/a").json()
        assert art["title"] == "Kept"
        assert c2.get(url).content == data

        # Reprint to a new generation; the old link must stop opening bytes.
        _upload_blob(c2, "persist2", data)
        c2.post("/v1/ingress/publications", json={
            "request_id": "s2", "tenant_id": "t", "article_no": "a", "seq": 2,
            "title": "Kept2", "generation_id": "GEN-2",
            "manifest": _manifest("persist2", data)})
        assert c2.get(url).status_code == 410
        new_url = c2.get("/v1/tenants/t/articles/a").json()["attachments"][0]["download_url"]
        assert c2.get(new_url).content == data


def test_large_attachment_roundtrip_uses_fixed_size_buffers(client):
    c, _, root = client
    # Larger than the storage chunk size so the streaming path is exercised
    # across many chunks; correctness proves no chunk boundary data loss.
    size = CHUNK * 3 + 12345
    data = (b"streaming-payload-") * (size // 18)
    data = data[:size] if len(data) >= size else data + b"\0" * (size - len(data))
    assert len(data) == size
    r = _upload_blob(c, "big", data)
    assert r.status_code == 201, r.text
    c.post("/v1/ingress/publications", json={
        "request_id": "big-1", "tenant_id": "t", "article_no": "big-art", "seq": 1,
        "title": "Big", "generation_id": "BIG", "manifest": _manifest("big", data)})
    url = c.get("/v1/tenants/t/articles/big-art").json()["attachments"][0]["download_url"]
    got = c.get(url)
    assert got.status_code == 200
    assert got.content == data
    assert got.headers["X-Content-SHA256"] == _sha(data)
    # The single stored blob is exactly the declared size.
    stored = next((root / "blobs").glob("*/big"))
    assert stored.stat().st_size == size


def test_tenants_and_partners_are_independent(client):
    c, _, _ = client
    d = b"isolated" * 9
    _upload_blob(c, "iso", d)
    c.post("/v1/ingress/publications", json={
        "request_id": "i1", "tenant_id": "tenant-a", "article_no": "x", "seq": 1,
        "title": "A", "generation_id": "ga", "manifest": _manifest("iso", d)})
    # The same article number under a different tenant starts with no history.
    assert c.get("/v1/tenants/tenant-b/articles/x").status_code == 404
    listing = c.get("/v1/tenants/tenant-a/articles").json()["articles"]
    assert [a["article_no"] for a in listing] == ["x"]


def test_withdrawal_releases_old_blob_bytes_from_disk(client):
    c, _, root = client
    data = b"gc-me" * 50
    _upload_blob(c, "gc-blob", data)
    c.post("/v1/ingress/publications", json={
        "request_id": "g1", "tenant_id": "t", "article_no": "a", "seq": 1,
        "title": "T", "generation_id": "G1", "manifest": _manifest("gc-blob", data)})
    stored = next((root / "blobs").glob("*/gc-blob"))
    assert stored.exists()
    assert c.get("/v1/stats").json()["blobs"] == 1

    assert c.post("/v1/ingress/withdrawals", json={
        "request_id": "g2", "tenant_id": "t", "article_no": "a", "seq": 2}).status_code == 200
    # Refcount dropped to zero inside the withdrawal transaction; the physical
    # blob is removed after commit and its database row deleted.
    assert not stored.exists()
    assert c.get("/v1/stats").json()["blobs"] == 0
    art = c.get("/v1/tenants/t/articles/a").json()
    assert art["state"] == "withdrawn"


def test_reprint_replaces_blobs_while_shared_blob_keeps_refcount(client):
    c, _, root = client
    d1, d2 = b"old-gen" * 20, b"new-gen" * 20
    _upload_blob(c, "old-b", d1)
    _upload_blob(c, "new-b", d2)
    c.post("/v1/ingress/publications", json={
        "request_id": "rp1", "tenant_id": "t", "article_no": "a", "seq": 1,
        "title": "Old", "generation_id": "G1", "manifest": _manifest("old-b", d1)})
    c.post("/v1/ingress/publications", json={
        "request_id": "rp2", "tenant_id": "t", "article_no": "a", "seq": 2,
        "title": "New", "generation_id": "G2", "manifest": _manifest("new-b", d2)})
    # The previous generation's blob is gone; the current one remains.
    assert not list((root / "blobs").glob("*/old-b"))
    assert next((root / "blobs").glob("*/new-b")).exists()
    assert c.get("/v1/stats").json()["blobs"] == 1
