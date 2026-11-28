"""Article references, revisions, cleanup safety and races."""

from __future__ import annotations

import hashlib
import threading

from conftest import make_tenant, tenant_headers


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def upload_file(client, name: str, data: bytes, *, tenant="acme", now=0) -> str:
    r = client.post(
        "/v1/uploads",
        json={"total_bytes": len(data), "sha256": sha(data), "deadline": 100_000,
              "now": now, "upload_id": f"up-{name}", "filename": name},
        headers=tenant_headers(tenant),
    )
    assert r.status_code == 201, r.text
    r = client.put(
        f"/v1/uploads/up-{name}/segments",
        params={"start": 0, "end": len(data), "now": now},
        content=data,
        headers=tenant_headers(tenant),
    )
    assert r.status_code == 200, r.text
    r = client.post(
        f"/v1/uploads/up-{name}/complete",
        json={"now": now},
        headers=tenant_headers(tenant),
    )
    assert r.status_code == 200, r.text
    return r.json()["file_id"]


def create_article(client, article_id="art-1", *, tenant="acme", now=0):
    r = client.post(
        f"/v1/articles/{article_id}",
        json={"title": "Draft", "now": now},
        headers=tenant_headers(tenant),
    )
    assert r.status_code == 201, r.text
    return r.json()


def replace(client, article_id, revision, file_ids, *, tenant="acme", now=0):
    return client.put(
        f"/v1/articles/{article_id}/attachments",
        json={"expected_revision": revision, "file_ids": file_ids, "now": now},
        headers=tenant_headers(tenant),
    )


def test_replace_attachments_uses_revision_and_is_immediately_visible(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha")
    b = upload_file(client, "b", b"beta")
    create_article(client)

    r = replace(client, "art-1", 1, [b, a])
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["revision"] == 2
    assert [f["file_id"] for f in body["attachments"]] == [b, a]

    read = client.get("/v1/articles/art-1", headers=tenant_headers()).json()
    assert [f["file_id"] for f in read["attachments"]] == [b, a]

    # Stale revision is refused and nothing changes.
    stale = replace(client, "art-1", 1, [a])
    assert stale.status_code == 409 and stale.json()["error"]["code"] == "revision_conflict"
    assert client.get("/v1/articles/art-1", headers=tenant_headers()).json()["revision"] == 2

    # Replace with an empty list, then the old files are free.
    empty = replace(client, "art-1", 2, [])
    assert empty.status_code == 200 and empty.json()["attachments"] == []


def test_attachment_must_be_completed_same_tenant(client, service):
    make_tenant(client, "acme", 10_000)
    make_tenant(client, "other", 10_000)
    mine = upload_file(client, "mine", b"mine")
    theirs = upload_file(client, "theirs", b"theirs", tenant="other")
    create_article(client)

    r = replace(client, "art-1", 1, [theirs])
    assert r.status_code == 422 and r.json()["error"]["code"] == "attachment_unavailable"
    assert r.status_code == 422

    # A pending (never completed) upload cannot be referenced either.
    r = client.post(
        "/v1/uploads",
        json={"total_bytes": 3, "sha256": sha(b"raw"), "deadline": 100, "now": 0,
              "upload_id": "pending"},
        headers=tenant_headers(),
    )
    assert r.status_code == 201
    not_done = replace(client, "art-1", 1, ["pending"])
    assert not_done.status_code == 422

    ok = replace(client, "art-1", 1, [mine])
    assert ok.status_code == 200


def test_retried_replace_with_same_expected_revision_is_idempotent(client):
    make_tenant(client)
    f = upload_file(client, "f", b"data")
    create_article(client)
    first = replace(client, "art-1", 1, [f])
    assert first.status_code == 200
    retry = replace(client, "art-1", 1, [f])
    assert retry.status_code == 200, retry.text
    assert retry.json() == first.json()
    assert client.get("/v1/articles/art-1", headers=tenant_headers()).json()["revision"] == 2


def test_delete_article_releases_reference_but_keeps_file_downloadable(client):
    make_tenant(client)
    f = upload_file(client, "f", b"deletion-safe")
    create_article(client)
    assert replace(client, "art-1", 1, [f]).status_code == 200

    # Stale revision cannot delete.
    bad = client.delete(
        "/v1/articles/art-1", params={"expected_revision": 1, "now": 4}, headers=tenant_headers()
    )
    assert bad.status_code == 409

    gone = client.delete(
        "/v1/articles/art-1", params={"expected_revision": 2, "now": 5}, headers=tenant_headers()
    )
    assert gone.status_code == 200
    assert client.get("/v1/articles/art-1", headers=tenant_headers()).status_code == 404
    # File survives and stays downloadable; reference is released.
    assert client.get(f"/v1/files/{f}/content", headers=tenant_headers()).content == b"deletion-safe"
    mark = client.post(f"/v1/files/{f}/pending-cleanup", json={"now": 6}, headers=tenant_headers())
    assert mark.status_code == 200


def test_concurrent_article_replace_and_cleanup_never_reference_deleted_file(client, service):
    make_tenant(client)
    data = b"contended" * 4
    f = upload_file(client, "contended", data)
    create_article(client)
    assert replace(client, "art-1", 1, []).status_code == 200

    barrier = threading.Barrier(2)
    responses: dict[str, object] = {}

    def writer():
        barrier.wait()
        responses["replace"] = replace(client, "art-1", 1, [f], now=7)

    def remover():
        barrier.wait()
        responses["mark"] = client.post(
            f"/v1/files/{f}/pending-cleanup", json={"now": 7}, headers=tenant_headers()
        )
        responses["clean"] = client.post("/v1/maintenance/cleanup", json={"now": 7})

    threads = [threading.Thread(target=writer), threading.Thread(target=remover)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    article = client.get("/v1/articles/art-1", headers=tenant_headers()).json()
    referenced = [x["file_id"] for x in article["attachments"]]
    exists = service.storage.file_path(f).exists()
    reference_ok = responses["replace"].status_code == 200

    # Invariant: never "referenced to a file that was deleted".
    if referenced == [f]:
        assert exists, "article references a physically deleted file"
        assert client.get(f"/v1/files/{f}/content", headers=tenant_headers()).content == data
    if not exists:
        assert f not in referenced
        assert reference_ok is False


def test_concurrent_complete_calls_create_one_file(client, service):
    make_tenant(client)
    data = b"single-completion"
    upload_file_id = None
    r = client.post(
        "/v1/uploads",
        json={"total_bytes": len(data), "sha256": sha(data), "deadline": 1000,
              "now": 0, "upload_id": "once"},
        headers=tenant_headers(),
    )
    assert r.status_code == 201
    assert client.put(
        "/v1/uploads/once/segments",
        params={"start": 0, "end": len(data), "now": 1},
        content=data,
        headers=tenant_headers(),
    ).status_code == 200

    barrier = threading.Barrier(4)
    results = []

    def finish():
        barrier.wait()
        results.append(
            client.post("/v1/uploads/once/complete", json={"now": 2}, headers=tenant_headers())
        )

    threads = [threading.Thread(target=finish) for _ in range(4)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    ids = {r.json().get("file_id") for r in results}
    assert len(ids) == 1, [r.text for r in results]
    assert results[0].json()["size_bytes"] == len(data)
    # Reservation converted to usage exactly once.
    tenant = client.get("/v1/tenants/acme").json()
    assert tenant["used_bytes"] == len(data) and tenant["reserved_bytes"] == 0
    assert len(list(service.storage.files_dir.glob("*/*"))) == 1


def test_concurrent_conflicting_segments_yield_single_consistent_content(client, service):
    """One of two different payloads for the same range wins; the other is rejected."""
    make_tenant(client)
    total = 64
    a = b"A" * total
    b = b"B" * total
    r = client.post(
        "/v1/uploads",
        json={"total_bytes": total, "sha256": sha(a), "deadline": 1000, "now": 0,
              "upload_id": "conflict"},
        headers=tenant_headers(),
    )
    assert r.status_code == 201

    barrier = threading.Barrier(2)
    statuses = []

    def send(payload):
        barrier.wait()
        resp = client.put(
            "/v1/uploads/conflict/segments",
            params={"start": 0, "end": total, "now": 1},
            content=payload,
            headers=tenant_headers(),
        )
        statuses.append((resp.status_code, payload))

    threads = [threading.Thread(target=send, args=(p,)) for p in (a, b)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    winners = [p for code, p in statuses if code == 200]
    losers = [p for code, p in statuses if code == 409]
    assert len(winners) == 1 and len(losers) == 1, statuses
    assert service.storage.upload_data_path("conflict").read_bytes() == winners[0]


def test_referenced_files_cannot_be_marked_or_deleted_and_old_files_remain_reusable(client):
    make_tenant(client)
    a = upload_file(client, "a", b"shared-old")
    b = upload_file(client, "b", b"shared-new")
    create_article(client, "art-1")
    create_article(client, "art-2")

    assert replace(client, "art-1", 1, [a, b]).status_code == 200

    # Marking a referenced file pending cleanup is refused.
    r = client.post(
        f"/v1/files/{a}/pending-cleanup", json={"now": 1}, headers=tenant_headers()
    )
    assert r.status_code == 409 and r.json()["error"]["code"] == "file_referenced"

    # art-2 adopts the old file; art-1 drops it.
    assert replace(client, "art-2", 1, [a], now=2).status_code == 200
    assert replace(client, "art-1", 2, [b], now=3).status_code == 200
    # a is still referenced by art-2.
    still = client.post(f"/v1/files/{a}/pending-cleanup", json={"now": 4}, headers=tenant_headers())
    assert still.status_code == 409
    # b is still referenced by art-1.
    still_b = client.post(f"/v1/files/{b}/pending-cleanup", json={"now": 4}, headers=tenant_headers())
    assert still_b.status_code == 409


def test_pending_cleanup_blocks_reference_and_download_then_releases_capacity(client, service):
    make_tenant(client, capacity=20)
    data = b"x" * 10
    f = upload_file(client, "f", data)
    create_article(client)
    assert replace(client, "art-1", 1, [f]).status_code == 200
    assert replace(client, "art-1", 2, []).status_code == 200

    r = client.post(f"/v1/files/{f}/pending-cleanup", json={"now": 3}, headers=tenant_headers())
    assert r.status_code == 200 and r.json()["state"] == "pending_cleanup"
    # Capacity is still held until physical cleanup.
    assert client.get("/v1/tenants/acme").json()["used_bytes"] == 10

    # No new reference, no download.
    ref = replace(client, "art-1", 3, [f], now=4)
    assert ref.status_code == 409 and ref.json()["error"]["code"] == "attachment_pending_cleanup"
    dl = client.get(f"/v1/files/{f}/content", headers=tenant_headers())
    assert dl.status_code == 410

    # File still exists on disk until cleanup actually runs.
    assert service.storage.file_path(f).exists()
    result = client.post("/v1/maintenance/cleanup", json={"now": 4}).json()
    assert result["deleted_files"] == 1 and result["freed_bytes"] == 10
    assert not service.storage.file_path(f).exists()
    assert client.get("/v1/tenants/acme").json()["used_bytes"] == 0
    assert client.get(f"/v1/files/{f}", headers=tenant_headers()).status_code == 404
    # Repeatable.
    assert client.post("/v1/maintenance/cleanup").json()["deleted_files"] == 0


def test_cleanup_never_deletes_referenced_file_even_if_state_is_wrong(client, service):
    """Defence in depth: even a manually corrupted pending_cleanup row is skipped."""
    make_tenant(client)
    f = upload_file(client, "keep", b"keep me")
    create_article(client)
    assert replace(client, "art-1", 1, [f]).status_code == 200

    with service.db.write_transaction() as tx:
        tx.conn.execute("UPDATE files SET state='pending_cleanup' WHERE file_id=?", (f,))

    result = client.post("/v1/maintenance/cleanup").json()
    assert result["deleted_files"] == 0
    assert result["skipped_referenced_files"] == 1
    assert service.storage.file_path(f).read_bytes() == b"keep me"
    # Its state is still pending_cleanup, so downloads are refused, but the
    # referenced bytes were not deleted.
    assert client.get(f"/v1/files/{f}/content", headers=tenant_headers()).status_code == 410


def test_article_can_share_files_across_articles_and_revisions_are_stable(client):
    make_tenant(client)
    a = upload_file(client, "a", b"aaa")
    b = upload_file(client, "b", b"bbb")
    create_article(client, "art-1")
    create_article(client, "art-2")

    assert replace(client, "art-1", 1, [a]).status_code == 200
    assert replace(client, "art-2", 1, [a]).status_code == 200
    assert replace(client, "art-1", 2, [b]).status_code == 200

    assert [x["file_id"] for x in client.get(
        "/v1/articles/art-2", headers=tenant_headers()
    ).json()["attachments"]] == [a]
    assert [x["file_id"] for x in client.get(
        "/v1/articles/art-1", headers=tenant_headers()
    ).json()["attachments"]] == [b]
    # a still downloadable via art-2's reference.
    assert client.get(f"/v1/files/{a}/content", headers=tenant_headers()).status_code == 200


def test_concurrent_reference_vs_cleanup_has_consistent_outcome(client, service):
    """Race a reference attempt against marking+cleanup.

    Whichever transaction commits first wins: either the reference succeeds and
    the file survives cleanup, or cleanup wins and the reference is refused.
    """
    make_tenant(client)
    f = upload_file(client, "race", b"race-bytes")
    create_article(client)
    assert replace(client, "art-1", 1, []).status_code == 200

    barrier = threading.Barrier(2)
    results: dict[str, object] = {}

    def refer():
        barrier.wait()
        results["refer"] = replace(client, "art-1", 1, [f], now=5)

    def cleanup():
        barrier.wait()
        results["mark"] = client.post(
            f"/v1/files/{f}/pending-cleanup", json={"now": 5}, headers=tenant_headers()
        )
        results["clean"] = client.post("/v1/maintenance/cleanup", json={"now": 5})

    t1 = threading.Thread(target=refer)
    t2 = threading.Thread(target=cleanup)
    t1.start(); t2.start()
    t1.join(); t2.join()

    refer_response = results["refer"]
    article = client.get("/v1/articles/art-1", headers=tenant_headers()).json()
    file_exists = service.storage.file_path(f).exists()
    referenced = [x["file_id"] for x in article["attachments"]]

    if refer_response.status_code == 200:
        # Reference won; the referenced file must still be downloadable.
        assert f in referenced
        dl = client.get(f"/v1/files/{f}/content", headers=tenant_headers())
        assert dl.status_code == 200 and dl.content == b"race-bytes"
        assert file_exists
    else:
        # Cleanup won; reference was refused and content is gone.
        assert refer_response.status_code in (409, 410)
        assert f not in referenced
        if results["mark"].status_code == 200:  # mark succeeded, so cleanup deleted it
            assert not file_exists
