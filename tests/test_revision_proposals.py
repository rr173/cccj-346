"""Regression tests for revision proposals.

Covers:

* proposal creation rules (one operation per original attachment, duplicate-free
  result, same-tenant completed files only);
* immutable previews with real-byte downloads while the formal article keeps
  being edited;
* two proposals merged in sequence, including the second one's conflicts
  (missing target attachment, divergent title edits, duplicate attachments);
* open proposals delaying cleanup and returning capacity only after close;
* article deletion closing every open proposal (also across an id reuse);
* tenant-scoped request-id idempotency;
* durability of proposals and previews across a process restart.
"""

from __future__ import annotations

import hashlib
import threading

from conftest import make_tenant, tenant_headers


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def upload_file(client, name: str, data: bytes, *, tenant="acme", now=0) -> str:
    r = client.post(
        "/v1/uploads",
        json={"total_bytes": len(data), "sha256": sha(data), "deadline": 1_000_000,
              "now": now, "upload_id": f"up-{name}", "filename": name},
        headers=tenant_headers(tenant),
    )
    assert r.status_code == 201, r.text
    r = client.put(
        f"/v1/uploads/up-{name}/segments",
        params={"start": 0, "end": len(data), "now": now + 1},
        content=data,
        headers=tenant_headers(tenant),
    )
    assert r.status_code == 200, r.text
    r = client.post(
        f"/v1/uploads/up-{name}/complete",
        json={"now": now + 2},
        headers=tenant_headers(tenant),
    )
    assert r.status_code == 200, r.text
    return r.json()["file_id"]


def create_article(client, article_id="art-1", *, tenant="acme", title="T0", now=0):
    r = client.post(
        f"/v1/articles/{article_id}",
        json={"title": title, "now": now},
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


def create_proposal(client, article_id, body, *, tenant="acme"):
    return client.post(
        f"/v1/articles/{article_id}/proposals",
        json=body,
        headers=tenant_headers(tenant),
    )


def merge(client, proposal_id, request_id, *, tenant="acme", now=100):
    return client.post(
        f"/v1/proposals/{proposal_id}/merge",
        json={"request_id": request_id, "now": now},
        headers=tenant_headers(tenant),
    )


def abandon(client, proposal_id, request_id, *, tenant="acme", now=100):
    return client.post(
        f"/v1/proposals/{proposal_id}/abandon",
        json={"request_id": request_id, "now": now},
        headers=tenant_headers(tenant),
    )


def preview_ids(proposal: dict) -> list[str]:
    return [a["file"]["file_id"] for a in proposal["preview"]["attachments"]]


def base_ids(proposal: dict) -> list[str]:
    return [a["file"]["file_id"] for a in proposal["base_snapshot"]["attachments"]]


# ---------------------------------------------------------------------------
# Creation and preview
# ---------------------------------------------------------------------------
def test_proposal_preview_is_immutable_and_serves_real_bytes(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    d = upload_file(client, "d", b"delta", now=6)
    create_article(client, now=9)
    assert replace(client, "art-1", 1, [a, b], now=10).status_code == 200

    r = create_proposal(
        client,
        "art-1",
        {
            "request_id": "p1",
            "base_revision": 2,
            "change_title": True,
            "title": "T1",
            "operations": [
                {"kind": "replace", "target_file_id": a, "replacement_file_id": d},
                {"kind": "remove", "target_file_id": b},
            ],
            "append_file_ids": [],
            "now": 11,
        },
    )
    assert r.status_code == 201, r.text
    proposal = r.json()
    pid = proposal["proposal_id"]
    assert proposal["state"] == "open" and proposal["conclusion"] is None
    assert proposal["base_revision"] == 2
    assert base_ids(proposal) == [a, b]
    assert preview_ids(proposal) == [d]
    assert proposal["preview"]["title"] == "T1"
    assert proposal["base_snapshot"]["title"] == "T0"
    assert sorted(proposal["retained_file_ids"]) == sorted([d])

    # The formal article keeps being edited; the preview must not drift.
    assert replace(client, "art-1", 2, [b, a], now=12).status_code == 200
    again = client.get(f"/v1/proposals/{pid}", headers=tenant_headers()).json()
    assert preview_ids(again) == [d] and again["preview"]["title"] == "T1"
    assert base_ids(again) == [a, b]

    # Real bytes are downloadable for every file the preview lists.
    got = client.get(f"/v1/proposals/{pid}/files/{d}/content", headers=tenant_headers())
    assert got.status_code == 200 and got.content == b"delta"
    assert got.headers["X-Content-SHA256"] == sha(b"delta")

    # A file not in the preview cannot be fetched through it.
    missing = client.get(f"/v1/proposals/{pid}/files/{a}/content", headers=tenant_headers())
    assert missing.status_code == 404
    assert missing.json()["error"]["code"] == "file_not_in_preview"


def test_proposal_appends_go_to_the_end_in_order(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    x = upload_file(client, "x", b"x-ray", now=3)
    y = upload_file(client, "y", b"yankee", now=6)
    create_article(client, now=9)
    assert replace(client, "art-1", 1, [a], now=10).status_code == 200

    r = create_proposal(
        client,
        "art-1",
        {"request_id": "p1", "base_revision": 2, "operations": [],
         "append_file_ids": [x, y], "now": 11},
    )
    assert r.status_code == 201, r.text
    assert preview_ids(r.json()) == [a, x, y]


def test_proposal_requires_current_revision_and_known_targets(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    create_article(client, now=9)
    assert replace(client, "art-1", 1, [a], now=10).status_code == 200

    stale = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 1, "operations": [], "now": 11},
    )
    assert stale.status_code == 409 and stale.json()["error"]["code"] == "revision_conflict"

    unknown = create_proposal(
        client, "art-1",
        {"request_id": "p2", "base_revision": 2,
         "operations": [{"kind": "remove", "target_file_id": b}], "now": 12},
    )
    assert unknown.status_code == 422
    assert unknown.json()["error"]["code"] == "unknown_operation_target"


def test_one_operation_per_attachment_and_no_duplicate_result(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    d = upload_file(client, "d", b"delta", now=6)
    create_article(client, now=9)
    assert replace(client, "art-1", 1, [a, b], now=10).status_code == 200

    two_ops = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2,
         "operations": [
             {"kind": "remove", "target_file_id": a},
             {"kind": "replace", "target_file_id": a, "replacement_file_id": d},
         ], "now": 11},
    )
    assert two_ops.status_code == 422
    assert two_ops.json()["error"]["code"] == "duplicate_operation_target"

    dup_append = create_proposal(
        client, "art-1",
        {"request_id": "p2", "base_revision": 2, "operations": [],
         "append_file_ids": [d, d], "now": 12},
    )
    assert dup_append.status_code == 422
    assert dup_append.json()["error"]["code"] == "duplicate_file_ids"

    # A replacement that makes the resulting list duplicate another attachment.
    dup_result = create_proposal(
        client, "art-1",
        {"request_id": "p3", "base_revision": 2,
         "operations": [{"kind": "replace", "target_file_id": a, "replacement_file_id": b}],
         "now": 13},
    )
    assert dup_result.status_code == 422
    assert dup_result.json()["error"]["code"] == "duplicate_file_ids"


def test_proposal_rejects_foreign_pending_and_cleanup_files(client):
    make_tenant(client, "acme", 100_000)
    make_tenant(client, "other", 100_000)
    a = upload_file(client, "a", b"alpha", now=0)
    foreign = upload_file(client, "foreign", b"foreign", tenant="other", now=0)
    pending_data = b"pending-bytes"
    r = client.post(
        "/v1/uploads",
        json={"total_bytes": len(pending_data), "sha256": sha(pending_data),
              "deadline": 1_000_000, "now": 10, "upload_id": "up-pending"},
        headers=tenant_headers(),
    )
    assert r.status_code == 201
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a], now=21).status_code == 200

    foreign_op = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2,
         "operations": [{"kind": "replace", "target_file_id": a, "replacement_file_id": foreign}],
         "now": 22},
    )
    assert foreign_op.status_code == 422
    assert foreign_op.json()["error"]["code"] == "attachment_unavailable"

    pending_op = create_proposal(
        client, "art-1",
        {"request_id": "p2", "base_revision": 2, "operations": [],
         "append_file_ids": ["up-pending"], "now": 23},
    )
    assert pending_op.status_code == 422
    assert pending_op.json()["error"]["code"] == "attachment_unavailable"

    # A same-tenant file already in cleanup cannot be used either.
    gone = upload_file(client, "gone", b"gone soon", now=30)
    assert replace(client, "art-1", 2, [a, gone], now=33).status_code == 200
    assert replace(client, "art-1", 3, [a], now=34).status_code == 200
    assert client.post(
        f"/v1/files/{gone}/pending-cleanup", json={"now": 35}, headers=tenant_headers()
    ).status_code == 200
    cleanup_op = create_proposal(
        client, "art-1",
        {"request_id": "p3", "base_revision": 4, "operations": [],
         "append_file_ids": [gone], "now": 36},
    )
    assert cleanup_op.status_code == 409
    assert cleanup_op.json()["error"]["code"] == "attachment_pending_cleanup"


# ---------------------------------------------------------------------------
# Merge: two proposals in sequence, success and conflicts
# ---------------------------------------------------------------------------
def test_two_proposals_first_merges_second_conflicts_on_missing_target(client):
    """The literal required scenario: two open proposals, one merges, the other
    then reports the exact conflict and leaves the formal article untouched."""
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    c = upload_file(client, "c", b"charlie", now=6)
    d = upload_file(client, "d", b"delta", now=9)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a, b, c], now=21).status_code == 200

    # P1 replaces b with d; P2 removes b. Both target b, from revision 2.
    p1 = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2,
         "operations": [{"kind": "replace", "target_file_id": b, "replacement_file_id": d}],
         "now": 22},
    ).json()
    p2 = create_proposal(
        client, "art-1",
        {"request_id": "p2", "base_revision": 2,
         "operations": [{"kind": "remove", "target_file_id": b}], "now": 23},
    ).json()

    first = merge(client, p1["proposal_id"], "m1", now=24)
    assert first.status_code == 200, first.text
    # b was replaced in place; a and c keep their relative order around it.
    assert [x["file"]["file_id"] for x in first.json()["attachments"]] == [a, d, c]

    # P2's target b no longer exists: conflict, nothing else changes.
    second = merge(client, p2["proposal_id"], "m2", now=25)
    assert second.status_code == 409
    assert second.json()["error"]["conflicts"] == [
        {"type": "target_attachment_missing", "operation": "remove", "file_id": b}
    ]
    article = client.get("/v1/articles/art-1", headers=tenant_headers()).json()
    assert article["revision"] == 3
    assert [f["file_id"] for f in article["attachments"]] == [a, d, c]
    p2_state = client.get(f"/v1/proposals/{p2['proposal_id']}", headers=tenant_headers()).json()
    assert p2_state["state"] == "open" and p2_state["conclusion"] is None

    # P2 can still be abandoned, which releases its retention and closes it.
    abandoned = abandon(client, p2["proposal_id"], "ab1", now=26)
    assert abandoned.status_code == 200
    assert abandoned.json()["state"] == "abandoned"


def test_two_proposals_merge_in_sequence_and_preserve_others_work(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    c = upload_file(client, "c", b"charlie", now=6)
    d = upload_file(client, "d", b"delta", now=9)
    e = upload_file(client, "e", b"echo", now=12)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a, b, c], now=21).status_code == 200

    # Proposal 1: replace a -> d, keep b, keep c, append e.
    p1 = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2,
         "operations": [{"kind": "replace", "target_file_id": a, "replacement_file_id": d}],
         "append_file_ids": [e], "now": 22},
    ).json()
    # Proposal 2 (concurrently open): remove b, keep a and c.
    p2 = create_proposal(
        client, "art-1",
        {"request_id": "p2", "base_revision": 2,
         "operations": [{"kind": "remove", "target_file_id": b}],
         "now": 23},
    ).json()

    m1 = merge(client, p1["proposal_id"], "m1", now=24)
    assert m1.status_code == 200, m1.text
    merged1 = m1.json()
    assert merged1["merged_revision"] == 3
    assert [x["file"]["file_id"] for x in merged1["attachments"]] == [d, b, c, e]

    article = client.get("/v1/articles/art-1", headers=tenant_headers()).json()
    assert article["revision"] == 3
    assert [f["file_id"] for f in article["attachments"]] == [d, b, c, e]
    assert client.get(
        f"/v1/proposals/{p1['proposal_id']}", headers=tenant_headers()
    ).json()["state"] == "merged"

    # Proposal 2 still merges: b is still present; untouched attachments keep
    # their relative order; its own append (none) lands at the end.
    m2 = merge(client, p2["proposal_id"], "m2", now=25)
    assert m2.status_code == 200, m2.text
    merged2 = m2.json()
    assert merged2["merged_revision"] == 4
    assert [x["file"]["file_id"] for x in merged2["attachments"]] == [d, c, e]

    final = client.get("/v1/articles/art-1", headers=tenant_headers()).json()
    assert final["revision"] == 4
    assert [f["file_id"] for f in final["attachments"]] == [d, c, e]


def test_merge_replacement_keeps_target_position_and_appends_go_last(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    c = upload_file(client, "c", b"charlie", now=6)
    d = upload_file(client, "d", b"delta", now=9)
    x = upload_file(client, "x", b"xray", now=12)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a, b, c], now=21).status_code == 200

    # Formal edit first: shuffle to [c, a, b], then proposal based on rev 3
    # replaces a (now in the middle) and appends x.
    assert replace(client, "art-1", 2, [c, a, b], now=22).status_code == 200
    p = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 3,
         "operations": [{"kind": "replace", "target_file_id": a, "replacement_file_id": d}],
         "append_file_ids": [x], "now": 23},
    ).json()
    m = merge(client, p["proposal_id"], "m1", now=24)
    assert m.status_code == 200, m.text
    assert [z["file"]["file_id"] for z in m.json()["attachments"]] == [c, d, b, x]


def test_merge_conflict_missing_target_leaves_everything_unchanged(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a, b], now=21).status_code == 200

    p = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2,
         "operations": [{"kind": "remove", "target_file_id": b}], "now": 22},
    ).json()
    # Formal article removes b first (revision advances to 3).
    assert replace(client, "art-1", 2, [a], now=23).status_code == 200

    conflict = merge(client, p["proposal_id"], "m1", now=24)
    assert conflict.status_code == 409
    err = conflict.json()["error"]
    assert err["code"] == "merge_conflict"
    assert err["conflicts"] == [
        {"type": "target_attachment_missing", "operation": "remove", "file_id": b}
    ]
    # Nothing changed: article revision and open proposal.
    article = client.get("/v1/articles/art-1", headers=tenant_headers()).json()
    assert article["revision"] == 3 and [f["file_id"] for f in article["attachments"]] == [a]
    still_open = client.get(f"/v1/proposals/{p['proposal_id']}", headers=tenant_headers()).json()
    assert still_open["state"] == "open"

    # The failed merge did not consume the request number: re-sending it returns
    # the same conflict, and the number is still free for a different operation.
    retry = merge(client, p["proposal_id"], "m1", now=25)
    assert retry.status_code == 409 and retry.json()["error"]["code"] == "merge_conflict"
    other = abandon(client, p["proposal_id"], "m1", now=26)
    assert other.status_code == 200, other.text

    # Once accepted, the number cannot serve another operation or parameters.
    reuse = merge(client, p["proposal_id"], "m1", now=27)
    assert reuse.status_code == 409 and reuse.json()["error"]["code"] == "idempotency_key_reuse"


def test_merge_conflict_divergent_titles(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    create_article(client, title="T0", now=20)
    assert replace(client, "art-1", 1, [a], now=21).status_code == 200

    p = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2, "change_title": True, "title": "editor-A",
         "operations": [], "now": 22},
    ).json()
    # Formal article takes a different new title.  There is no title-only edit
    # endpoint, so bump the revision with an identical attachment list and patch
    # the title directly at the service layer to represent a concurrent edit.
    assert replace(client, "art-1", 2, [a], now=23).status_code == 200
    with client.app.state.service.db.write_transaction() as tx:
        tx.conn.execute("UPDATE articles SET title=? WHERE article_id=?", ("editor-B", "art-1"))

    conflict = merge(client, p["proposal_id"], "m1", now=24)
    assert conflict.status_code == 409
    types = {x["type"] for x in conflict.json()["error"]["conflicts"]}
    assert types == {"title_conflict"}

    # Same new value is not a conflict: a fresh proposal adopting editor-B merges.
    ok = create_proposal(
        client, "art-1",
        {"request_id": "p2", "base_revision": 3, "change_title": True, "title": "editor-B",
         "operations": [], "now": 25},
    )
    assert ok.status_code == 201, ok.text
    merged = merge(client, ok.json()["proposal_id"], "m2", now=26)
    assert merged.status_code == 200
    assert merged.json()["title"] == "editor-B"


def test_merge_conflict_duplicate_attachment(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    d = upload_file(client, "d", b"delta", now=6)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a, b], now=21).status_code == 200

    # Proposal replaces a with d.  Before merging, the formal article adopts d
    # as well, so merging would produce [d, b, d].
    p = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2,
         "operations": [{"kind": "replace", "target_file_id": a, "replacement_file_id": d}],
         "now": 22},
    ).json()
    assert replace(client, "art-1", 2, [a, b, d], now=23).status_code == 200

    conflict = merge(client, p["proposal_id"], "m1", now=24)
    assert conflict.status_code == 409
    types = {x["type"]: x for x in conflict.json()["error"]["conflicts"]}
    assert "duplicate_attachment" in types
    assert types["duplicate_attachment"]["file_id"] == d


# ---------------------------------------------------------------------------
# Retention: open previews delay cleanup; close returns capacity
# ---------------------------------------------------------------------------
def test_open_proposal_delays_cleanup_and_close_returns_capacity(client, service):
    make_tenant(client, capacity=100)
    a = upload_file(client, "a", b"a" * 10, now=0)
    b = upload_file(client, "b", b"b" * 10, now=3)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a, b], now=21).status_code == 200

    # Proposal removes a but keeps b: only b (and nothing new) is retained.
    p_remove_a = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2,
         "operations": [{"kind": "remove", "target_file_id": a}], "now": 22},
    ).json()
    # A second open proposal retains a via a replace-independent keep.
    p_keep = create_proposal(
        client, "art-1",
        {"request_id": "p2", "base_revision": 2, "operations": [],
         "append_file_ids": [], "now": 23},
    ).json()

    # Formal article drops both references.
    assert replace(client, "art-1", 2, [], now=24).status_code == 200

    # a is retained by p_keep; b is retained by both. Neither enters cleanup.
    for fid in (a, b):
        mark = client.post(
            f"/v1/files/{fid}/pending-cleanup", json={"now": 25}, headers=tenant_headers()
        )
        assert mark.status_code == 409
        assert mark.json()["error"]["code"] == "file_retained_by_proposal"

    # Capacity stays fully used and bytes stay on disk / downloadable.
    assert client.get("/v1/tenants/acme", headers=tenant_headers()).json()["used_bytes"] == 20
    assert service.storage.file_path(a).exists() and service.storage.file_path(b).exists()

    # Close the keeper of a; a can now enter cleanup, b is still retained.
    ab = abandon(client, p_keep["proposal_id"], "ab1", now=26)
    assert ab.status_code == 200
    assert client.post(
        f"/v1/files/{a}/pending-cleanup", json={"now": 27}, headers=tenant_headers()
    ).status_code == 200
    still = client.post(
        f"/v1/files/{b}/pending-cleanup", json={"now": 27}, headers=tenant_headers()
    )
    assert still.status_code == 409

    # Physical cleanup removes a only; b's capacity remains reserved.
    result = client.post("/v1/maintenance/cleanup", json={"now": 28}).json()
    assert result["deleted_files"] == 1 and result["freed_bytes"] == 10
    assert not service.storage.file_path(a).exists()
    assert service.storage.file_path(b).exists()
    assert client.get("/v1/tenants/acme", headers=tenant_headers()).json()["used_bytes"] == 10

    # Closing the last proposal releases b as well.
    assert abandon(client, p_remove_a["proposal_id"], "ab2", now=29).status_code == 200
    assert client.post(
        f"/v1/files/{b}/pending-cleanup", json={"now": 30}, headers=tenant_headers()
    ).status_code == 200
    result = client.post("/v1/maintenance/cleanup", json={"now": 31}).json()
    assert result["deleted_files"] == 1 and result["freed_bytes"] == 10
    assert client.get("/v1/tenants/acme", headers=tenant_headers()).json()["used_bytes"] == 0


def test_closed_proposal_keeps_history_but_stops_preview_downloads(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a], now=21).status_code == 200
    p = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2, "operations": [], "now": 22},
    ).json()
    pid = p["proposal_id"]
    assert client.get(f"/v1/proposals/{pid}/files/{a}/content", headers=tenant_headers()).status_code == 200

    assert abandon(client, pid, "ab1", now=23).status_code == 200
    closed = client.get(f"/v1/proposals/{pid}", headers=tenant_headers()).json()
    assert closed["state"] == "abandoned" and closed["conclusion"] == "abandoned"
    assert closed["closed_now"] == 23 and closed["retained_file_ids"] == []

    dl = client.get(f"/v1/proposals/{pid}/files/{a}/content", headers=tenant_headers())
    assert dl.status_code == 410 and dl.json()["error"]["code"] == "proposal_closed"

    # Listing still returns the closed record for historical queries.
    listing = client.get("/v1/articles/art-1/proposals", headers=tenant_headers()).json()
    assert [x["proposal_id"] for x in listing["proposals"]] == [pid]
    assert listing["proposals"][0]["state"] == "abandoned"


# ---------------------------------------------------------------------------
# Article deletion
# ---------------------------------------------------------------------------
def test_deleting_article_closes_its_open_proposals_and_id_reuse_stays_closed(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a], now=21).status_code == 200
    p = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2, "operations": [], "now": 22},
    ).json()
    pid = p["proposal_id"]

    deleted = client.delete(
        "/v1/articles/art-1", params={"expected_revision": 2, "now": 23},
        headers=tenant_headers(),
    )
    assert deleted.status_code == 200
    assert deleted.json()["closed_proposals"] == 1

    closed = client.get(f"/v1/proposals/{pid}", headers=tenant_headers()).json()
    assert closed["state"] == "article_deleted"
    assert closed["conclusion"] == "article_deleted"
    dl = client.get(f"/v1/proposals/{pid}/files/{a}/content", headers=tenant_headers())
    assert dl.status_code == 410 and dl.json()["error"]["code"] == "proposal_closed"
    # Cannot merge or abandon a proposal closed by deletion.
    assert merge(client, pid, "m1", now=24).status_code == 409
    assert abandon(client, pid, "ab1", now=24).status_code == 409

    # Recreate an article with the same id: old proposal stays dead.
    create_article(client, now=25)
    assert client.get("/v1/articles/art-1", headers=tenant_headers()).json()["revision"] == 1
    again = client.get(f"/v1/proposals/{pid}", headers=tenant_headers()).json()
    assert again["state"] == "article_deleted"
    assert merge(client, pid, "m2", now=26).status_code == 409

    # New proposals for the new article work independently.
    fresh = create_proposal(
        client, "art-1",
        {"request_id": "p2", "base_revision": 1, "operations": [], "now": 27},
    )
    assert fresh.status_code == 201, fresh.text


# ---------------------------------------------------------------------------
# Idempotency
# ---------------------------------------------------------------------------
def test_request_id_is_tenant_scoped_and_replays_original_result(client):
    make_tenant(client, "acme")
    make_tenant(client, "other")
    a = upload_file(client, "a", b"alpha", now=0)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a], now=21).status_code == 200

    body = {"request_id": "shared", "base_revision": 2, "operations": [], "now": 22}
    first = create_proposal(client, "art-1", body)
    assert first.status_code == 201
    replay = create_proposal(client, "art-1", body)
    assert replay.status_code == 201 and replay.json() == first.json()
    assert replay.headers["Idempotent-Replayed"] == "true"

    # Same number with different parameters is rejected.
    changed = dict(body, now=23)
    reuse = create_proposal(client, "art-1", changed)
    assert reuse.status_code == 409
    assert reuse.json()["error"]["code"] == "idempotency_key_reuse"

    # The same request id is free in another tenant.  Article ids are globally
    # unique, so the second tenant uses its own article number.
    other_article = client.post(
        "/v1/articles/art-other", json={"title": "T", "now": 1}, headers=tenant_headers("other")
    )
    assert other_article.status_code == 201
    other = client.post(
        "/v1/articles/art-other/proposals",
        json={"request_id": "shared", "base_revision": 1, "operations": [], "now": 2},
        headers=tenant_headers("other"),
    )
    assert other.status_code == 201, other.text


# ---------------------------------------------------------------------------
# Concurrency: serializable outcomes
# ---------------------------------------------------------------------------
def test_concurrent_merge_and_article_edit_have_one_serial_outcome(client):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    b = upload_file(client, "b", b"bravo", now=3)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a, b], now=21).status_code == 200
    p = create_proposal(
        client, "art-1",
        {"request_id": "p1", "base_revision": 2,
         "operations": [{"kind": "remove", "target_file_id": b}], "now": 22},
    ).json()
    pid = p["proposal_id"]

    barrier = threading.Barrier(2)
    outcomes: dict[str, object] = {}

    def do_merge():
        barrier.wait()
        outcomes["merge"] = merge(client, pid, "m1", now=24)

    def do_edit():
        barrier.wait()
        outcomes["edit"] = replace(client, "art-1", 2, [a], now=24)

    threads = [threading.Thread(target=do_merge), threading.Thread(target=do_edit)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    article = client.get("/v1/articles/art-1", headers=tenant_headers()).json()
    proposal = client.get(f"/v1/proposals/{pid}", headers=tenant_headers()).json()

    if outcomes["merge"].status_code == 200:
        # Merge committed first (or its winning transaction did): the proposal
        # is closed and the article revision advanced by the merge.
        assert proposal["state"] == "merged"
        assert article["revision"] in (3, 4)
    else:
        # The edit removed b first; the merge then conflicts and the proposal
        # stays open, exactly matching a serial edit-then-merge order.
        assert outcomes["merge"].status_code == 409
        assert proposal["state"] == "open"
        assert outcomes["edit"].status_code == 200
        assert [f["file_id"] for f in article["attachments"]] == [a]


def test_concurrent_proposal_creation_and_cleanup_never_loses_preview_bytes(client, service):
    make_tenant(client)
    a = upload_file(client, "a", b"alpha", now=0)
    create_article(client, now=20)
    assert replace(client, "art-1", 1, [a], now=21).status_code == 200
    # Drop the formal reference so cleanup can win only if the proposal hasn't
    # retained the file yet.
    assert replace(client, "art-1", 2, [], now=22).status_code == 200

    barrier = threading.Barrier(2)
    outcomes: dict[str, object] = {}

    def propose():
        barrier.wait()
        outcomes["proposal"] = create_proposal(
            client, "art-1",
            {"request_id": "p1", "base_revision": 3, "operations": [],
             "append_file_ids": [a], "now": 23},
        )

    def clean():
        barrier.wait()
        outcomes["mark"] = client.post(
            f"/v1/files/{a}/pending-cleanup", json={"now": 23}, headers=tenant_headers()
        )
        outcomes["cleanup"] = client.post(
            "/v1/maintenance/cleanup", json={"now": 23}
        )

    threads = [threading.Thread(target=propose), threading.Thread(target=clean)]
    for t in threads:
        t.start()
    for t in threads:
        t.join()

    if outcomes["proposal"].status_code == 201:
        # Retention won: bytes remain and the preview download works.
        pid = outcomes["proposal"].json()["proposal_id"]
        assert service.storage.file_path(a).exists()
        dl = client.get(f"/v1/proposals/{pid}/files/{a}/content", headers=tenant_headers())
        assert dl.status_code == 200 and dl.content == b"alpha"
        assert outcomes["mark"].status_code == 409
    else:
        # Cleanup won: the proposal could not reference a non-completed file.
        assert outcomes["proposal"].status_code in (409, 410)
        assert not service.storage.file_path(a).exists()


# ---------------------------------------------------------------------------
# Durability across restart
# ---------------------------------------------------------------------------
def test_proposals_and_previews_survive_restart(tmp_path):
    import subprocess
    import sys
    import textwrap

    pkg = str(tmp_path.__class__ and __import__("pathlib").Path(__file__).resolve().parents[1])
    libs = str(__import__("pathlib").Path(pkg) / ".pylibs")

    child = textwrap.dedent(
        """
        import hashlib, json, sys
        from pathlib import Path
        sys.path[:0] = [sys.argv[1], sys.argv[2]]
        from fastapi.testclient import TestClient
        from attachment_service.api import create_app
        from attachment_service.db import Database
        from attachment_service.service import AttachmentService
        from attachment_service.storage import Storage

        root = Path(sys.argv[3]); phase = sys.argv[4]
        svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
        svc.initialize()
        c = TestClient(create_app(svc))
        H = {"X-Tenant-Id": "acme"}

        def up(name, data, now):
            c.post("/v1/uploads", json={"total_bytes": len(data),
                  "sha256": hashlib.sha256(data).hexdigest(), "deadline": 1000000,
                  "now": now, "upload_id": name}, headers=H)
            c.put(f"/v1/uploads/{name}/segments",
                  params={"start": 0, "end": len(data), "now": now + 1},
                  content=data, headers=H)
            return c.post(f"/v1/uploads/{name}/complete",
                          json={"now": now + 2}, headers=H).json()["file_id"]

        if phase == "setup":
            c.post("/v1/tenants/acme", json={"capacity_bytes": 100000, "now": 0})
            a = up("a", b"alpha", 0); b = up("b", b"bravo", 3); d = up("d", b"delta", 6)
            c.post("/v1/articles/art", json={"title": "T0", "now": 20}, headers=H)
            r = c.put("/v1/articles/art/attachments",
                      json={"expected_revision": 1, "file_ids": [a, b], "now": 21}, headers=H)
            assert r.status_code == 200
            p = c.post("/v1/articles/art/proposals", json={
                "request_id": "p1", "base_revision": 2, "change_title": True, "title": "T1",
                "operations": [{"kind": "replace", "target_file_id": a, "replacement_file_id": d}],
                "append_file_ids": [], "now": 22}, headers=H)
            assert p.status_code == 201, p.text
            pid = p.json()["proposal_id"]
            # Drop b's formal reference; the open preview must keep it alive.
            assert c.put("/v1/articles/art/attachments",
                         json={"expected_revision": 2, "file_ids": [a], "now": 23},
                         headers=H).status_code == 200
            mark = c.post(f"/v1/files/{b}/pending-cleanup", json={"now": 24}, headers=H)
            assert mark.status_code == 409
            json.dump({"proposal_id": pid, "a": a, "b": b, "d": d},
                      open(root / "state.json", "w"))
            print("SETUP-OK")
        else:
            state = json.load(open(root / "state.json"))
            pid, a, b, d = state["proposal_id"], state["a"], state["b"], state["d"]
            p = c.get(f"/v1/proposals/{pid}", headers=H).json()
            assert p["state"] == "open", p
            assert [x["file"]["file_id"] for x in p["preview"]["attachments"]] == [d, b]
            assert p["preview"]["title"] == "T1"
            # Valid preview still serves real bytes after restart.
            got = c.get(f"/v1/proposals/{pid}/files/{b}/content", headers=H)
            assert got.status_code == 200 and got.content == b"bravo"
            # Retention survived too.
            mark = c.post(f"/v1/files/{b}/pending-cleanup", json={"now": 25}, headers=H)
            assert mark.status_code == 409 and mark.json()["error"]["code"] == "file_retained_by_proposal"
            # Idempotent replay of the original create still returns the same id.
            replay = c.post("/v1/articles/art/proposals", json={
                "request_id": "p1", "base_revision": 2, "change_title": True, "title": "T1",
                "operations": [{"kind": "replace", "target_file_id": a, "replacement_file_id": d}],
                "append_file_ids": [], "now": 22}, headers=H)
            assert replay.status_code == 201 and replay.json()["proposal_id"] == pid
            # And it can now be merged against the current formal article.
            m = c.post(f"/v1/proposals/{pid}/merge",
                       json={"request_id": "m1", "now": 26}, headers=H)
            assert m.status_code == 200, m.text
            assert m.json()["merged_revision"] == 4
            art = c.get("/v1/articles/art", headers=H).json()
            assert [f["file_id"] for f in art["attachments"]] == [d]
            print("RESTART-OK")
        """
    )
    script = tmp_path / "child.py"
    script.write_text(child)
    data_root = tmp_path / "data"
    setup = subprocess.run(
        [sys.executable, "-I", str(script), libs, pkg, str(data_root), "setup"],
        capture_output=True, text=True, timeout=180,
    )
    assert "SETUP-OK" in setup.stdout, setup.stderr
    verify = subprocess.run(
        [sys.executable, "-I", str(script), libs, pkg, str(data_root), "verify"],
        capture_output=True, text=True, timeout=180,
    )
    assert verify.returncode == 0, verify.stderr
    assert "RESTART-OK" in verify.stdout
