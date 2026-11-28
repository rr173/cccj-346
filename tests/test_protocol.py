"""Protocol edge cases: bounds, tenant isolation, deadline via maintenance."""

from __future__ import annotations

import hashlib

from conftest import make_tenant, tenant_headers


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def start(client, upload_id, data, *, tenant="acme", now=0, deadline=100):
    return client.post(
        "/v1/uploads",
        json={
            "total_bytes": len(data),
            "sha256": sha(data),
            "deadline": deadline,
            "now": now,
            "upload_id": upload_id,
        },
        headers=tenant_headers(tenant),
    )


def test_segment_outside_declared_length_rejected_without_writes(client, service):
    make_tenant(client)
    data = b"0123456789"
    assert start(client, "bounded", data).status_code == 201
    r = client.put(
        "/v1/uploads/bounded/segments",
        params={"start": 5, "end": 11, "now": 1},
        content=b"56789X",
        headers=tenant_headers(),
    )
    assert r.status_code == 422 and r.json()["error"]["code"] == "segment_out_of_bounds"
    assert client.get("/v1/uploads/bounded", headers=tenant_headers()).json()["coverage"] == []
    assert service.storage.upload_data_path("bounded").read_bytes() == b"\x00" * 10


def test_segment_rejects_negative_or_empty_range(client):
    make_tenant(client)
    data = b"abc"
    start(client, "r", data)
    for a, b in [(-1, 2), (2, 2), (3, 1)]:
        r = client.put(
            f"/v1/uploads/r/segments",
            params={"start": a, "end": b, "now": 1},
            content=b"x" * max(0, b - a),
            headers=tenant_headers(),
        )
        assert r.status_code == 422, (a, b, r.text)


def test_uploads_and_files_are_tenant_isolated(client):
    make_tenant(client, "acme")
    make_tenant(client, "beta")
    data = b"isolation"
    assert start(client, "acme-up", data, tenant="acme").status_code == 201

    # Another tenant cannot see or upload to it.
    assert client.get("/v1/uploads/acme-up", headers=tenant_headers("beta")).status_code == 404
    r = client.put(
        "/v1/uploads/acme-up/segments",
        params={"start": 0, "end": len(data), "now": 1},
        content=data,
        headers=tenant_headers("beta"),
    )
    assert r.status_code == 404

    # Complete it in acme and confirm beta cannot download it.
    client.put(
        "/v1/uploads/acme-up/segments",
        params={"start": 0, "end": len(data), "now": 2},
        content=data,
        headers=tenant_headers("acme"),
    )
    f = client.post(
        "/v1/uploads/acme-up/complete", json={"now": 3}, headers=tenant_headers("acme")
    ).json()["file_id"]
    assert client.get(f"/v1/files/{f}/content", headers=tenant_headers("beta")).status_code == 404
    assert client.get(f"/v1/files/{f}/content", headers=tenant_headers("acme")).content == data


def test_maintenance_clock_expires_due_uploads(client, service):
    make_tenant(client, capacity=100)
    data = b"m" * 30
    assert start(client, "due", data, now=0, deadline=10).status_code == 201
    client.put(
        "/v1/uploads/due/segments",
        params={"start": 0, "end": 30, "now": 1},
        content=data,
        headers=tenant_headers(),
    )
    # No tenant request yet; maintenance itself advances the clock.
    result = client.post("/v1/maintenance/cleanup", json={"now": 10}).json()
    assert result["expired_uploads"] == 1
    assert not service.storage.upload_dir("due").exists()
    assert client.get("/v1/tenants/acme").json()["reserved_bytes"] == 0
    assert client.get("/v1/uploads/due", headers=tenant_headers()).json()["state"] == "expired"


def test_completed_upload_reports_its_completion_on_retry(client):
    make_tenant(client)
    data = b"again"
    start(client, "retry-done", data)
    client.put(
        "/v1/uploads/retry-done/segments",
        params={"start": 0, "end": len(data), "now": 1},
        content=data,
        headers=tenant_headers(),
    )
    first = client.post(
        "/v1/uploads/retry-done/complete", json={"now": 2}, headers=tenant_headers()
    )
    second = client.post(
        "/v1/uploads/retry-done/complete", json={"now": 3}, headers=tenant_headers()
    )
    assert first.status_code == second.status_code == 200
    assert first.json()["file_id"] == second.json()["file_id"]
    # Only one file on disk and capacity counted once.
    assert len(list(service_files(client))) == 1
    assert client.get("/v1/tenants/acme").json()["used_bytes"] == len(data)


def service_files(client):
    # reach through the TestClient app state for the storage dir
    from pathlib import Path

    service = client.app.state.service
    return Path(service.storage.files_dir).glob("*/*")
