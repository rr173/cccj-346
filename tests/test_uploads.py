"""Upload protocol: ranges, overlap rules, deadlines, completion, restart."""

from __future__ import annotations

import hashlib
import os
import signal
import subprocess
import sys
import textwrap
import time
from pathlib import Path

import pytest

from conftest import make_tenant, tenant_headers


def sha(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def start(client, data: bytes, *, now=0, deadline=1000, tenant="acme", upload_id=None):
    body = {
        "total_bytes": len(data),
        "sha256": sha(data),
        "deadline": deadline,
        "now": now,
        "filename": "sample.bin",
        "content_type": "application/octet-stream",
    }
    if upload_id:
        body["upload_id"] = upload_id
    return client.post("/v1/uploads", json=body, headers=tenant_headers(tenant))


def put(client, upload_id, data, start_, end_, *, now, tenant="acme", headers=None):
    h = tenant_headers(tenant)
    if headers:
        h.update(headers)
    return client.put(
        f"/v1/uploads/{upload_id}/segments",
        params={"start": start_, "end": end_, "now": now},
        content=data[start_:end_],
        headers=h,
    )


def complete(client, upload_id, *, now, tenant="acme"):
    return client.post(
        f"/v1/uploads/{upload_id}/complete", json={"now": now}, headers=tenant_headers(tenant)
    )


def test_upload_out_of_order_overlap_and_real_download(client, service):
    make_tenant(client)
    data = bytes(range(256)) * 40 + b"tail"
    r = start(client, data, upload_id="up-1")
    assert r.status_code == 201, r.text
    assert r.json()["coverage"] == []

    # Out of order, adjacent, and an overlapping identical retransmit.
    assert put(client, "up-1", data, 5000, len(data), now=1).status_code == 200
    assert put(client, "up-1", data, 0, 2500, now=2).status_code == 200
    assert put(client, "up-1", data, 2000, 6000, now=3).status_code == 200
    body = put(client, "up-1", data, 100, 300, now=4).json()
    assert body["coverage"] == [{"start": 0, "end": len(data)}]
    assert body["complete"] is True

    done = complete(client, "up-1", now=5)
    assert done.status_code == 200, done.text
    file_id = done.json()["file_id"]
    assert done.json()["sha256"] == sha(data)

    dl = client.get(f"/v1/files/{file_id}/content", headers=tenant_headers())
    assert dl.status_code == 200
    assert dl.content == data
    assert dl.headers["x-content-sha256"] == sha(data)
    assert dl.headers["content-length"] == str(len(data))

    # The bytes are actually on disk, not merely counted.
    stored = service.storage.file_path(file_id)
    assert stored.is_file() and stored.read_bytes() == data


def test_conflicting_overlap_rejects_whole_segment_and_keeps_stored_bytes(client):
    make_tenant(client)
    data = b"A" * 100
    assert start(client, data, upload_id="up").status_code == 201
    assert put(client, "up", data, 0, 60, now=1).status_code == 200

    mixed = bytearray(data[40:80])
    mixed[0] ^= 0xFF  # one differing byte in the overlap
    r = client.put(
        "/v1/uploads/up/segments",
        params={"start": 40, "end": 80, "now": 2},
        content=bytes(mixed),
        headers=tenant_headers(),
    )
    assert r.status_code == 409 and r.json()["error"]["code"] == "segment_conflict"
    # Nothing from the rejected request was kept, including its non-overlapping tail.
    status = client.get("/v1/uploads/up", headers=tenant_headers()).json()
    assert status["coverage"] == [{"start": 0, "end": 60}]



def test_conflicting_overlap_leaves_stored_bytes_untouched(client, service):
    make_tenant(client)
    data = b"0123456789" * 10
    assert start(client, data, upload_id="up2").status_code == 201
    assert put(client, "up2", data, 0, 50, now=1).status_code == 200
    bad = bytearray(data[20:70])
    bad[0] ^= 0xFF
    r = client.put(
        "/v1/uploads/up2/segments",
        params={"start": 20, "end": 70, "now": 2},
        content=bytes(bad),
        headers=tenant_headers(),
    )
    assert r.status_code == 409
    on_disk = service.storage.upload_data_path("up2").read_bytes()
    assert on_disk[:50] == data[:50]
    assert on_disk[70:] == b"\x00" * (len(data) - 70)


def test_segment_length_must_match_range(client):
    make_tenant(client)
    data = b"x" * 10
    start(client, data, upload_id="up")
    r = client.put(
        "/v1/uploads/up/segments",
        params={"start": 0, "end": 10, "now": 1},
        content=b"short",
        headers=tenant_headers(),
    )
    assert r.status_code == 422 and r.json()["error"]["code"] == "segment_length_mismatch"
    assert client.get("/v1/uploads/up", headers=tenant_headers()).json()["received_bytes"] == 0


def test_incomplete_or_bad_hash_cannot_complete_or_download(client):
    make_tenant(client)
    data = b"payload-bytes"
    start(client, data, upload_id="up")
    put(client, "up", data, 0, 5, now=1)
    r = complete(client, "up", now=2)
    assert r.status_code == 409 and r.json()["error"]["code"] == "upload_incomplete"

    put(client, "up", data, 5, len(data), now=3)

    wrong = b"payload-BYTES"
    r2 = client.post(
        "/v1/uploads",
        json={"total_bytes": len(wrong), "sha256": sha(b"something else"), "deadline": 100, "now": 3,
              "upload_id": "badhash"},
        headers=tenant_headers(),
    )
    assert r2.status_code == 201
    put(client, "badhash", wrong, 0, len(wrong), now=4)
    r3 = complete(client, "badhash", now=5)
    assert r3.status_code == 422 and r3.json()["error"]["code"] == "sha256_mismatch"
    assert client.get("/v1/files/badhash/content", headers=tenant_headers()).status_code == 404


def test_deadline_expiry_is_terminal_and_releases_reservation(client):
    make_tenant(client, capacity=100)
    data = b"z" * 40
    start(client, data, now=0, deadline=10, upload_id="exp")
    assert client.get("/v1/tenants/acme").json()["reserved_bytes"] == 40
    put(client, "exp", data, 0, 20, now=5)

    # A late segment at the deadline expires the upload and is rejected.
    late = put(client, "exp", data, 20, 40, now=10)
    assert late.status_code == 410 and late.json()["error"]["code"] == "upload_expired"
    assert client.get("/v1/tenants/acme").json()["reserved_bytes"] == 0
    assert client.get("/v1/tenants/acme").json()["available_bytes"] == 100

    # The clock cannot go backwards; the upload stays expired either way.
    late2 = put(client, "exp", data, 0, 10, now=6)
    assert late2.status_code == 409
    late3 = put(client, "exp", data, 0, 10, now=10)
    assert late3.status_code == 410
    # Completion also loses against expiry.
    assert complete(client, "exp", now=11).status_code == 410


def test_completion_and_expiry_race_has_one_winner(client):
    make_tenant(client, capacity=100)
    data = b"r" * 30
    start(client, data, now=0, deadline=10, upload_id="race")
    put(client, "race", data, 0, 30, now=9)
    # Arriving exactly at the deadline is a loss for the upload.
    r = complete(client, "race", now=10)
    assert r.status_code == 410, r.text
    assert client.get("/v1/tenants/acme").json()["reserved_bytes"] == 0
    assert client.get("/v1/tenants/acme").json()["used_bytes"] == 0

    # Monotonic clock: earlier "now" is rejected.
    assert put(client, "race", data, 0, 1, now=3).status_code == 409


def test_clocks_are_monotonic_and_capacity_is_logical(client):
    make_tenant(client, capacity=100)
    assert client.post(
        "/v1/tenants/acme", json={"capacity_bytes": 100, "now": 0}
    ).status_code == 200
    r = client.post(
        "/v1/uploads",
        json={"total_bytes": 100, "sha256": sha(b"a" * 100), "deadline": 50, "now": 0,
              "upload_id": "first"},
        headers=tenant_headers(),
    )
    assert r.status_code == 201
    # Different content, same size as a future file: still charged per logical byte.
    r2 = client.post(
        "/v1/uploads",
        json={"total_bytes": 1, "sha256": sha(b"b"), "deadline": 50, "now": 0,
              "upload_id": "second"},
        headers=tenant_headers(),
    )
    assert r2.status_code == 409 and r2.json()["error"]["code"] == "capacity_exceeded"

    # Reservation becomes usage, never both.
    data = b"a" * 100
    put(client, "first", data, 0, 100, now=1)
    assert complete(client, "first", now=2).status_code == 200
    t = client.get("/v1/tenants/acme").json()
    assert t["used_bytes"] == 100 and t["reserved_bytes"] == 0

    # Time travel is refused.
    third = client.post(
        "/v1/uploads",
        json={"total_bytes": 1, "sha256": sha(b"c"), "deadline": 60, "now": 1,
              "upload_id": "third"},
        headers=tenant_headers(),
    )
    assert third.status_code == 409 and third.json()["error"]["code"] == "time_regression"


def test_cancel_reclaims_real_segments_and_capacity(client, service):
    make_tenant(client, capacity=50)
    data = b"c" * 40
    start(client, data, now=0, deadline=100, upload_id="cancel-me")
    put(client, "cancel-me", data, 0, 20, now=1)
    upload_dir = service.storage.upload_dir("cancel-me")
    assert upload_dir.exists()
    r = client.post("/v1/uploads/cancel-me/cancel", json={"now": 2}, headers=tenant_headers())
    assert r.status_code == 200 and r.json()["state"] == "cancelled"
    assert not upload_dir.exists()
    assert client.get("/v1/tenants/acme").json()["reserved_bytes"] == 0
    # Cancelled upload cannot be revived or completed.
    assert put(client, "cancel-me", data, 0, 10, now=3).status_code == 409
    assert complete(client, "cancel-me", now=4).status_code == 409


def test_start_upload_is_idempotent_with_client_upload_id(client):
    make_tenant(client)
    data = b"idem" * 10
    a = start(client, data, upload_id="stable")
    b = start(client, data, upload_id="stable")
    assert a.status_code == 201 and b.status_code == 200
    assert a.json() == b.json()

    conflict = client.post(
        "/v1/uploads",
        json={"total_bytes": 999, "sha256": sha(data), "deadline": 100, "now": 0,
              "upload_id": "stable"},
        headers=tenant_headers(),
    )
    assert conflict.status_code == 409 and conflict.json()["error"]["code"] == "upload_id_conflict"


def test_segment_retry_with_idempotency_key_replays(client):
    make_tenant(client)
    data = b"q" * 20
    start(client, data, upload_id="idemseg")
    first = put(client, "idemseg", data, 0, 10, now=1, headers={"Idempotency-Key": "seg-1"})
    second = put(client, "idemseg", data, 0, 10, now=1, headers={"Idempotency-Key": "seg-1"})
    assert first.status_code == second.status_code == 200
    assert second.headers.get("idempotent-replayed") == "true"
    assert first.json() == second.json()


def test_zero_byte_upload(client, service):
    make_tenant(client)
    start(client, b"", upload_id="empty")
    r = complete(client, "empty", now=1)
    assert r.status_code == 200
    f = r.json()["file_id"]
    dl = client.get(f"/v1/files/{f}/content", headers=tenant_headers())
    assert dl.status_code == 200 and dl.content == b""
    assert service.storage.file_path(f).read_bytes() == b""


RESTART_CHILD = textwrap.dedent(
    """
    import hashlib, json, sys
    from pathlib import Path
    sys.path[:0] = [sys.argv[1], sys.argv[2]]
    from fastapi.testclient import TestClient
    from attachment_service.api import create_app
    from attachment_service.db import Database
    from attachment_service.service import AttachmentService
    from attachment_service.storage import Storage

    root = Path(sys.argv[3])
    svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    svc.initialize()
    c = TestClient(create_app(svc))
    H = {"X-Tenant-Id": "durable"}
    data = bytes(range(256)) * 40
    h = hashlib.sha256(data).hexdigest()
    if sys.argv[4] == "first":
        c.post("/v1/tenants/durable", json={"capacity_bytes": 100000, "now": 0})
        c.post("/v1/uploads", json={"total_bytes": len(data), "sha256": h, "deadline": 10000,
                                    "now": 0, "upload_id": "restart"}, headers=H)
        r = c.put("/v1/uploads/restart/segments?start=0&end=6000&now=1", content=data[:6000], headers=H)
        assert r.status_code == 200, r.text
        print("ACKED-SEGMENT")
        sys.stdout.flush()
        # Die abruptly: acknowledged segment and reservation must survive.
        import os, signal
        os.kill(os.getpid(), signal.SIGKILL)
    else:
        status = c.get("/v1/uploads/restart", headers=H).json()
        assert status["coverage"] == [{"start": 0, "end": 6000}], status
        tenant = c.get("/v1/tenants/durable").json()
        assert tenant["reserved_bytes"] == len(data), tenant
        r = c.put(f"/v1/uploads/restart/segments?start=6000&end={len(data)}&now=2",
                  content=data[6000:], headers=H)
        assert r.status_code == 200, r.text
        done = c.post("/v1/uploads/restart/complete", json={"now": 3}, headers=H)
        assert done.status_code == 200, done.text
        fid = done.json()["file_id"]
        dl = c.get(f"/v1/files/{fid}/content", headers=H)
        assert dl.content == data
        print("RESUMED-AND-COMPLETED")
    """
)


def test_crash_restart_preserves_acked_segments_and_completion(tmp_path):
    root = tmp_path / "restart-data"
    child = tmp_path / "child.py"
    child.write_text(RESTART_CHILD)
    pkg = str(Path(__file__).resolve().parents[1])
    libs = str(Path(__file__).resolve().parents[1] / ".pylibs")

    first = subprocess.run(
        [sys.executable, "-I", str(child), libs, pkg, str(root), "first"],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert "ACKED-SEGMENT" in first.stdout, first.stderr
    assert first.returncode == -signal.SIGKILL or first.returncode != 0

    second = subprocess.run(
        [sys.executable, "-I", str(child), libs, pkg, str(root), "second"],
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert second.returncode == 0, second.stderr
    assert "RESUMED-AND-COMPLETED" in second.stdout


def test_cleanup_recovers_leftover_temp_and_upload_dirs(client, service):
    make_tenant(client)
    data = b"t" * 10
    start(client, data, upload_id="pending-upload")
    # Simulate crash residue: an orphan temp file and a stale upload dir.
    orphan_dir = service.storage.uploads_dir / "stale-upload"
    orphan_dir.mkdir(parents=True)
    (orphan_dir / "data.bin").write_bytes(b"leftovers")
    tmp = service.storage.files_dir / "zz" / "deadbeef.tmp"
    tmp.parent.mkdir(parents=True, exist_ok=True)
    tmp.write_bytes(b"partial")

    first = client.post("/v1/maintenance/cleanup").json()
    assert first["removed_upload_dirs"] == 1
    assert first["removed_temp_files"] == 1
    assert not orphan_dir.exists() and not tmp.exists()
    # Pending upload dir survives; repeated cleanup is a no-op.
    assert service.storage.upload_dir("pending-upload").exists()
    second = client.post("/v1/maintenance/cleanup").json()
    assert second["removed_upload_dirs"] == 0
