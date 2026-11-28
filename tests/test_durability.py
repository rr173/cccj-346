"""Durability: completed uploads, article revisions and cleanup survive kills."""

from __future__ import annotations

import hashlib
import signal
import subprocess
import sys
import textwrap
from pathlib import Path

from test_uploads import RESTART_CHILD

PKG = str(Path(__file__).resolve().parents[1])
LIBS = str(Path(__file__).resolve().parents[1] / ".pylibs")


DURABLE_CHILD = textwrap.dedent(
    """
    import hashlib, json, os, signal, sys
    from pathlib import Path
    sys.path[:0] = [sys.argv[1], sys.argv[2]]
    from fastapi.testclient import TestClient
    from attachment_service.api import create_app
    from attachment_service.db import Database
    from attachment_service.service import AttachmentService
    from attachment_service.storage import Storage

    root = Path(sys.argv[3])
    phase = sys.argv[4]
    svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    svc.initialize()
    c = TestClient(create_app(svc))
    H = {"X-Tenant-Id": "durable"}
    payloads = {name: (name.encode() * 500) for name in ("first", "second", "third")}
    digests = {name: hashlib.sha256(d).hexdigest() for name, d in payloads.items()}

    if phase == "setup":
        c.post("/v1/tenants/durable", json={"capacity_bytes": 100000, "now": 0})
        file_ids = []
        clock = 0
        for name, data in payloads.items():
            c.post("/v1/uploads", json={"total_bytes": len(data), "sha256": digests[name],
                                       "deadline": 10000, "now": clock, "upload_id": name,
                                       "filename": name + ".bin"}, headers=H)
            clock += 1
            r = c.put(f"/v1/uploads/{name}/segments?start=0&end={len(data)}&now={clock}",
                      content=data, headers=H)
            assert r.status_code == 200, r.text
            clock += 1
            done = c.post(f"/v1/uploads/{name}/complete", json={"now": clock}, headers=H)
            assert done.status_code == 200, done.text
            clock += 1
            file_ids.append(done.json()["file_id"])
        c.post("/v1/articles/art", json={"title": "T", "now": clock}, headers=H)
        clock += 1
        r = c.put("/v1/articles/art/attachments",
                  json={"expected_revision": 1, "file_ids": file_ids[:2], "now": clock}, headers=H)
        assert r.status_code == 200, r.text
        # Mark third for cleanup but leave it uncollected across the crash.
        clock += 1
        assert c.post(f"/v1/files/{file_ids[2]}/pending-cleanup", json={"now": clock},
                      headers=H).status_code == 200
        json.dump({"file_ids": file_ids}, open(root / "expect.json", "w"))
        print("SETUP-OK")
        sys.stdout.flush()
        os.kill(os.getpid(), signal.SIGKILL)
    else:
        expect = json.load(open(root / "expect.json"))
        ids = expect["file_ids"]
        tenant = c.get("/v1/tenants/durable", headers=H).json()
        assert tenant["used_bytes"] == sum(len(d) for d in payloads.values()), tenant
        assert tenant["reserved_bytes"] == 0, tenant
        article = c.get("/v1/articles/art", headers=H).json()
        assert article["revision"] == 2, article
        assert [f["file_id"] for f in article["attachments"]] == ids[:2], article
        for fid, name in zip(ids[:2], ("first", "second")):
            r = c.get(f"/v1/files/{fid}/content", headers=H)
            assert r.status_code == 200 and r.content == payloads[name]
        # Pending-cleanup state also survived; cleanup can now delete it.
        assert c.get(f"/v1/files/{ids[2]}/content", headers=H).status_code == 410
        result = c.post("/v1/maintenance/cleanup").json()
        assert result["deleted_files"] == 1, result
        tenant = c.get("/v1/tenants/durable", headers=H).json()
        assert tenant["used_bytes"] == sum(len(d) for n, d in payloads.items() if n != "third")
        print("DURABLE-OK")
    """
)


def run_child(tmp_path: Path, script: str, phase: str, stdin_data: str | None = None):
    child = tmp_path / f"child-{phase}.py"
    child.write_text(script)
    return subprocess.run(
        [sys.executable, "-I", str(child), LIBS, PKG, str(tmp_path / "data"), phase],
        capture_output=True,
        text=True,
        timeout=180,
    )


def test_completed_files_articles_and_cleanup_survive_sigkill(tmp_path):
    setup = run_child(tmp_path, DURABLE_CHILD, "setup")
    assert "SETUP-OK" in setup.stdout, setup.stderr
    assert setup.returncode != 0  # killed

    verify = run_child(tmp_path, DURABLE_CHILD, "verify")
    assert verify.returncode == 0, verify.stderr
    assert "DURABLE-OK" in verify.stdout


def test_orphan_link_and_leftover_dir_are_repaired_on_restart(tmp_path):
    """A link created just before a rolled-back completion is an orphan.

    The upload remains pending with its data intact; restart removes the stray
    link and leftover directory, and a retried completion succeeds.
    """
    import hashlib
    import os

    from attachment_service.db import Database
    from attachment_service.service import AttachmentService
    from attachment_service.storage import Storage

    root = tmp_path / "orphans"
    svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    svc.initialize()
    svc.create_tenant("t", 1000, 0)
    data = b"orphan-scenario" * 20
    svc.start_upload(
        "t",
        total_bytes=len(data),
        sha256=hashlib.sha256(data).hexdigest(),
        deadline=100,
        now=0,
        upload_id="u",
    )
    svc.put_segment("t", "u", start=0, end=len(data), payload=data, now=1)

    # Simulate the pre-commit publish with no DB row, plus a stray temp file.
    orphan_id = "ab" + "0" * 30
    svc.storage.publish_upload("u", orphan_id)
    assert svc.storage.file_path(orphan_id).exists()
    tmp = svc.storage.files_dir / "cd" / "cddead.tmp"
    tmp.parent.mkdir(parents=True, exist_ok=True)
    tmp.write_bytes(b"partial")

    restarted = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    report = restarted.recover()
    assert report["removed_orphans"] == 2, report
    assert not restarted.storage.file_path(orphan_id).exists()
    assert not tmp.exists()
    # Upload still pending and completable.
    status = restarted.get_upload("t", "u")
    assert status["state"] == "pending" and status["complete"] is True
    st, body = restarted.complete_upload("t", "u", now=2)
    assert st == 200
    assert restarted.storage.file_path(body["file_id"]).read_bytes() == data


def test_start_upload_retry_after_crash_does_not_double_reserve(tmp_path):
    """A client may resend a start request whose response it never saw."""
    script = textwrap.dedent(
        """
        import hashlib, json, os, signal, sys
        from pathlib import Path
        sys.path[:0] = [sys.argv[1], sys.argv[2]]
        from fastapi.testclient import TestClient
        from attachment_service.api import create_app
        from attachment_service.db import Database
        from attachment_service.service import AttachmentService
        from attachment_service.storage import Storage

        root = Path(sys.argv[3])
        phase = sys.argv[4]
        svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
        svc.initialize()
        c = TestClient(create_app(svc))
        H = {"X-Tenant-Id": "t"}
        data = b"retry-payload" * 100
        body = {"total_bytes": len(data), "sha256": hashlib.sha256(data).hexdigest(),
                "deadline": 9000, "now": 0, "upload_id": "fixed-id"}
        if phase == "setup":
            c.post("/v1/tenants/t", json={"capacity_bytes": 5000, "now": 0})
            r = c.post("/v1/uploads", json=body, headers=H)
            assert r.status_code == 201, r.text
            print("STARTED")
            sys.stdout.flush()
            os.kill(os.getpid(), signal.SIGKILL)
        else:
            r = c.post("/v1/uploads", json=body, headers=H)
            assert r.status_code == 200, r.text
            tenant = c.get("/v1/tenants/t").json()
            assert tenant["reserved_bytes"] == len(data), tenant
            print("NO-DOUBLE-RESERVE")
        """
    )
    first = run_child(tmp_path, script, "setup")
    assert "STARTED" in first.stdout, first.stderr
    second = run_child(tmp_path, script, "verify")
    assert second.returncode == 0, second.stderr
    assert "NO-DOUBLE-RESERVE" in second.stdout
