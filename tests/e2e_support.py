"""Helpers for process-level regression tests.

Both services are launched as real ``uvicorn`` subprocesses with their own
SQLite file and data directory under a pytest ``tmp_path``.  Tests therefore
exercise the actual HTTP stack, the background syncer task, process restarts
(SIGTERM followed by a fresh start), and real disk bytes - no in-process
mocking of the network or persistence layer.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import time
from pathlib import Path

import httpx

ROOT = Path(__file__).resolve().parents[1]
LIBS = str(ROOT / ".pylibs")
PKG = str(ROOT)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return sock.getsockname()[1]


class ServerHandle:
    def __init__(self, name: str, root: Path, port: int, env: dict[str, str] | None = None):
        self.name = name
        self.root = root
        self.port = port
        self._env = env or {}
        self.proc: subprocess.Popen | None = None

    def start(self) -> "ServerHandle":
        # A tiny launcher keeps the "-I style" isolation: it inserts only the
        # explicit project and dependency paths before importing uvicorn, so
        # the current working directory / user site-packages cannot shadow
        # modules (a planted json.py next to the data root would not load).
        launcher = ROOT / "tests" / "_run_uvicorn.py"
        env = dict(os.environ)
        env["PYTHONSAFEPATH"] = "1"
        env["SERVER_LIBS"] = LIBS
        env["SERVER_PKG"] = PKG
        env.update(self._env)
        self.proc = subprocess.Popen(
            [
                sys.executable,
                "-I",
                str(launcher),
                f"{self.name}.api:create_app",
                "--factory",
                "--host",
                "127.0.0.1",
                "--port",
                str(self.port),
            ],
            cwd=PKG,
            env=env,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True,
        )
        self.wait_ready()
        return self

    def wait_ready(self, timeout: float = 30.0) -> None:
        deadline = time.monotonic() + timeout
        last_error = ""
        while time.monotonic() < deadline:
            if self.proc and self.proc.poll() is not None:
                output = self.proc.stdout.read() if self.proc.stdout else ""
                raise RuntimeError(f"{self.name} exited early:\n{output}")
            try:
                r = httpx.get(f"http://127.0.0.1:{self.port}/healthz", timeout=1.0)
                if r.status_code == 200:
                    return
            except httpx.HTTPError as exc:  # still starting
                last_error = str(exc)
            time.sleep(0.1)
        raise RuntimeError(f"{self.name} did not become ready: {last_error}")

    def stop(self) -> str:
        if self.proc is None:
            return ""
        self.proc.terminate()
        try:
            out, _ = self.proc.communicate(timeout=20)
        except subprocess.TimeoutExpired:
            self.proc.kill()
            out, _ = self.proc.communicate(timeout=10)
        self.proc = None
        return out or ""

    def restart(self) -> "ServerHandle":
        self.stop()
        return self.start()

    @property
    def base_url(self) -> str:
        return f"http://127.0.0.1:{self.port}"


def start_pair(tmp_path: Path, *, partner_env: dict[str, str] | None = None):
    """Start one platform process and one partner process."""
    platform_root = tmp_path / "platform-data"
    partner_root = tmp_path / "partner-data"
    platform_root.mkdir(parents=True, exist_ok=True)
    partner_root.mkdir(parents=True, exist_ok=True)
    platform_port = free_port()
    partner_port = free_port()

    partner = ServerHandle(
        "partner_service",
        partner_root,
        partner_port,
        env={"PARTNER_ROOT": str(partner_root), **(partner_env or {})},
    ).start()
    platform = ServerHandle(
        "attachment_service",
        platform_root,
        platform_port,
        env={"ATTACHMENT_ROOT": str(platform_root)},
    ).start()
    return platform, partner


# ---------------------------------------------------------------------------
# Editor-side convenience flow on the platform
# ---------------------------------------------------------------------------
def make_tenant(client: httpx.Client, tenant: str = "acme", capacity: int = 10_000_000) -> None:
    r = client.post(f"/v1/tenants/{tenant}", json={"capacity_bytes": capacity, "now": 0})
    assert r.status_code in (200, 201), r.text


def upload_file(
    client: httpx.Client,
    data: bytes,
    *,
    tenant: str = "acme",
    upload_id: str,
    now: int = 1,
    deadline: int = 1_000_000,
    filename: str | None = None,
) -> str:
    """Upload one completed file.

    Consumes three strictly increasing simulated timestamps (``now``,
    ``now+1``, ``now+2``); callers must leave room so later operations never
    move the tenant's clock backwards.
    """
    import hashlib

    headers = {"X-Tenant-Id": tenant}
    r = client.post(
        "/v1/uploads",
        json={
            "total_bytes": len(data),
            "sha256": hashlib.sha256(data).hexdigest(),
            "deadline": deadline,
            "now": now,
            "upload_id": upload_id,
            "filename": filename or f"{upload_id}.bin",
        },
        headers=headers,
    )
    assert r.status_code == 201, r.text
    r = client.put(
        f"/v1/uploads/{upload_id}/segments",
        params={"start": 0, "end": len(data), "now": now + 1},
        content=data,
        headers=headers,
    )
    assert r.status_code == 200, r.text
    r = client.post(
        f"/v1/uploads/{upload_id}/complete",
        json={"now": now + 2},
        headers=headers,
    )
    assert r.status_code == 200, r.text
    return r.json()["file_id"]


def create_article_with_attachments(
    client: httpx.Client,
    file_ids: list[str],
    *,
    tenant: str = "acme",
    article_no: str = "art-1",
    title: str = "first title",
    now: int = 10,
) -> int:
    """Create the article (at ``now``) and set its first attachment list."""
    headers = {"X-Tenant-Id": tenant}
    r = client.post(
        f"/v1/articles/{article_no}", json={"title": title, "now": now}, headers=headers
    )
    assert r.status_code in (200, 201), r.text
    r = client.put(
        f"/v1/articles/{article_no}/attachments",
        json={"expected_revision": 1, "file_ids": file_ids, "now": now + 1},
        headers=headers,
    )
    assert r.status_code == 200, r.text
    return int(r.json()["revision"])


def poll_until(condition, timeout: float = 20.0, interval: float = 0.2):
    deadline = time.monotonic() + timeout
    last: Exception | None = None
    while time.monotonic() < deadline:
        try:
            value = condition()
            if value:
                return value
        except AssertionError as exc:
            last = exc
        except httpx.HTTPError as exc:
            last = exc
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s; last error: {last!r}")
