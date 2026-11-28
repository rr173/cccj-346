import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
LIBS = ROOT / ".pylibs"
for entry in (str(LIBS), str(ROOT)):
    if entry not in sys.path:
        sys.path.insert(0, entry)

import pytest  # noqa: E402
from fastapi.testclient import TestClient  # noqa: E402

from attachment_service.api import create_app  # noqa: E402
from attachment_service.db import Database  # noqa: E402
from attachment_service.service import AttachmentService  # noqa: E402
from attachment_service.storage import Storage  # noqa: E402


@pytest.fixture
def root(tmp_path: Path) -> Path:
    return tmp_path / "data"


@pytest.fixture
def service(root: Path) -> AttachmentService:
    svc = AttachmentService(Database(root / "db.sqlite3"), Storage(root))
    svc.initialize()
    return svc


@pytest.fixture
def client(service: AttachmentService) -> TestClient:
    return TestClient(create_app(service))


def tenant_headers(tenant: str = "acme") -> dict[str, str]:
    return {"X-Tenant-Id": tenant}


def make_tenant(client: TestClient, tenant: str = "acme", capacity: int = 1_000_000) -> None:
    r = client.post(f"/v1/tenants/{tenant}", json={"capacity_bytes": capacity, "now": 0})
    assert r.status_code in (200, 201), r.text
