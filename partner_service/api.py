"""FastAPI application for the partner publication inbox.

Run with::

    python -m partner_service --root ./partner-data --host 127.0.0.1 --port 8100
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .db import Database
from .errors import ServiceError
from .service import PartnerService, Replay
from .storage import PartnerStorage

BLOB_SIZE_HEADER = "X-Blob-Size"
BLOB_SHA_HEADER = "X-Blob-SHA256"
REQUEST_ID_HEADER = "X-Request-Id"
FAULT_HEADER = "X-Fault"


class ManifestEntry(BaseModel):
    position: int = Field(ge=0)
    blob_key: str
    filename: str | None = None
    content_type: str | None = None
    size_bytes: int = Field(ge=0)
    sha256: str


class PublishBody(BaseModel):
    request_id: str
    tenant_id: str
    article_no: str
    seq: int = Field(ge=1)
    title: str | None = None
    generation_id: str
    manifest: list[ManifestEntry]


class WithdrawBody(BaseModel):
    request_id: str
    tenant_id: str
    article_no: str
    seq: int = Field(ge=1)


class ReceiptLost(Exception):
    """Raised after a durable commit to simulate a lost response."""


def _service_from_env() -> PartnerService:
    root = Path(os.environ.get("PARTNER_ROOT", "./partner-data"))
    service = PartnerService(Database(root / "db.sqlite3"), PartnerStorage(root))
    service.initialize()
    return service


def create_app(service: PartnerService | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if getattr(app.state, "service", None) is None:
            app.state.service = _service_from_env()
        yield

    app = FastAPI(title="Partner Publication Inbox", version="1.0.0", lifespan=lifespan)
    app.state.service = service

    def svc(request: Request) -> PartnerService:
        return request.app.state.service

    @app.exception_handler(ServiceError)
    async def service_error_handler(request: Request, exc: ServiceError) -> JSONResponse:
        return JSONResponse(status_code=exc.status_code, content=exc.as_dict())

    @app.exception_handler(Replay)
    async def replay_handler(request: Request, exc: Replay) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content=exc.body,
            headers={"Idempotent-Replayed": "true"},
        )

    @app.exception_handler(ReceiptLost)
    async def receipt_lost_handler(request: Request, exc: ReceiptLost) -> JSONResponse:
        # The durable commit already happened; we deliberately answer with a
        # retriable 5xx instead of the success line, modelling a response lost
        # on the network.  The platform retries and hits the idempotency ledger.
        return JSONResponse(
            status_code=503,
            content={"error": {"code": "receipt_lost",
                               "message": "simulated lost response (test hook)"}},
        )

    def maybe_drop(request: Request) -> None:
        # Test hook: the operation has already committed durably, but the
        # network "loses" the response so the platform must retry safely.
        if request.headers.get(FAULT_HEADER) == "drop-response":
            raise ReceiptLost("simulated lost response after durable commit")

    # -- ingress: blob upload (streaming, fixed-size chunks) --------------
    @app.put("/v1/ingress/blobs/{blob_key}")
    async def upload_blob(blob_key: str, request: Request):
        try:
            declared_size = int(request.headers[BLOB_SIZE_HEADER])
        except (KeyError, TypeError, ValueError):
            raise ServiceError(400, "missing_size", f"the {BLOB_SIZE_HEADER} header is required")
        declared_sha = request.headers.get(BLOB_SHA_HEADER, "").lower()
        request_id = request.headers.get(REQUEST_ID_HEADER)
        request_hash = hashlib.sha256(
            json.dumps(
                {"blob_key": blob_key, "size_bytes": declared_size, "sha256": declared_sha},
                sort_keys=True,
            ).encode("utf-8")
        ).hexdigest()

        session = await run_in_threadpool(
            svc(request).begin_blob_ingest, blob_key, declared_size, declared_sha
        )
        if session.already_exists is not None:
            return JSONResponse(status_code=200, content=session.already_exists)

        received = 0
        async for chunk in request.stream():
            if not chunk:
                continue
            received += len(chunk)
            if received > declared_size:
                await run_in_threadpool(session.abort)
                raise ServiceError(
                    422,
                    "blob_length_mismatch",
                    "more bytes received than the declared length",
                    details={"declared_bytes": declared_size, "received_bytes": received},
                )
            await run_in_threadpool(session.write, chunk)

        status, body = await run_in_threadpool(session.commit, request_id, request_hash)
        maybe_drop(request)
        return JSONResponse(status_code=status, content=body)

    # -- ingress: publication / withdrawal --------------------------------
    @app.post("/v1/ingress/publications")
    async def publish(body: PublishBody, request: Request):
        status, out = await run_in_threadpool(
            svc(request).publish,
            tenant_id=body.tenant_id,
            article_no=body.article_no,
            seq=body.seq,
            title=body.title,
            generation_id=body.generation_id,
            manifest=[entry.model_dump() for entry in body.manifest],
            request_id=body.request_id,
        )
        maybe_drop(request)
        return JSONResponse(status_code=status, content=out)

    @app.post("/v1/ingress/withdrawals")
    async def withdraw(body: WithdrawBody, request: Request):
        status, out = await run_in_threadpool(
            svc(request).withdraw,
            tenant_id=body.tenant_id,
            article_no=body.article_no,
            seq=body.seq,
            request_id=body.request_id,
        )
        maybe_drop(request)
        return JSONResponse(status_code=status, content=out)

    # -- reader side -------------------------------------------------------
    @app.get("/v1/tenants/{tenant_id}/articles")
    def list_articles(tenant_id: str, request: Request) -> dict[str, Any]:
        return svc(request).list_articles(tenant_id)

    @app.get("/v1/tenants/{tenant_id}/articles/{article_no}")
    def get_article(tenant_id: str, article_no: str, request: Request) -> dict[str, Any]:
        return svc(request).get_article(tenant_id, article_no)

    @app.get(
        "/v1/tenants/{tenant_id}/articles/{article_no}/generations/"
        "{generation_id}/attachments/{position}/content"
    )
    def download_attachment(
        tenant_id: str, article_no: str, generation_id: str, position: int, request: Request
    ) -> StreamingResponse:
        handle = svc(request).open_attachment(tenant_id, article_no, generation_id, position)
        headers = {
            "Content-Length": str(handle.size_bytes),
            "X-Content-SHA256": handle.sha256,
            "ETag": f'"{handle.sha256}"',
        }
        if handle.filename:
            headers["Content-Disposition"] = f'attachment; filename="{handle.filename}"'

        async def stream():
            try:
                while True:
                    block = handle.fileobj.read(1024 * 1024)
                    if not block:
                        break
                    yield block
            finally:
                handle.fileobj.close()

        return StreamingResponse(
            stream(),
            media_type=handle.content_type or "application/octet-stream",
            headers=headers,
        )

    # -- maintenance / introspection --------------------------------------
    @app.post("/v1/maintenance/gc")
    def gc(request: Request) -> dict[str, Any]:
        return svc(request).gc()

    @app.get("/v1/stats")
    def stats(request: Request) -> dict[str, Any]:
        return svc(request).stats()

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Partner publication inbox service")
    parser.add_argument("--root", default=os.environ.get("PARTNER_ROOT", "./partner-data"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8100)
    args = parser.parse_args(argv)

    os.environ["PARTNER_ROOT"] = args.root
    import uvicorn

    uvicorn.run(
        "partner_service.api:create_app",
        factory=True,
        host=args.host,
        port=args.port,
    )


if __name__ == "__main__":
    main()
