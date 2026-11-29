"""FastAPI application exposing the attachment service.

Run with::

    python -m attachment_service --root ./data --host 127.0.0.1 --port 8000
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

from fastapi import FastAPI, Query, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .db import Database
from .errors import ServiceError
from .service import AttachmentService, Idempotency, Replay, make_idempotency
from .storage import Storage

TENANT_HEADER = "X-Tenant-Id"
IDEM_HEADER = "Idempotency-Key"


class TenantCreate(BaseModel):
    capacity_bytes: int = Field(ge=0)
    now: int = 0


class UploadStart(BaseModel):
    total_bytes: int = Field(ge=0)
    sha256: str
    deadline: int
    now: int = 0
    upload_id: str | None = None
    filename: str | None = None
    content_type: str | None = None


class NowBody(BaseModel):
    now: int


class ArticleCreate(BaseModel):
    title: str | None = None
    now: int = 0


class AttachmentsReplace(BaseModel):
    expected_revision: int = Field(ge=1)
    file_ids: list[str]
    now: int = 0


class CleanupBody(BaseModel):
    now: int | None = None


def _service_from_env() -> AttachmentService:
    root = Path(os.environ.get("ATTACHMENT_ROOT", "./attachment-data"))
    db = Database(root / "db.sqlite3")
    storage = Storage(root)
    service = AttachmentService(db, storage)
    service.initialize()
    return service


def create_app(service: AttachmentService | None = None) -> FastAPI:
    @asynccontextmanager
    async def lifespan(app: FastAPI):
        if getattr(app.state, "service", None) is None:
            app.state.service = _service_from_env()
        # The externalization workflow shares the attachment service's data
        # root and SQLite file but owns its own tables and background syncer.
        if getattr(app.state, "publishing", None) is None:
            from publishing.api import install_publishing

            enable_syncer = os.environ.get("ATTACHMENT_SYNC_ENABLED", "1") != "0"
            install_publishing(
                app, app.state.service, enable_syncer=enable_syncer
            )
        # Royalty settlement shares the same SQLite file but owns its tables;
        # it is independent of the syncer and needs no bank connection.
        if getattr(app.state, "remuneration", None) is None:
            from remuneration.api import install_remuneration

            install_remuneration(app, app.state.service)
        syncer = getattr(app.state, "syncer", None)
        if syncer is not None:
            syncer.start()
        try:
            yield
        finally:
            if syncer is not None:
                await syncer.stop()

    app = FastAPI(title="Attachment Service", version="1.0.0", lifespan=lifespan)
    app.state.service = service

    from publishing.api import router as publishing_router
    from remuneration.api import router as remuneration_router

    app.include_router(publishing_router)
    app.include_router(remuneration_router)

    from .proposal_api import install_proposal_routes

    install_proposal_routes(app)

    def svc(request: Request) -> AttachmentService:
        return request.app.state.service

    def tenant_id(value: str | None) -> str:
        if not value:
            raise ServiceError(400, "missing_tenant", f"the {TENANT_HEADER} header is required")
        return value

    def idem(
        request: Request,
        scope: str,
        payload: Any,
        *,
        header_key: str | None = None,
    ) -> Idempotency | None:
        key = header_key or request.headers.get(IDEM_HEADER)
        return make_idempotency(scope, key, request.method, request.url.path, payload)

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

    # --- tenants ---------------------------------------------------------
    @app.post("/v1/tenants/{tenant_id}")
    def create_tenant(tenant_id: str, body: TenantCreate, request: Request) -> JSONResponse:
        status, payload = svc(request).create_tenant(tenant_id, body.capacity_bytes, body.now)
        return JSONResponse(status_code=status, content=payload)

    @app.get("/v1/tenants/{tenant_id}")
    def get_tenant(tenant_id: str, request: Request) -> dict[str, Any]:
        return svc(request).get_tenant(tenant_id)

    # --- uploads ---------------------------------------------------------
    @app.post("/v1/uploads")
    async def start_upload(body: UploadStart, request: Request) -> JSONResponse:
        raw = await request.body()
        payload = json.loads(raw or b"{}")
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        status, out = await run_in_threadpool(
            svc(request).start_upload,
            tenant,
            total_bytes=body.total_bytes,
            sha256=body.sha256,
            deadline=body.deadline,
            now=body.now,
            upload_id=body.upload_id,
            filename=body.filename,
            content_type=body.content_type,
            idem=idem(request, f"{tenant}:upload:start", payload),
        )
        return JSONResponse(status_code=status, content=out)

    @app.get("/v1/uploads/{upload_id}")
    def get_upload(
        upload_id: str,
        request: Request,
        now: int | None = Query(default=None),
    ) -> dict[str, Any]:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        return svc(request).get_upload(tenant, upload_id, now)

    @app.put("/v1/uploads/{upload_id}/segments")
    async def put_segment(
        upload_id: str,
        request: Request,
        start: int = Query(...),
        end: int = Query(...),
        now: int | None = Query(default=None),
    ) -> JSONResponse:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        if now is None:
            raise ServiceError(400, "missing_now", "the now query parameter is required")
        payload = await request.body()
        payload_hash = hashlib.sha256(payload).hexdigest()
        status, out = await run_in_threadpool(
            svc(request).put_segment,
            tenant,
            upload_id,
            start=start,
            end=end,
            payload=payload,
            now=now,
            idem=idem(
                request,
                f"{tenant}:upload:{upload_id}:segment",
                {"start": start, "end": end, "payload_sha256": payload_hash},
            ),
        )
        return JSONResponse(status_code=status, content=out)

    @app.post("/v1/uploads/{upload_id}/complete")
    def complete_upload(upload_id: str, body: NowBody, request: Request) -> JSONResponse:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        status, out = svc(request).complete_upload(
            tenant,
            upload_id,
            now=body.now,
            idem=idem(request, f"{tenant}:upload:{upload_id}:complete", {}),
        )
        return JSONResponse(status_code=status, content=out)

    @app.post("/v1/uploads/{upload_id}/cancel")
    def cancel_upload(upload_id: str, body: NowBody, request: Request) -> JSONResponse:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        status, out = svc(request).cancel_upload(
            tenant,
            upload_id,
            now=body.now,
            idem=idem(request, f"{tenant}:upload:{upload_id}:cancel", {}),
        )
        return JSONResponse(status_code=status, content=out)

    # --- files -----------------------------------------------------------
    @app.get("/v1/files/{file_id}")
    def get_file(file_id: str, request: Request) -> dict[str, Any]:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        return svc(request).get_file(tenant, file_id)

    @app.get("/v1/files/{file_id}/content")
    def download_file(file_id: str, request: Request) -> StreamingResponse:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        # ``open_download`` re-checks the file state under a read transaction and
        # opens the descriptor before releasing it.  On POSIX an open descriptor
        # remains readable even if cleanup unlinks the path afterwards, so a
        # download that started on a completed file always yields whole bytes;
        # a file already pending cleanup fails before any bytes are sent.
        handle = svc(request).open_download(tenant, file_id)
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

    @app.post("/v1/files/{file_id}/pending-cleanup")
    def mark_pending_cleanup(file_id: str, body: NowBody, request: Request) -> JSONResponse:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        status, out = svc(request).mark_file_pending_cleanup(
            tenant,
            file_id,
            now=body.now,
            idem=idem(request, f"{tenant}:file:{file_id}:pending-cleanup", {}),
        )
        return JSONResponse(status_code=status, content=out)

    # --- articles --------------------------------------------------------
    @app.post("/v1/articles/{article_id}")
    def create_article(article_id: str, body: ArticleCreate, request: Request) -> JSONResponse:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        status, out = svc(request).create_article(
            tenant,
            article_id=article_id,
            title=body.title,
            now=body.now,
            idem=idem(request, f"{tenant}:article:{article_id}:create", {"title": body.title}),
        )
        return JSONResponse(status_code=status, content=out)

    @app.get("/v1/articles/{article_id}")
    def get_article(article_id: str, request: Request) -> dict[str, Any]:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        return svc(request).get_article(tenant, article_id)

    @app.delete("/v1/articles/{article_id}")
    def delete_article(
        article_id: str,
        request: Request,
        expected_revision: int | None = Query(default=None),
        now: int = Query(...),
    ) -> JSONResponse:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        status, out = svc(request).delete_article(
            tenant,
            article_id,
            expected_revision=expected_revision,
            now=now,
            idem=idem(
                request,
                f"{tenant}:article:{article_id}:delete",
                {"expected_revision": expected_revision},
            ),
        )
        return JSONResponse(status_code=status, content=out)

    @app.put("/v1/articles/{article_id}/attachments")
    def replace_attachments(
        article_id: str, body: AttachmentsReplace, request: Request
    ) -> JSONResponse:
        tenant = tenant_id(request.headers.get(TENANT_HEADER))
        status, out = svc(request).replace_article_attachments(
            tenant,
            article_id,
            expected_revision=body.expected_revision,
            file_ids=body.file_ids,
            now=body.now,
            idem=idem(
                request,
                f"{tenant}:article:{article_id}:attachments",
                {"expected_revision": body.expected_revision, "file_ids": body.file_ids},
            ),
        )
        return JSONResponse(status_code=status, content=out)

    # --- maintenance -----------------------------------------------------
    @app.post("/v1/maintenance/cleanup")
    def cleanup(request: Request, body: CleanupBody | None = None) -> dict[str, Any]:
        return svc(request).cleanup(None if body is None else body.now)

    @app.get("/healthz")
    def healthz() -> dict[str, str]:
        return {"status": "ok"}

    return app


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(description="Attachment service")
    parser.add_argument("--root", default=os.environ.get("ATTACHMENT_ROOT", "./attachment-data"))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, default=8000)
    parser.add_argument("--reload", action="store_true")
    args = parser.parse_args(argv)

    os.environ["ATTACHMENT_ROOT"] = args.root
    import uvicorn

    uvicorn.run(
        "attachment_service.api:create_app",
        factory=True,
        host=args.host,
        port=args.port,
        reload=args.reload,
    )


if __name__ == "__main__":
    main()
