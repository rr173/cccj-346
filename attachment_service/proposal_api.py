"""HTTP API for revision proposals.

Mounted by the attachment-service application under ``/v1``.  The proposal
service shares the attachment service's SQLite file and storage; every route
runs the same single-write-transaction state machine as the article APIs.

Request numbers (``request_id`` in the body) give tenant-scoped idempotency
for create/merge/abandon: re-sending the same request returns the original
result, while a number already accepted for a different operation or
parameters is rejected.
"""

from __future__ import annotations

import hashlib
import json
from typing import Any

from fastapi import APIRouter, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse, StreamingResponse
from pydantic import BaseModel, Field

from .errors import ServiceError
from .proposal_common import Replay
from .service import json_text

router = APIRouter()

TENANT_HEADER = "X-Tenant-Id"


class ProposalOperation(BaseModel):
    kind: str = Field(pattern="^(replace|remove)$")
    target_file_id: str = Field(min_length=1, max_length=200)
    replacement_file_id: str | None = None


class ProposalCreateBody(BaseModel):
    request_id: str = Field(min_length=1, max_length=200)
    base_revision: int = Field(ge=1)
    title: str | None = None
    change_title: bool = False
    operations: list[ProposalOperation] = Field(default_factory=list)
    append_file_ids: list[str] = Field(default_factory=list)
    now: int = 0


class ProposalActionBody(BaseModel):
    request_id: str = Field(min_length=1, max_length=200)
    now: int = 0


def _tenant(request: Request) -> str:
    value = request.headers.get(TENANT_HEADER)
    if not value:
        raise ServiceError(400, "missing_tenant", f"the {TENANT_HEADER} header is required")
    return value


def _payload_hash(payload: dict[str, Any]) -> str:
    return hashlib.sha256(json_text(payload).encode("utf-8")).hexdigest()


def install_proposal_exception_handlers(app) -> None:
    @app.exception_handler(Replay)
    async def proposal_replay_handler(request: Request, exc: Replay) -> JSONResponse:
        return JSONResponse(
            status_code=exc.status_code,
            content=exc.body,
            headers={"Idempotent-Replayed": "true"},
        )


def install_proposal_routes(app) -> None:
    install_proposal_exception_handlers(app)
    app.include_router(router)


@router.post("/v1/articles/{article_id}/proposals")
async def create_proposal(article_id: str, body: ProposalCreateBody, request: Request):
    tenant = _tenant(request)
    payload = await request.body()
    payload_hash = _payload_hash(json.loads(payload or b"{}"))
    status, out = await run_in_threadpool(
        request.app.state.service.proposals.create_proposal,
        tenant,
        article_id=article_id,
        base_revision=body.base_revision,
        title=body.title,
        change_title=body.change_title,
        operations=[op.model_dump() for op in body.operations],
        append_file_ids=body.append_file_ids,
        request_id=body.request_id,
        now=body.now,
        method=request.method,
        path=request.url.path,
        payload_hash=payload_hash,
    )
    return JSONResponse(status_code=status, content=out)


@router.get("/v1/articles/{article_id}/proposals")
def list_proposals(article_id: str, request: Request):
    tenant = _tenant(request)
    return request.app.state.service.proposals.list_proposals(tenant, article_id)


@router.get("/v1/proposals/{proposal_id}")
def get_proposal(proposal_id: str, request: Request):
    tenant = _tenant(request)
    return request.app.state.service.proposals.get_proposal(tenant, proposal_id)


@router.post("/v1/proposals/{proposal_id}/merge")
async def merge_proposal(proposal_id: str, body: ProposalActionBody, request: Request):
    tenant = _tenant(request)
    payload = await request.body()
    payload_hash = _payload_hash(json.loads(payload or b"{}"))
    status, out = await run_in_threadpool(
        request.app.state.service.proposals.merge_proposal,
        tenant,
        proposal_id,
        request_id=body.request_id,
        now=body.now,
        method=request.method,
        path=request.url.path,
        payload_hash=payload_hash,
    )
    return JSONResponse(status_code=status, content=out)


@router.post("/v1/proposals/{proposal_id}/abandon")
async def abandon_proposal(proposal_id: str, body: ProposalActionBody, request: Request):
    tenant = _tenant(request)
    payload = await request.body()
    payload_hash = _payload_hash(json.loads(payload or b"{}"))
    status, out = await run_in_threadpool(
        request.app.state.service.proposals.abandon_proposal,
        tenant,
        proposal_id,
        request_id=body.request_id,
        now=body.now,
        method=request.method,
        path=request.url.path,
        payload_hash=payload_hash,
    )
    return JSONResponse(status_code=status, content=out)


@router.get("/v1/proposals/{proposal_id}/files/{file_id}/content")
def download_preview_file(proposal_id: str, file_id: str, request: Request):
    tenant = _tenant(request)
    handle = request.app.state.service.proposals.open_preview_download(
        tenant, proposal_id, file_id
    )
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
