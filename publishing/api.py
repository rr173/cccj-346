"""FastAPI router exposing the externalization workflow.

Mounted by the attachment service application under ``/v1/publishing`` and
``/v1/partners``.  All editor operations are synchronous local transactions
(accept/reject), so they remain available while the background syncer waits
on unreachable partners.
"""

from __future__ import annotations

import json
import os
from pathlib import Path
from typing import Any

from fastapi import APIRouter, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from attachment_service.storage import Storage as AttachmentStorage

from .db import PublishingDatabase
from .service import PublishingService, _Replay
from .storage import OutboxStorage
from .syncer import OutboxSyncer

router = APIRouter()


class PartnerBody(BaseModel):
    base_url: str


class PublishBody(BaseModel):
    request_id: str = Field(min_length=1, max_length=200)
    tenant_id: str = Field(min_length=1, max_length=200)
    article_no: str = Field(min_length=1, max_length=200)
    expected_revision: int = Field(ge=1)
    partner_id: str = Field(min_length=1, max_length=200)


class WithdrawBody(BaseModel):
    request_id: str = Field(min_length=1, max_length=200)
    tenant_id: str = Field(min_length=1, max_length=200)
    article_no: str = Field(min_length=1, max_length=200)
    partner_id: str = Field(min_length=1, max_length=200)


def build_publishing_service(attachment_root: Path) -> PublishingService:
    attachment_root = Path(attachment_root)
    db = PublishingDatabase(attachment_root / "db.sqlite3")
    storage = OutboxStorage(attachment_root)
    attachment_storage = AttachmentStorage(attachment_root)
    service = PublishingService(
        attachment_db=db,  # same SQLite file; schema owned separately
        publishing_db=db,
        storage=storage,
        attachment_storage=attachment_storage,
    )
    service.initialize()
    return service


def install_publishing(app, attachment_service, *, enable_syncer: bool = True) -> PublishingService:
    """Wire the workflow into an existing attachment-service FastAPI app.

    Only constructs the service (and, optionally, the syncer).  Starting and
    stopping the syncer is the application lifespan's responsibility so the
    event loop is guaranteed to exist.
    """
    root = Path(attachment_service.storage.root)
    service = build_publishing_service(root)
    app.state.publishing = service

    seed_path = os.environ.get("PARTNER_SEED_FILE")
    if seed_path:
        with open(seed_path, "r", encoding="utf-8") as fh:
            service.load_partner_seed(json.load(fh))

    if enable_syncer:
        syncer = OutboxSyncer(
            service.db,
            service.storage,
            poll_interval=float(os.environ.get("PUBLISHING_POLL_INTERVAL", "0.5")),
            request_timeout=float(os.environ.get("PUBLISHING_TIMEOUT", "30")),
            max_concurrency=int(os.environ.get("PUBLISHING_CONCURRENCY", "4")),
            fault_header=os.environ.get("PUBLISHING_FAULT_HEADER"),
        )
        app.state.syncer = syncer
    return service


def _svc(request: Request) -> PublishingService:
    return request.app.state.publishing


@router.post("/v1/partners/{partner_id}")
def register_partner(partner_id: str, body: PartnerBody, request: Request) -> JSONResponse:
    status, out = _svc(request).register_partner(partner_id, body.base_url)
    return JSONResponse(status_code=status, content=out)


@router.get("/v1/partners")
def list_partners(request: Request) -> dict[str, Any]:
    return _svc(request).list_partners()


@router.post("/v1/publishing/publishes")
def publish(body: PublishBody, request: Request) -> JSONResponse:
    try:
        status, out = _svc(request).publish(
            request_id=body.request_id,
            tenant_id=body.tenant_id,
            article_no=body.article_no,
            expected_revision=body.expected_revision,
            partner_id=body.partner_id,
        )
    except _Replay as exc:
        return JSONResponse(
            status_code=exc.status_code,
            content=exc.body,
            headers={"Idempotent-Replayed": "true"},
        )
    return JSONResponse(status_code=status, content=out)


@router.post("/v1/publishing/withdrawals")
def withdraw(body: WithdrawBody, request: Request) -> JSONResponse:
    try:
        status, out = _svc(request).withdraw(
            request_id=body.request_id,
            tenant_id=body.tenant_id,
            article_no=body.article_no,
            partner_id=body.partner_id,
        )
    except _Replay as exc:
        return JSONResponse(
            status_code=exc.status_code,
            content=exc.body,
            headers={"Idempotent-Replayed": "true"},
        )
    return JSONResponse(status_code=status, content=out)


@router.get("/v1/publishing/requests/{request_id}")
def get_request(request_id: str, request: Request) -> dict[str, Any]:
    return _svc(request).get_request(request_id)


@router.get("/v1/publishing/outbox")
def list_outbox(
    request: Request, tenant_id: str, article_no: str | None = None
) -> dict[str, Any]:
    return _svc(request).list_outbox(tenant_id, article_no)


@router.post("/v1/publishing/gc")
def publishing_gc(request: Request) -> dict[str, Any]:
    return _svc(request).gc()
