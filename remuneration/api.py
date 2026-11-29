"""FastAPI router exposing royalty settlement (稿酬结算) endpoints.

Mounted by the attachment service application.  Finance writes are strictly
local, durable transactions: no bank connection and no change to the partner
inbox is involved.  Responses are thin wrappers around
:class:`remuneration.service.RemunerationService`; all money is integer cents.
"""

from __future__ import annotations

from pathlib import Path
from typing import Any

from fastapi import APIRouter, Query, Request
from fastapi.responses import JSONResponse
from pydantic import BaseModel, Field

from attachment_service.errors import ServiceError

from .db_access import RemunerationDatabase
from .service import RemunerationService, _Replay

router = APIRouter()


class ShareIn(BaseModel):
    author_no: str
    # Strict integers: money and basis points are never coerced from strings
    # or booleans.
    basis_points: int = Field(strict=True)


class SplitBody(BaseModel):
    tenant_id: str
    request_id: str
    publish_request_id: str
    shares: list[ShareIn]


class RemittanceBody(BaseModel):
    tenant_id: str
    request_id: str
    publish_request_id: str
    amount_cents: int = Field(strict=True)


class RefundBody(BaseModel):
    tenant_id: str
    request_id: str
    remittance_id: str
    amount_cents: int = Field(strict=True)


class PayoutLineIn(BaseModel):
    author_no: str
    amount_cents: int = Field(strict=True)


class PayoutBody(BaseModel):
    tenant_id: str
    request_id: str
    lines: list[PayoutLineIn]


class BankResultBody(BaseModel):
    tenant_id: str
    request_id: str
    line_no: int | None = Field(default=None, strict=True)
    author_no: str | None = None
    outcome: str


def build_remuneration_service(attachment_root: Path) -> RemunerationService:
    db = RemunerationDatabase(Path(attachment_root) / "db.sqlite3")
    service = RemunerationService(db)
    service.initialize()
    return service


def install_remuneration(app, attachment_service) -> RemunerationService:
    """Wire settlement into an existing attachment-service FastAPI app."""
    root = Path(attachment_service.storage.root)
    service = build_remuneration_service(root)
    app.state.remuneration = service
    return service


def _svc(request: Request) -> RemunerationService:
    return request.app.state.remuneration


def _tenant(request: Request, tenant_id: str) -> str:
    """Settlement bodies carry the tenant; a header, if sent, must agree."""
    header = request.headers.get("X-Tenant-Id")
    if header is not None and header != tenant_id:
        raise ServiceError(
            409,
            "tenant_mismatch",
            "X-Tenant-Id does not match the tenant_id in the request body",
            details={"header_tenant_id": header, "body_tenant_id": tenant_id},
        )
    return tenant_id


def _respond(fn, *args, **kwargs) -> JSONResponse:
    try:
        status, body = fn(*args, **kwargs)
    except _Replay as exc:
        return JSONResponse(
            status_code=exc.status_code,
            content=exc.body,
            headers={"Idempotent-Replayed": "true"},
        )
    return JSONResponse(status_code=status, content=body)


@router.post("/v1/remuneration/splits")
def register_split(body: SplitBody, request: Request) -> JSONResponse:
    shares = [s.model_dump() for s in body.shares]
    return _respond(
        _svc(request).register_split,
        tenant_id=_tenant(request, body.tenant_id),
        request_id=body.request_id,
        publish_request_id=body.publish_request_id,
        shares=shares,
    )


@router.get("/v1/remuneration/splits")
def get_split(
    request: Request,
    tenant_id: str = Query(...),
    publish_request_id: str = Query(...),
) -> dict[str, Any]:
    return _svc(request).get_split(tenant_id, publish_request_id)


@router.post("/v1/remuneration/remittances")
def record_remittance(body: RemittanceBody, request: Request) -> JSONResponse:
    return _respond(
        _svc(request).record_remittance,
        tenant_id=_tenant(request, body.tenant_id),
        request_id=body.request_id,
        publish_request_id=body.publish_request_id,
        amount_cents=body.amount_cents,
    )


@router.get("/v1/remuneration/remittances/{remittance_id}")
def get_remittance(
    remittance_id: str, request: Request, tenant_id: str = Query(...)
) -> dict[str, Any]:
    return _svc(request).get_remittance(tenant_id, remittance_id)


@router.post("/v1/remuneration/refunds")
def record_refund(body: RefundBody, request: Request) -> JSONResponse:
    return _respond(
        _svc(request).record_refund,
        tenant_id=_tenant(request, body.tenant_id),
        request_id=body.request_id,
        remittance_id=body.remittance_id,
        amount_cents=body.amount_cents,
    )


@router.post("/v1/remuneration/payouts")
def create_payout(body: PayoutBody, request: Request) -> JSONResponse:
    return _respond(
        _svc(request).create_payout,
        tenant_id=_tenant(request, body.tenant_id),
        request_id=body.request_id,
        lines=[line.model_dump() for line in body.lines],
    )


@router.get("/v1/remuneration/payouts/{payout_id}")
def get_payout(
    payout_id: str, request: Request, tenant_id: str = Query(...)
) -> dict[str, Any]:
    return _svc(request).get_payout(tenant_id, payout_id)


@router.post("/v1/remuneration/payouts/{payout_id}/bank-results")
def record_bank_result(
    payout_id: str, body: BankResultBody, request: Request
) -> JSONResponse:
    return _respond(
        _svc(request).record_bank_result,
        tenant_id=_tenant(request, body.tenant_id),
        request_id=body.request_id,
        payout_id=payout_id,
        line_no=body.line_no,
        author_no=body.author_no,
        outcome=body.outcome,
    )


@router.get("/v1/remuneration/authors")
def list_authors(request: Request, tenant_id: str = Query(...)) -> dict[str, Any]:
    return _svc(request).list_authors(tenant_id)


@router.get("/v1/remuneration/authors/{author_no}")
def get_author(
    author_no: str, request: Request, tenant_id: str = Query(...)
) -> dict[str, Any]:
    return _svc(request).get_author(tenant_id, author_no)
