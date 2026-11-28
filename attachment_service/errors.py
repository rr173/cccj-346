"""Error types shared by the service and HTTP layer."""

from __future__ import annotations

from typing import Any


class ServiceError(Exception):
    """An expected API error.

    ``commit`` is used for operations which advance a tenant's simulated clock
    (and possibly expire an upload) and then reject the request.  In that case
    the transaction must still be committed so the clock advance / expiry is
    durable even though the request fails.
    """

    def __init__(
        self,
        status_code: int,
        code: str,
        message: str,
        *,
        commit: bool = False,
        details: dict[str, Any] | None = None,
    ) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.code = code
        self.message = message
        self.commit = commit
        self.details = details or {}

    def as_dict(self) -> dict[str, Any]:
        body: dict[str, Any] = {"code": self.code, "message": self.message}
        body.update(self.details)
        return {"error": body}

    @property
    def body(self) -> dict[str, Any]:
        return self.as_dict()
