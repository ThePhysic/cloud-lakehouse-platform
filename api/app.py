"""Read-only HTTP access to pinned, validated analytical releases."""

from __future__ import annotations

import hmac
import json
import logging
import os
from datetime import date, datetime, timezone
from pathlib import Path
from typing import Annotated, Generic, TypeVar

from fastapi import Depends, FastAPI, HTTPException, Query, Request
from fastapi.responses import JSONResponse
from fastapi.security import HTTPAuthorizationCredentials, HTTPBearer
from pydantic import BaseModel, field_validator

from api.releases import Release, Unavailable

logger = logging.getLogger("p7.serving")
bearer = HTTPBearer(auto_error=False)
Access = Annotated[HTTPAuthorizationCredentials | None, Depends(bearer)]
Limit = Annotated[int, Query(ge=1, le=500)]
Offset = Annotated[int, Query(ge=0, le=1000000)]
T = TypeVar("T")


class ShipmentTotals(BaseModel):
    shipment_count: int
    completed: int
    on_time: int


class Receivable(BaseModel):
    invoice_id: str
    customer_id: str
    currency: str
    issued_at: datetime
    due_at: datetime
    issued_cents: int
    adjustment_cents: int
    allocated_cents: int
    outstanding_cents: int
    age_bucket: str

    @field_validator("issued_at", "due_at")
    @classmethod
    def utc_instant(cls, value: datetime) -> datetime:
        # Warehouse TIMESTAMP columns store UTC without a serialized offset.
        return (
            value.replace(tzinfo=timezone.utc)
            if value.tzinfo is None
            else value.astimezone(timezone.utc)
        )


class Contribution(BaseModel):
    invoice_id: str
    event_id: str
    entity_type: str
    entity_id: str
    entity_version: int


class MembershipMonth(BaseModel):
    month_end: date
    location_id: str
    opening_active: int
    new_memberships: int
    cancellations: int
    retained: int
    active_memberships: int
    mrr_cents: int


class LocationDay(BaseModel):
    visit_day: date
    location_id: str
    visits: int
    daily_capacity: int


class Page(BaseModel, Generic[T]):
    release_id: str
    published_at: datetime
    as_of: date
    rows: list[T]
    next_offset: int | None


ACCESS = {
    "shipments": {"analyst", "finance"},
    "receivables": {"finance"},
    "receivable_lineage": {"finance"},
    "membership_monthly": {"analyst"},
    "location_utilization": {"analyst"},
}


def create_app(state: Path, credentials: dict[str, str], freshness_hours: int = 24) -> FastAPI:
    if any(
        len(token) < 24 or role not in {"analyst", "finance", "operator"}
        for token, role in credentials.items()
    ):
        raise ValueError("Use distinct long tokens with analyst, finance or operator roles")
    if freshness_hours <= 0:
        raise ValueError("Freshness budget must be positive")
    app = FastAPI(title="P7 governed analytical products", version="1.0")

    @app.exception_handler(Unavailable)
    async def unavailable(_request: Request, exc: Unavailable):
        return JSONResponse(status_code=503, content={"detail": str(exc)})

    def role(auth: Access) -> str:
        if auth:
            for token, grant in credentials.items():
                if hmac.compare_digest(token.encode(), auth.credentials.encode()):
                    return grant
        raise HTTPException(
            401, "Valid bearer token required", headers={"WWW-Authenticate": "Bearer"}
        )

    def read(name, grant, limit, offset, expected_release=None, **filters):
        if grant not in ACCESS[name]:
            raise HTTPException(403, "Role lacks access to this product")
        release = Release.current(state)
        if expected_release is not None and expected_release != release.manifest["release_id"]:
            raise HTTPException(
                409, "Publication changed. Restart pagination at the current release."
            )
        try:
            rows, next_offset = release.page(
                name, offset, limit, {k: v for k, v in filters.items() if v is not None}
            )
        except TimeoutError as exc:
            raise HTTPException(504, str(exc)) from exc
        logger.info(
            "analytical_read product=%s release=%s rows=%d",
            name,
            release.manifest["release_id"],
            len(rows),
        )
        return dict(
            release_id=release.manifest["release_id"],
            as_of=release.manifest["as_of"],
            published_at=release.manifest["published_at"],
            rows=rows,
            next_offset=next_offset,
        )

    @app.get("/v1/operations/delivery-performance", response_model=Page[ShipmentTotals])
    def shipments(grant: str = Depends(role)):
        return read("shipments", grant, 1, 0)

    @app.get("/v1/finance/receivables", response_model=Page[Receivable])
    def receivables(
        limit: Limit = 50,
        offset: Offset = 0,
        customer_id: str | None = None,
        release_id: str | None = None,
        grant: str = Depends(role),
    ):
        return read("receivables", grant, limit, offset, release_id, customer_id=customer_id)

    @app.get("/v1/finance/receivable-lineage", response_model=Page[Contribution])
    @app.get("/v1/finance/receivables/{invoice_id:path}/lineage", response_model=Page[Contribution])
    def lineage(
        invoice_id: str,
        limit: Limit = 100,
        offset: Offset = 0,
        release_id: str | None = None,
        grant: str = Depends(role),
    ):
        return read("receivable_lineage", grant, limit, offset, release_id, invoice_id=invoice_id)

    @app.get("/v1/memberships/monthly", response_model=Page[MembershipMonth])
    def memberships(
        limit: Limit = 50,
        offset: Offset = 0,
        location_id: str | None = None,
        release_id: str | None = None,
        grant: str = Depends(role),
    ):
        return read("membership_monthly", grant, limit, offset, release_id, location_id=location_id)

    @app.get("/v1/locations/utilization", response_model=Page[LocationDay])
    def locations(
        limit: Limit = 50,
        offset: Offset = 0,
        location_id: str | None = None,
        release_id: str | None = None,
        grant: str = Depends(role),
    ):
        return read(
            "location_utilization", grant, limit, offset, release_id, location_id=location_id
        )

    @app.get("/v1/data-products")
    def catalogue(grant: str = Depends(role)):
        manifest = Release.current(state).manifest
        return {
            "release_id": manifest["release_id"],
            "as_of": manifest["as_of"],
            "published_at": manifest["published_at"],
            "products": {
                k: v["rows"] for k, v in manifest["products"].items() if grant in ACCESS.get(k, {})
            },
        }

    @app.get("/v1/operations/health")
    def health(grant: str = Depends(role)):
        if grant != "operator":
            raise HTTPException(403, "Operator role required")
        try:
            attempts = max(
                (state / "attempts").glob("*.json"),
                key=lambda path: path.stat().st_mtime_ns,
                default=None,
            )
            latest = json.loads(attempts.read_text(encoding="utf-8")) if attempts else {}
            if not isinstance(latest, dict):
                raise ValueError("Expected an attempt record")
        except (OSError, ValueError) as exc:
            raise Unavailable("Attempt metadata unreadable") from exc
        diagnostics = {
            "freshness_budget_hours": freshness_hours,
            "latest_attempt": latest.get("status"),
            "failure_classification": latest.get("classification")
            if latest.get("status") == "failed"
            else None,
        }
        try:
            manifest = Release.current(state).manifest
        except Unavailable:
            return JSONResponse(
                status_code=503, content={**diagnostics, "publication_status": "unavailable"}
            )
        published = datetime.fromisoformat(manifest["published_at"])
        age = (datetime.now(timezone.utc) - published).total_seconds()
        return {
            **diagnostics,
            "publication_status": "published",
            "publication_age_seconds": round(age, 3),
            "publication_stale": age > freshness_hours * 3600,
            "business_as_of": manifest["as_of"],
            "release_id": manifest["release_id"],
        }

    return app


def from_environment() -> FastAPI:
    return create_app(
        Path(os.environ["P7_WAREHOUSE_STATE"]), json.loads(os.environ["P7_API_CREDENTIALS"])
    )
