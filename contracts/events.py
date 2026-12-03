"""Versioned business contracts. Monetary fields are integer USD cents and times use UTC."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

MIN_BIGINT = -(1 << 63)
MAX_BIGINT = (1 << 63) - 1
MAX_PAYLOAD_BYTES = 65535
IDENTIFIER_BYTES = {
    "event_id": 256,
    "event_type": 128,
    "source_system": 128,
    "entity_type": 64,
    "entity_id": 256,
    "correlation_id": 256,
}
UTC_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,6})?(?:Z|\+00:00)"
)
ENVELOPE_FIELDS = frozenset(
    (
        "event_id",
        "event_type",
        "source_system",
        "entity_type",
        "entity_id",
        "correlation_id",
        "schema_version",
        "entity_version",
        "event_time",
        "ingested_at",
        "op",
        "payload",
        "provenance",
    )
)

# kind -> required payload fields and portable scalar types; '?' means nullable.
FIELDS = {
    "customer": {"name": "str", "segment": "str"},
    "carrier": {"name": "str"},
    "route": {"origin_state": "str", "destination_state": "str"},
    "shipment": {
        "customer_id": "str",
        "carrier_id": "str",
        "route_id": "str",
        "promised_at": "time",
        "dispatched_at": "time",
        "delivered_at": "time?",
        "status": "str",
        "cost_cents": "int",
    },
    "invoice": {
        "shipment_id": "str",
        "customer_id": "str",
        "issued_at": "time",
        "due_at": "time",
        "amount_cents": "int",
        "currency": "str",
    },
    "payment": {"received_at": "time", "amount_cents": "int", "currency": "str"},
    "allocation": {
        "payment_id": "str",
        "invoice_id": "str",
        "amount_cents": "int",
        "allocated_at": "time",
    },
    "adjustment": {"invoice_id": "str", "amount_cents": "int", "effective_at": "time"},
    "location": {"name": "str", "state_code": "str", "daily_capacity": "int"},
    "plan": {"name": "str", "monthly_price_cents": "int"},
    "member": {"home_location_id": "str"},
    "membership": {
        "member_id": "str",
        "plan_id": "str",
        "location_id": "str",
        "status": "str",
        "monthly_price_cents": "int",
        "effective_at": "time",
    },
    "billing": {
        "membership_id": "str",
        "amount_cents": "int",
        "currency": "str",
        "billed_at": "time",
        "kind": "str",
    },
    "visit": {"membership_id": "str", "location_id": "str", "visited_at": "time"},
}
LOGISTICS = frozenset(
    ("customer", "carrier", "route", "shipment", "invoice", "payment", "allocation", "adjustment")
)
REFERENCES = {
    "shipment": {"customer_id": "customer", "carrier_id": "carrier", "route_id": "route"},
    "invoice": {"shipment_id": "shipment", "customer_id": "customer"},
    "allocation": {"payment_id": "payment", "invoice_id": "invoice"},
    "adjustment": {"invoice_id": "invoice"},
    "member": {"home_location_id": "location"},
    "membership": {"member_id": "member", "plan_id": "plan", "location_id": "location"},
    "billing": {"membership_id": "membership"},
    "visit": {"membership_id": "membership", "location_id": "location"},
}


class ContractError(ValueError):
    """A safe diagnostic code. No raw field values should be placed in this exception."""


def instant(value):
    if not isinstance(value, str):
        raise ContractError("timestamp_type")
    try:
        parsed = datetime.fromisoformat(value)
    except ValueError as exc:
        raise ContractError("timestamp_format") from exc
    if parsed.utcoffset() != UTC.utcoffset(parsed):
        raise ContractError("timestamp_requires_utc")
    if not UTC_TIMESTAMP.fullmatch(value):
        raise ContractError("timestamp_format")
    return parsed


def event_id_for(kind, key, version):
    return str(uuid5(NAMESPACE_URL, f"urn:p7:source:{kind}:{key}:{version}"))


def utc_text(value):
    return instant(value).isoformat().replace("+00:00", "Z")


def domain(kind):
    return "logistics" if kind in LOGISTICS else "memberships"


def valid_text(value, max_bytes=None):
    if not isinstance(value, str) or not value.strip() or "\0" in value:
        return False
    try:
        data = value.encode("utf-8")
    except UnicodeEncodeError:
        return False
    return max_bytes is None or len(data) <= max_bytes


def validate(event):
    if not isinstance(event, dict):
        raise ContractError("invalid_envelope")
    if event.keys() - ENVELOPE_FIELDS:
        raise ContractError("unknown_envelope_field")
    for key, limit in IDENTIFIER_BYTES.items():
        if not valid_text(event.get(key), limit) or event[key].endswith(" "):
            raise ContractError(f"invalid_{key}")
    version = event.get("schema_version")
    if type(version) is not int or version not in (1, 2):
        raise ContractError("unsupported_schema_version")
    if (
        type(event.get("entity_version")) is not int
        or not 1 <= event["entity_version"] <= MAX_BIGINT
    ):
        raise ContractError("invalid_entity_version")
    event = dict(
        event,
        event_time=utc_text(event.get("event_time")),
        ingested_at=utc_text(event.get("ingested_at")),
    )
    kind, op, data = event["entity_type"], event.get("op"), event.get("payload")
    if kind not in FIELDS or op not in ("upsert", "delete") or not isinstance(data, dict):
        raise ContractError("invalid_kind_operation_or_payload")
    if event["event_type"] != f"{kind}.{op}":
        raise ContractError("event_type_mismatch")
    if op == "delete":
        if data:
            raise ContractError("delete_payload_nonempty")
        return event
    event["payload"] = data = data.copy()
    allowed = FIELDS[kind]
    optional = {"service_level"} if kind == "shipment" and version == 2 else set()
    if set(data) - allowed.keys() - optional:
        raise ContractError("unknown_payload_field")
    for key, dtype in allowed.items():
        if key not in data:
            raise ContractError(f"missing_{key}")
        value = data[key]
        if value is None and dtype.endswith("?"):
            continue
        if dtype.startswith("time"):
            data[key] = utc_text(value)
        elif dtype == "str":
            is_reference = key in REFERENCES.get(kind, {})
            if not valid_text(value, IDENTIFIER_BYTES["entity_id"] if is_reference else None):
                raise ContractError(f"invalid_{key}")
            if is_reference and value.endswith(" "):
                raise ContractError(f"invalid_{key}")
        elif dtype == "int" and (type(value) is not int or not MIN_BIGINT <= value <= MAX_BIGINT):
            raise ContractError(f"invalid_{key}")
    if "service_level" in data and data["service_level"] not in ("standard", "priority"):
        raise ContractError("invalid_service_level")
    if data.get("currency", "USD") != "USD":
        raise ContractError("unsupported_currency")
    if kind != "adjustment" and any(v < 0 for k, v in data.items() if k.endswith("_cents")):
        raise ContractError("negative_monetary_amount")
    if kind == "shipment":
        delivered = data["delivered_at"]
        if (data["status"], delivered is None) not in (("dispatched", True), ("delivered", False)):
            raise ContractError("shipment_state")
        if instant(data["promised_at"]) < instant(data["dispatched_at"]) or (
            delivered and instant(delivered) < instant(data["dispatched_at"])
        ):
            raise ContractError("shipment_time_order")
    if kind == "membership" and data["status"] not in ("active", "canceled"):
        raise ContractError("membership_state")
    if kind == "location" and data["daily_capacity"] < 0:
        raise ContractError("negative_daily_capacity")
    if kind == "billing" and data["kind"] not in ("recurring", "one_time"):
        raise ContractError("billing_kind")
    if kind == "invoice" and instant(data["due_at"]) < instant(data["issued_at"]):
        raise ContractError("invoice_date_order")
    if (
        len(json.dumps(data, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        > MAX_PAYLOAD_BYTES
    ):
        raise ContractError("payload_too_large")
    return event
