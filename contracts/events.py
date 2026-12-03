"""Versioned business contracts. Monetary fields are integer USD cents and times use UTC."""

from __future__ import annotations

from datetime import UTC, datetime
from uuid import NAMESPACE_URL, uuid5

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
    return parsed


def event_id_for(kind, key, version):
    return str(uuid5(NAMESPACE_URL, f"urn:p7:source:{kind}:{key}:{version}"))


def domain(kind):
    return "logistics" if kind in LOGISTICS else "memberships"


def validate(event):
    if not isinstance(event, dict):
        raise ContractError("invalid_envelope")
    for key in (
        "event_id",
        "event_type",
        "source_system",
        "entity_type",
        "entity_id",
        "correlation_id",
    ):
        if not isinstance(event.get(key), str) or not event[key].strip():
            raise ContractError(f"invalid_{key}")
    version = event.get("schema_version")
    if type(version) is not int or version not in (1, 2):
        raise ContractError("unsupported_schema_version")
    if type(event.get("entity_version")) is not int or event["entity_version"] < 1:
        raise ContractError("invalid_entity_version")
    instant(event.get("event_time"))
    instant(event.get("ingested_at"))
    kind, op, data = event["entity_type"], event.get("op"), event.get("payload")
    if kind not in FIELDS or op not in ("upsert", "delete") or not isinstance(data, dict):
        raise ContractError("invalid_kind_operation_or_payload")
    if event["event_type"] != f"{kind}.{op}":
        raise ContractError("event_type_mismatch")
    if op == "delete":
        if data:
            raise ContractError("delete_payload_nonempty")
        return event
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
            instant(value)
        elif (
            dtype == "str"
            and (not isinstance(value, str) or not value.strip())
            or dtype == "int"
            and type(value) is not int
        ):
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
    if kind == "billing" and data["kind"] not in ("recurring", "one_time"):
        raise ContractError("billing_kind")
    if kind == "invoice" and instant(data["due_at"]) < instant(data["issued_at"]):
        raise ContractError("invoice_date_order")
    return event
