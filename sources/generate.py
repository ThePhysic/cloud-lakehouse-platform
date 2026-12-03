"""Generate source histories and an independent ledger of expected business outcomes."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import random
from datetime import UTC, datetime, timedelta
from pathlib import Path

from contracts.events import domain, event_id_for, instant, validate

START = datetime(2025, 1, 1, tzinfo=UTC)
SNAPSHOT_AT = "2025-01-31T23:59:59.999999Z"
AS_OF = "2025-03-31T23:59:59.999999Z"
SNAPSHOT_INSTANT = instant(SNAPSHOT_AT)
REFERENCE_PATH = Path(__file__).parent / "reference" / "states.csv"


def ts(days=0, hours=0):
    return (
        (START + timedelta(days=days, hours=hours))
        .isoformat(timespec="seconds")
        .replace("+00:00", "Z")
    )


def write_lines(path, rows):
    with path.open("w", encoding="utf-8", newline="\n") as target:
        for row in rows:
            target.write(json.dumps(row, separators=(",", ":"), sort_keys=True) + "\n")


def generate(output: Path, seed=42, scale=100):
    output = Path(output)
    if scale < 1:
        raise ValueError("scale must be positive")
    rng = random.Random(seed)
    output.mkdir(parents=True, exist_ok=True)
    history = []
    with REFERENCE_PATH.open(encoding="utf-8", newline="") as source:
        states = list(csv.DictReader(source))

    def emit(kind, key, version, occurred, payload, observed=None, schema_version=1):
        key = str(key)
        op = "delete" if payload is None else "upsert"
        event = {
            "event_id": event_id_for(kind, key, version),
            "event_type": f"{kind}.{op}",
            "source_system": f"pg.{domain(kind)}",
            "schema_version": schema_version,
            "entity_type": kind,
            "entity_id": key,
            "entity_version": version,
            "event_time": occurred,
            "ingested_at": observed or occurred,
            "correlation_id": f"{kind}/{key}",
            "op": op,
            "payload": payload or {},
        }
        history.append(validate(event))

    prices = [6900, 11900, 16900]
    for i, price in enumerate(prices):
        emit(
            "plan",
            f"P{i}",
            1,
            ts(),
            {"name": ["Basic", "Plus", "Premier"][i], "monthly_price_cents": price},
        )
    for i, state in enumerate(states):
        following = states[(i + 1) % len(states)]
        emit(
            "location",
            f"L{i}",
            1,
            ts(),
            {
                "name": f"{state['name']} Club",
                "state_code": state["state_code"],
                "daily_capacity": 80 + 15 * i,
            },
        )
        emit(
            "route",
            f"R{i}",
            1,
            ts(),
            {"origin_state": state["state_code"], "destination_state": following["state_code"]},
        )
        emit("carrier", f"K{i}", 1, ts(), {"name": f"Demo Carrier {i}"})
    ncustomers = max(2, scale // 8)
    for i in range(ncustomers):
        emit(
            "customer",
            f"C{i}",
            1,
            ts(),
            {"name": f"Demo Shipper {i}", "segment": "regional" if i % 2 else "national"},
        )

    balances = {}
    jan_balances = {}
    jan_shipments = jan_delivered = jan_on_time = jan_active = jan_mrr = jan_paid = 0
    paid_total = on_time = delivered_count = active_count = mrr = 0
    for i in range(scale):
        # Frequent customers and carrier-specific delays supply skew for profiling.
        customer = f"C{int(rng.random() ** 2 * ncustomers)}"
        carrier = rng.randrange(len(states))
        depart_day = rng.randrange(70)
        promised_at = ts(depart_day + 2, 12)
        arrival = ts(depart_day + 2, 12 + rng.choice([-4, -2, 1, 6, carrier]))
        completed = i % 11 != 3
        jan_shipments += int(instant(ts(depart_day, 8)) <= SNAPSHOT_INSTANT)
        if completed and instant(arrival) <= SNAPSHOT_INSTANT:
            jan_delivered += 1
            jan_on_time += int(arrival <= promised_at)
        order = {
            "customer_id": customer,
            "carrier_id": f"K{carrier}",
            "route_id": f"R{i % len(states)}",
            "promised_at": promised_at,
            "dispatched_at": ts(depart_day, 8),
            "delivered_at": None,
            "status": "dispatched",
            "cost_cents": rng.randrange(14000, 60000),
        }
        emit("shipment", f"S{i}", 1, order["dispatched_at"], order)
        if completed:
            delivered_count += 1
            on_time += int(arrival <= promised_at)
            complete = dict(order, delivered_at=arrival, status="delivered")
            changed = i % 13 == 0
            if changed:
                complete["service_level"] = "priority"
            emit("shipment", f"S{i}", 2, arrival, complete, schema_version=2 if changed else 1)
        invoice_id = f"I{i}"
        charge = order["cost_cents"] + rng.randrange(5000, 37000)
        issue = depart_day + 3
        emit(
            "invoice",
            invoice_id,
            1,
            ts(issue),
            {
                "shipment_id": f"S{i}",
                "customer_id": customer,
                "issued_at": ts(issue),
                "due_at": ts(issue + 14),
                "amount_cents": charge,
                "currency": "USD",
            },
        )
        credit = -200 if i % 5 == 0 else 0
        if credit:
            emit(
                "adjustment",
                f"A{i}",
                1,
                ts(issue + 1),
                {"invoice_id": invoice_id, "amount_cents": credit, "effective_at": ts(issue + 1)},
            )
        net = charge + credit
        if instant(ts(issue)) <= SNAPSHOT_INSTANT:
            jan_balances[invoice_id] = charge + (
                credit if instant(ts(issue + 1)) <= SNAPSHOT_INSTANT else 0
            )
        installments = (
            [net // 3, net - net // 3] if i % 3 == 0 else ([net // 2] if i % 3 == 1 else [])
        )
        for j, amount in enumerate(installments):
            received = ts(issue + 5 + j * 4)
            if instant(received) <= SNAPSHOT_INSTANT:
                jan_balances[invoice_id] -= amount
                jan_paid += amount
            payment = f"T{i}-{j}"
            emit(
                "payment",
                payment,
                1,
                received,
                {"received_at": received, "amount_cents": amount, "currency": "USD"},
            )
            emit(
                "allocation",
                f"X{i}-{j}",
                1,
                received,
                {
                    "payment_id": payment,
                    "invoice_id": invoice_id,
                    "amount_cents": amount,
                    "allocated_at": received,
                },
            )
        balances[invoice_id] = net - sum(installments)
        paid_total += sum(installments)

        start_day = i % 45
        club = f"L{i % len(states)}"
        plan = i % len(prices)
        if instant(ts(start_day)) <= SNAPSHOT_INSTANT:
            jan_active += 1
            jan_mrr += prices[plan]
        key = f"M{i}"
        emit("member", f"U{i}", 1, ts(start_day), {"home_location_id": club})
        member = {
            "member_id": f"U{i}",
            "plan_id": f"P{plan}",
            "location_id": club,
            "status": "active",
            "monthly_price_cents": prices[plan],
            "effective_at": ts(start_day),
        }
        emit("membership", key, 1, ts(start_day), member)
        final_plan, canceled = plan, i % 7 == 0
        change_day = max(32, start_day + 2)
        changed = i % 3 == 0
        version = 1
        if changed:
            # A later source revision corrects the plan applicable from the same effective instant.
            final_plan = (plan + 2) % len(prices)
            first_plan = (plan + 1) % len(prices)
            for version, p, obs in [(2, first_plan, change_day), (3, final_plan, 78)]:
                emit(
                    "membership",
                    key,
                    version,
                    ts(change_day),
                    dict(
                        member,
                        plan_id=f"P{p}",
                        monthly_price_cents=prices[p],
                        effective_at=ts(change_day),
                    ),
                    observed=ts(obs),
                )
        if canceled:
            emit(
                "membership",
                key,
                version + 1,
                ts(83),
                dict(
                    member,
                    plan_id=f"P{final_plan}",
                    monthly_price_cents=prices[final_plan],
                    status="canceled",
                    effective_at=ts(83),
                ),
            )
        else:
            active_count += 1
            mrr += prices[final_plan]
        for j, bill_day in enumerate(range(start_day, 83 if canceled else 90, 30)):
            amount = prices[final_plan if changed and bill_day >= change_day else plan]
            emit(
                "billing",
                f"B{i}-{j}",
                1,
                ts(bill_day, 3),
                {
                    "membership_id": key,
                    "amount_cents": amount,
                    "currency": "USD",
                    "billed_at": ts(bill_day, 3),
                    "kind": "recurring",
                },
            )
        for j, visit_day in enumerate(range(start_day + 1, 83 if canceled else 90, 8 + i % 6)):
            visit = {"membership_id": key, "location_id": club, "visited_at": ts(visit_day, 11)}
            emit("visit", f"V{i}-{j}", 1, visit["visited_at"], visit)
    # A mistakenly logged visit is removed by an explicit business delete.
    emit(
        "visit",
        "V-void",
        1,
        ts(52),
        {"membership_id": "M0", "location_id": "L0", "visited_at": ts(52)},
    )
    emit("visit", "V-void", 2, ts(53), None)

    # Python's stable sort retains parent-before-child order for tied source times.
    history.sort(key=lambda row: instant(row["ingested_at"]))
    snapshot_state, authoritative, changes = {}, {}, []
    for row in history:
        key = (row["entity_type"], row["entity_id"])
        if instant(row["ingested_at"]) <= SNAPSHOT_INSTANT:
            snapshot_state[key] = row
        else:
            changes.append(row)
        authoritative[key] = row
    snapshot = [r for r in snapshot_state.values() if r["op"] != "delete"]
    # One intentional redelivery arrives after its original. Logical ground truth is unchanged.
    duplicate = next(row for row in history if row["entity_type"] == "payment")
    changes.append(duplicate)
    datasets = {
        "snapshot": snapshot,
        "changes": changes,
        "events": [*snapshot, *changes],
        "authoritative": [r for r in authoritative.values() if r["op"] != "delete"],
    }
    for name, rows in datasets.items():
        write_lines(output / f"{name}.jsonl", rows)
    oracle = {
        "as_of": AS_OF,
        "seed": seed,
        "scale": scale,
        "shipment_count": scale,
        "delivered_count": delivered_count,
        "on_time_count": on_time,
        "invoice_balances_cents": balances,
        "outstanding_cents": sum(balances.values()),
        "payment_total_cents": paid_total,
        "active_memberships": active_count,
        "mrr_cents": mrr,
    }
    (output / "oracle.json").write_text(
        json.dumps(oracle, sort_keys=True, indent=2) + "\n", encoding="utf-8"
    )
    jan_oracle = {
        "as_of": SNAPSHOT_AT,
        "seed": seed,
        "scale": scale,
        "shipment_count": jan_shipments,
        "delivered_count": jan_delivered,
        "on_time_count": jan_on_time,
        "invoice_balances_cents": jan_balances,
        "outstanding_cents": sum(jan_balances.values()),
        "payment_total_cents": jan_paid,
        "active_memberships": jan_active,
        "mrr_cents": jan_mrr,
    }
    (output / "snapshot_oracle.json").write_text(
        json.dumps(jan_oracle, sort_keys=True, indent=2) + "\n", encoding="utf-8"
    )
    manifest = {
        name: {
            "rows": len(rows),
            "sha256": hashlib.sha256((output / f"{name}.jsonl").read_bytes()).hexdigest(),
        }
        for name, rows in datasets.items()
    }
    (output / "manifest.json").write_text(
        json.dumps(manifest, sort_keys=True, indent=2) + "\n", encoding="utf-8"
    )
    return oracle


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--output", type=Path, required=True)
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--scale", type=int, default=100)
    args = parser.parse_args()
    generate(args.output, args.seed, args.scale)
