"""Shared publication contracts, source controls and dbt invocation."""

from __future__ import annotations

import calendar
import hashlib
import json
import os
import subprocess
import sys
from datetime import UTC, date, datetime, timedelta
from pathlib import Path

from contracts import controls, events

DBT_PROJECT = Path(__file__).resolve().parent / "dbt"
# Public query order is also the deterministic release checksum order.
PRODUCTS = {
    "shipments": "shipment_count",
    "shipments_detail": "shipment_id",
    "shipment_features": "shipment_id",
    "receivables": "invoice_id",
    "receivable_lineage": "invoice_id,entity_type,entity_id",
    "membership_monthly": "month_end,location_id",
    "membership_history": "membership_id,valid_from",
    "visits": "visit_id",
    "billing": "billing_id",
    "locations": "location_id",
    "location_utilization": "visit_day,location_id",
    "cohort_retention": "month_end,cohort_month",
}
COLUMNS = (
    "event_id",
    "event_type",
    "source_system",
    "schema_version",
    "entity_type",
    "entity_id",
    "entity_version",
    "event_time",
    "ingested_at",
    "correlation_id",
    "op",
    "payload_json",
)
COLUMN_TYPES = (
    "varchar(256)",
    "varchar(128)",
    "varchar(128)",
    "integer",
    "varchar(64)",
    "varchar(256)",
    "bigint",
    "timestamp",
    "timestamp",
    "varchar(256)",
    "varchar(16)",
    "varchar(65535)",
)
EVENT_DDL = ", ".join(f"{name} {kind} not null" for name, kind in zip(COLUMNS, COLUMN_TYPES))


def utc_now():
    return datetime.now(UTC).isoformat(timespec="milliseconds").replace("+00:00", "Z")


def canonical(value):
    return json.dumps(
        value, sort_keys=True, separators=(",", ":"), ensure_ascii=False, allow_nan=False
    )


def migrate_utc_payloads(cursor, parameter):
    """Upgrade historical landing JSON once, inside the writer's staging transaction."""
    cursor.execute("create table if not exists p7_landing.migrations (name varchar(128))")
    cursor.execute("select 1 from p7_landing.migrations where name='canonical_utc_payloads'")
    if cursor.fetchone():
        return
    previous_id = None
    while True:
        query = "select event_id,entity_type,payload_json from p7_landing.events"
        if previous_id is not None:
            cursor.execute(
                query + f" where event_id > {parameter} order by event_id limit 2048",
                (previous_id,),
            )
        else:
            cursor.execute(query + " order by event_id limit 2048")
        rows = cursor.fetchall()
        if not rows:
            break
        updates = []
        for event_id, kind, stored in rows:
            payload = json.loads(stored)
            for key, datatype in events.FIELDS[kind].items():
                if datatype.startswith("time") and payload.get(key) is not None:
                    # Earlier producers accepted additional ISO spellings for the same UTC instant.
                    parsed = datetime.fromisoformat(payload[key])
                    if parsed.utcoffset() != timedelta(0):
                        raise ValueError("legacy payload timestamp must be UTC")
                    payload[key] = parsed.isoformat().replace("+00:00", "Z")
            normalized = canonical(payload)
            if normalized != stored:
                updates.append((normalized, event_id))
        if updates:
            cursor.executemany(
                f"update p7_landing.events set payload_json={parameter} where event_id={parameter}",
                updates,
            )
        previous_id = rows[-1][0]
    cursor.execute("insert into p7_landing.migrations values ('canonical_utc_payloads')")


def sha_file(path):
    with Path(path).open("rb") as handle:
        return hashlib.file_digest(handle, "sha256").hexdigest()


def transform_digest():
    digest = hashlib.sha256()
    files = [
        DBT_PROJECT / "dbt_project.yml",
        Path(__file__),
        Path(__file__).with_name("run.py"),
        Path(events.__file__),
        Path(controls.__file__),
    ]
    for directory in ("models", "macros", "tests"):
        files.extend(path for path in (DBT_PROJECT / directory).rglob("*") if path.is_file())
    base = DBT_PROJECT.parent.parent
    for path in sorted(files):
        digest.update((path.relative_to(base).as_posix() + "\n").encode())
        digest.update(path.read_text(encoding="utf-8").encode())
    return digest.hexdigest()


def write_json(path, value):
    temp = path.with_suffix(".tmp")
    temp.write_text(json.dumps(value, sort_keys=True, indent=2) + "\n", encoding="utf-8")
    os.replace(temp, path)


def dates(first: date, last: date):
    day = min(first.replace(day=1), last)
    while day <= last:
        yield day, day.day == calendar.monthrange(day.year, day.month)[1]
        day += timedelta(days=1)


def run_dbt(target, as_of, logs, *, db=None, full_refresh=False):
    logs.mkdir(parents=True, exist_ok=True)
    env = dict(
        os.environ,
        DBT_SEND_ANONYMOUS_USAGE_STATS="false",
        DO_NOT_TRACK="1",
        DBT_USE_COLORS="false",
        DBT_LOG_PATH=str(logs),
        DBT_TARGET_PATH=str(logs / "target"),
    )
    if db:
        env["P7_WH_DB"] = str(db)
    cmd = [
        sys.executable,
        "-c",
        "from dbt.cli.main import cli; cli()",
        "build",
        "--project-dir",
        str(DBT_PROJECT),
        "--profiles-dir",
        str(DBT_PROJECT),
        "--target",
        target,
        "--vars",
        canonical({"as_of": as_of.isoformat()}),
    ]
    if full_refresh:
        cmd.append("--full-refresh")
    with (logs / "build.log").open("w", encoding="utf-8") as output:
        result = subprocess.run(cmd, env=env, stdout=output, stderr=subprocess.STDOUT, check=False)
    if result.returncode:
        raise RuntimeError(f"dbt build failed; inspect {logs / 'build.log'}")


class ControlFailure(ValueError):
    def __init__(self, differences):
        self.differences = differences
        super().__init__(f"authoritative control failed for {len(differences)} checks")


def check_controls(cursor, controls, as_of):
    # Require the source closing balances independently of the delivered event stream.
    if controls["as_of"] != f"{as_of.isoformat()}T23:59:59.999999Z":
        raise ValueError("source controls must cover the publication day in UTC")

    def rows(query):
        cursor.execute(query)
        return cursor.fetchall()

    balances = {
        k: int(v) for k, v in rows("select invoice_id,outstanding_cents from p7_work.receivables")
    }
    expected = controls["invoice_balances_cents"]
    if not isinstance(expected, dict) or any(
        not isinstance(key, str) or not key.strip() or type(value) is not int or value < 0
        for key, value in expected.items()
    ):
        raise ValueError(
            "source invoice balances must map invoice IDs to nonnegative integer cents"
        )
    differences = [
        {
            "rule": "invoice_balance",
            "record_id": k,
            "expected": expected.get(k),
            "actual": balances.get(k),
        }
        for k in sorted(set(expected) | set(balances))
        if expected.get(k) != balances.get(k)
    ]
    counts = rows("select shipment_count,completed,on_time from p7_work.shipments")[0]
    active, mrr = rows(
        "select coalesce(sum(active_memberships),0),coalesce(sum(mrr_cents),0) "
        "from p7_work.membership_monthly where month_end=(select max(month_end) from p7_work.membership_monthly)"
    )[0]
    paid = rows("select coalesce(sum(paid_cents),0) from p7_work.payments")[0][0]
    actual = {
        "shipment_count": counts[0],
        "delivered_count": counts[1],
        "on_time_count": counts[2],
        "active_memberships": active,
        "mrr_cents": mrr,
        "payment_total_cents": paid,
        "outstanding_cents": sum(balances.values()),
    }
    for key, value in actual.items():
        if type(controls.get(key)) is not int or controls[key] < 0:
            raise ValueError(f"source control {key} must be a nonnegative integer")
        if int(value) != controls[key]:
            differences.append({"rule": key, "expected": controls[key], "actual": int(value)})
    if differences:
        raise ControlFailure(differences)
