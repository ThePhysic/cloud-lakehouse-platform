"""COPY a Glue Parquet manifest, build with dbt-redshift and publish verified SQL products."""

from __future__ import annotations

import argparse
import json
import os
import re
import uuid
from contextlib import closing
from datetime import date
from pathlib import Path

import redshift_connector

from contracts.events import validate
from warehouse.common import (
    COLUMNS,
    EVENT_DDL,
    PRODUCTS,
    canonical,
    check_controls,
    dates,
    migrate_utc_payloads,
    run_dbt,
    utc_now,
)


def connect():
    return redshift_connector.connect(
        host=os.environ["P7_RS_HOST"],
        port=int(os.getenv("P7_RS_PORT", "5439")),
        database=os.getenv("P7_RS_DB", "dev"),
        user=os.environ["P7_RS_USER"],
        password=os.environ["P7_RS_PASSWORD"],
        ssl=True,
        sslmode="verify-full",
    )


def stage(conn, manifest, batch_id, as_of):
    cur = conn.cursor()
    cur.execute(
        f"create table if not exists p7_landing.events ({EVENT_DDL},batch_no bigint not null) "
        "diststyle auto sortkey(entity_type,entity_id,entity_version)"
    )
    cur.execute(
        "create table if not exists p7_landing.calendar (day date, is_month_end boolean) diststyle all"
    )
    cur.execute(
        "create table if not exists p7_landing.batch_members (batch_id varchar(256),event_id varchar(256))"
    )
    cur.execute(
        "create table if not exists p7_landing.batches (batch_id varchar(256),manifest_uri varchar(2048))"
    )
    migrate_utc_payloads(cur, "%s")
    cur.execute(f"create temp table incoming ({EVENT_DDL})")
    # Restricted syntax and an operator-provided COPY role keep SQL literals bounded.
    if not re.fullmatch(r"s3://[a-z0-9.-]+/[A-Za-z0-9/_.=+-]+", manifest):
        raise ValueError("manifest must be an S3 object URI")
    role = os.environ["P7_RS_COPY_ROLE"]
    if not re.fullmatch(r"arn:aws(?:-us-gov|-cn)?:iam::[0-9]{12}:role/[A-Za-z0-9_+=,.@/-]+", role):
        raise ValueError("invalid COPY IAM role ARN")
    cur.execute(f"copy incoming from '{manifest}' iam_role '{role}' format as parquet manifest")
    # Validate the managed ingress across the same business contracts as local batches.
    cur.execute("select * from incoming")
    with conn.cursor() as edits:
        while records := cur.fetchmany(4096):
            updates = []
            for values in records:
                row = dict(zip(COLUMNS, values))
                for name in ("event_time", "ingested_at"):
                    row[name] = row[name].isoformat() + "Z"
                original = row.pop("payload_json")
                row["payload"] = json.loads(original)
                normalized = canonical(validate(row)["payload"])
                if original != normalized:
                    updates.append((normalized, row["event_id"], original))
            if updates:
                edits.executemany(
                    "update incoming set payload_json=%s where event_id=%s and payload_json=%s",
                    updates,
                )
    cur.execute("create temp table distinct_events as select distinct * from incoming")
    fields = ",".join(COLUMNS)
    cur.execute(f"""create temp table overlapping as
        select {fields} from p7_landing.events e where exists
          (select 1 from distinct_events d where d.event_id=e.event_id)
        union select {fields} from p7_landing.events e where exists
          (select 1 from distinct_events d where e.source_system=d.source_system and e.entity_type=d.entity_type
            and e.entity_id=d.entity_id and e.entity_version=d.entity_version)
        union select {fields} from distinct_events""")
    cur.execute("""select event_id from overlapping group by event_id having count(*)>1
        union all select min(event_id) from overlapping group by source_system,entity_type,entity_id,entity_version
        having count(*)>1 limit 1""")
    if cur.fetchone():
        raise ValueError("conflicting event ID or source entity version")
    cur.execute("select manifest_uri from p7_landing.batches where batch_id=%s", (batch_id,))
    old = cur.fetchone()
    if old:
        if old[0] != manifest:
            raise ValueError("batch ID reused for another manifest")
        cur.execute(
            "select event_id from distinct_events except select event_id from p7_landing.batch_members where batch_id=%s",
            (batch_id,),
        )
        grew = cur.fetchone()
        cur.execute(
            "select event_id from p7_landing.batch_members where batch_id=%s except select event_id from distinct_events",
            (batch_id,),
        )
        if grew or cur.fetchone():
            raise ValueError("immutable batch contents changed")
    else:
        cur.execute("insert into p7_landing.batches values (%s,%s)", (batch_id, manifest))
        cur.execute(
            "insert into p7_landing.batch_members select %s,event_id from distinct_events",
            (batch_id,),
        )
    cur.execute("""insert into p7_landing.events select d.*,
        (select coalesce(max(batch_no),0)+1 from p7_landing.events) from distinct_events d
        where not exists (select 1 from p7_landing.events e where e.event_id=d.event_id)""")
    cur.execute("select cast(min(event_time) as date) from p7_landing.events")
    first = cur.fetchone()[0] or as_of
    cur.execute("delete from p7_landing.calendar")
    cur.executemany("insert into p7_landing.calendar values (%s,%s)", list(dates(first, as_of)))
    conn.commit()


def load(manifest, batch_id, as_of, oracle, logs):
    controls = json.loads(Path(oracle).read_text(encoding="utf-8"))
    with closing(connect()) as guard, guard.cursor() as gate:
        gate.execute("create schema if not exists p7_landing")
        gate.execute("create table if not exists p7_landing.writer_mutex (id integer)")
        guard.commit()
        gate.execute("lock table p7_landing.writer_mutex")
        with closing(connect()) as conn:
            with conn.cursor() as cur:
                cur.execute(
                    "select 1 from information_schema.tables where table_schema='p7_reporting' "
                    "and table_name='publication'"
                )
                if cur.fetchone():
                    cur.execute("select max(as_of) from p7_reporting.publication")
                    latest = cur.fetchone()[0]
                    if latest and as_of < latest:
                        raise ValueError("historical replay needs a separate reporting database")
            stage(conn, manifest, batch_id, as_of)
            run_dbt("managed", as_of, logs)
            with conn.cursor() as cur:
                check_controls(cur, controls, as_of)
                cur.execute("create schema if not exists p7_reporting")
                # Stable table identities preserve reporting grants; a transaction switches all products.
                cur.execute(
                    "select table_name from information_schema.tables "
                    "where table_schema='p7_reporting' and table_type='BASE TABLE'"
                )
                existing = {r[0] for r in cur.fetchall()}
                for product in PRODUCTS:
                    if product not in existing:
                        cur.execute(
                            f"create table p7_reporting.{product} diststyle auto "
                            f"as select * from p7_work.{product} where 1=0"
                        )
                    cur.execute(f"delete from p7_reporting.{product}")
                    cur.execute(
                        f"insert into p7_reporting.{product} select * from p7_work.{product}"
                    )
                cur.execute(
                    "create table if not exists p7_reporting.publication "
                    "(release_id varchar(32),published_at timestamp,as_of date,batch_id varchar(256),"
                    "manifest_uri varchar(2048),quality_status varchar(16))"
                )
                release = uuid.uuid4().hex
                cur.execute("delete from p7_reporting.publication")
                cur.execute(
                    "insert into p7_reporting.publication values (%s,%s,%s,%s,%s,'passed')",
                    (release, utc_now(), as_of, batch_id, manifest),
                )
            conn.commit()
        guard.commit()
    return release


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    parser.add_argument("--batch-id", required=True)
    parser.add_argument("--as-of", type=date.fromisoformat, required=True)
    parser.add_argument("--oracle", type=Path, required=True)
    parser.add_argument("--logs", type=Path, default=Path("warehouse/state/redshift-logs"))
    args = parser.parse_args()
    print(load(args.manifest, args.batch_id, args.as_of, args.oracle, args.logs))


if __name__ == "__main__":
    main()
