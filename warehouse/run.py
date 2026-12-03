"""Load canonical source batches, run dbt, and atomically publish a reconciled release."""

from __future__ import annotations

import argparse
import csv
import hashlib
import json
import os
import tempfile
import uuid
from contextlib import contextmanager
from datetime import date
from pathlib import Path

import duckdb

from contracts.controls import control_digest
from contracts.events import validate
from warehouse.common import (
    COLUMNS,
    EVENT_DDL,
    PRODUCTS,
    ControlFailure,
    canonical,
    check_controls,
    dates,
    migrate_utc_payloads,
    run_dbt,
    sha_file,
    transform_digest,
    utc_now,
    write_json,
)


@contextmanager
def exclusive(state):
    """OS releases the writer lock even when a worker dies mid-build."""
    with (state / "writer.lock").open("a+b") as lock:
        if os.name == "nt":
            import msvcrt

            if lock.tell() == 0:
                lock.write(b"0")
                lock.flush()
            lock.seek(0)
            msvcrt.locking(lock.fileno(), msvcrt.LK_NBLCK, 1)
        else:
            import fcntl

            fcntl.flock(lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
        yield


def stage(con, path, staged, as_of):
    con.execute("create schema if not exists p7_landing")
    con.execute(
        f"create table if not exists p7_landing.events ({EVENT_DDL}, batch_no bigint not null)"
    )
    con.execute("create table if not exists p7_landing.calendar (day date, is_month_end boolean)")
    migrate_utc_payloads(con, "?")
    with (
        path.open(encoding="utf-8-sig") as source,
        staged.open("w", encoding="utf-8", newline="\n") as dest,
    ):
        for line in source:
            event = validate(json.loads(line))
            row = {k: event[k] for k in COLUMNS[:-1]}
            row["payload_json"] = canonical(event["payload"])
            dest.write(canonical(row) + "\n")
    con.execute(f"create temp table incoming ({EVENT_DDL})")
    if staged.stat().st_size:
        con.execute(
            "insert into incoming by name select * from read_json_auto(?,timestampformat='iso',"
            "auto_detect=false,columns={" + ",".join(f"'{c}': 'VARCHAR'" for c in COLUMNS) + "})",
            [str(staged)],
        )
    con.execute("create temp table distinct_events as select distinct * from incoming")
    column_list = ",".join(COLUMNS)
    conflicts = con.execute(f"""
        with overlapping as (
          select {column_list} from p7_landing.events e where exists (
            select 1 from distinct_events i where i.event_id=e.event_id or
              (i.source_system,i.entity_type,i.entity_id,i.entity_version) =
              (e.source_system,e.entity_type,e.entity_id,e.entity_version))
          union select {column_list} from distinct_events
        )
        select event_id from overlapping group by event_id having count(*)>1
        union all select min(event_id) from overlapping group by source_system, entity_type,entity_id,entity_version
        having count(*)>1 limit 1
    """).fetchone()
    if conflicts:
        raise ValueError("conflicting source event identity or entity version")
    con.execute("""insert into p7_landing.events select d.*,
        (select coalesce(max(batch_no),0)+1 from p7_landing.events) from distinct_events d
        where not exists (select 1 from p7_landing.events e where e.event_id=d.event_id)""")
    first = (
        con.execute("select cast(min(event_time) as date) from p7_landing.events").fetchone()[0]
        or as_of
    )
    con.execute("delete from p7_landing.calendar")
    con.executemany("insert into p7_landing.calendar values (?,?)", list(dates(first, as_of)))


def source_digest(con, as_of):
    digest = hashlib.sha256()
    fields = ",".join(COLUMNS)
    cursor = con.execute(
        f"select {fields} from p7_landing.events where ingested_at < ?::date + interval '1 day' "
        "and event_time < ?::date + interval '1 day' order by event_id",
        [as_of, as_of],
    )
    while rows := cursor.fetchmany(4096):
        for row in rows:
            digest.update((canonical([str(v) for v in row]) + "\n").encode())
    return digest.hexdigest()


def export(con, state, as_of, control_file_digest, control_content_digest, transform_id, directory):
    products = {}
    for product, sort in PRODUCTS.items():
        cur = con.execute(f"select * from p7_work.{product} order by {sort}")
        file = directory / f"{product}.csv"
        count = 0
        with file.open("w", encoding="utf-8", newline="") as output:
            writer = csv.writer(output, lineterminator="\n")
            writer.writerow([c[0] for c in cur.description])
            while batch := cur.fetchmany(8192):
                writer.writerows(batch)
                count += len(batch)
        products[product] = {"file": file.name, "rows": count, "sha256": sha_file(file)}
    release = {
        "as_of": as_of.isoformat(),
        "input_digest": source_digest(con, as_of),
        "control_digest": control_file_digest,
        "control_content_digest": control_content_digest,
        "transform_digest": transform_id,
        "products": products,
        "quality_status": "passed",
    }
    key = hashlib.sha256(canonical(release).encode()).hexdigest()
    destination = state / "releases" / key
    destination.parent.mkdir(exist_ok=True)
    if destination.exists():
        saved = json.loads((destination / "manifest.json").read_text(encoding="utf-8"))
        if any(
            sha_file(destination / spec["file"]) != spec["sha256"] for spec in products.values()
        ):
            raise ValueError("existing immutable release failed checksum")
        if any(saved.get(k) != v for k, v in release.items()) or saved.get("release_id") != key:
            raise ValueError("existing immutable manifest failed content verification")
        release = saved
    else:
        release.update(release_id=key, published_at=utc_now())
        write_json(directory / "manifest.json", release)
        os.rename(directory, destination)
    current_path = state / "current.json"
    current = (
        json.loads(current_path.read_text(encoding="utf-8")) if current_path.exists() else None
    )
    if current is None or current["as_of"] <= as_of.isoformat():
        write_json(current_path, release)
    return release


def publish(input_path, state, as_of, oracle=None, full_refresh=False):
    input_path, state = Path(input_path).resolve(), Path(state).resolve()
    controls_file = Path(oracle or input_path.with_name("oracle.json")).resolve()
    as_of = date.fromisoformat(as_of) if isinstance(as_of, str) else as_of
    state.mkdir(parents=True, exist_ok=True)
    with exclusive(state):
        attempts = state / "attempts"
        attempts.mkdir(exist_ok=True)
        attempt_id = uuid.uuid4().hex
        record_path = attempts / (attempt_id + ".json")
        logs = state / "logs" / attempt_id
        db = state / "warehouse.duckdb"
        record = {
            "attempt_id": attempt_id,
            "started_at": utc_now(),
            "as_of": as_of.isoformat(),
            "status": "running",
        }
        write_json(record_path, record)
        try:
            transform_id = transform_digest()
            control_bytes = controls_file.read_bytes()
            controls = json.loads(control_bytes)
            control_file_digest = hashlib.sha256(control_bytes).hexdigest()
            with tempfile.TemporaryDirectory(dir=state) as temporary:
                temp = Path(temporary)
                with duckdb.connect(str(db)) as con:
                    con.begin()
                    stage(con, input_path, temp / "stage.jsonl", as_of)
                    con.commit()
                run_dbt("local", as_of, logs, db=db, full_refresh=full_refresh)
                with duckdb.connect(str(db), read_only=True) as con:
                    check_controls(con, controls, as_of)
                    if transform_digest() != transform_id:
                        raise RuntimeError("warehouse transform files changed during the build")
                    release_temp = temp / "release"
                    release_temp.mkdir()
                    result = export(
                        con,
                        state,
                        as_of,
                        control_file_digest,
                        control_digest(controls),
                        transform_id,
                        release_temp,
                    )
            record.update(
                status="published", release_id=result["release_id"], classification="passed"
            )
            return result
        except Exception as exc:
            record.update(status="failed", classification=type(exc).__name__)
            if isinstance(exc, ControlFailure):
                record["differences"] = exc.differences
            elif isinstance(exc, RuntimeError) and db.exists():
                try:
                    with duckdb.connect(str(db), read_only=True) as con:
                        issues = con.execute(
                            "select record_id,issue from p7_work.reconciliation order by issue,record_id"
                        )
                        record["reconciliation"] = [
                            {"record_id": r, "issue": i} for r, i in issues.fetchall()
                        ]
                except duckdb.Error:
                    pass
            raise
        finally:
            record["ended_at"] = utc_now()
            write_json(record_path, record)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--input", type=Path, required=True)
    cli.add_argument("--state", type=Path, required=True)
    cli.add_argument("--as-of", type=date.fromisoformat, required=True)
    cli.add_argument(
        "--oracle",
        type=Path,
        help="Independent controls for the as-of day (default beside input: oracle.json)",
    )
    cli.add_argument("--full-refresh", action="store_true")
    args = cli.parse_args()
    print(publish(args.input, args.state, args.as_of, args.oracle, args.full_refresh)["release_id"])


if __name__ == "__main__":
    main()
