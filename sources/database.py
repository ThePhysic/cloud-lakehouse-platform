"""Create and exercise the isolated P7 PostgreSQL source schemas."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path

import psycopg
from psycopg import sql
from psycopg.types.json import Jsonb

from contracts.events import FIELDS, REFERENCES, domain, validate
from sources.generate import write_lines


def connect():
    return psycopg.connect(
        host=os.environ.get("P7_PGHOST", "127.0.0.1"),
        port=int(os.getenv("P7_PGPORT", "55432")),
        user="p7",
        dbname="p7",
        password=os.environ["P7_POSTGRES_PASSWORD"],
    )


def table(kind):
    return sql.Identifier(domain(kind), kind)


def initialize(db):
    for schema in ("logistics", "memberships", "p7_control"):
        db.execute(sql.SQL("CREATE SCHEMA IF NOT EXISTS {}").format(sql.Identifier(schema)))
    db.execute("""CREATE TABLE IF NOT EXISTS p7_control.revisions
                  (kind text, entity_id text, version bigint, digest text,
                   primary key (kind, entity_id))""")
    for kind, fields in FIELDS.items():
        columns = [
            sql.SQL("id text primary key"),
            sql.SQL("entity_version bigint not null check(entity_version>0)"),
            sql.SQL("schema_version integer not null"),
            sql.SQL("event_id text not null unique"),
            sql.SQL("event_time timestamptz not null"),
            sql.SQL("ingested_at timestamptz not null"),
            sql.SQL("correlation_id text not null"),
            sql.SQL("delete_event jsonb"),
        ]
        for field, dtype in fields.items():
            field_type = {"str": "text", "int": "bigint", "time": "timestamptz"}[dtype.rstrip("?")]
            nullability = "" if dtype.endswith("?") else " NOT NULL"
            column = sql.Identifier(field) + sql.SQL(" " + field_type + nullability)
            if field in REFERENCES.get(kind, {}):
                column += sql.SQL(" REFERENCES {}(id) DEFERRABLE INITIALLY DEFERRED").format(
                    table(REFERENCES[kind][field])
                )
            columns.append(column)
        if kind == "shipment":
            columns.append(sql.SQL("service_level text"))
        db.execute(
            sql.SQL("CREATE TABLE IF NOT EXISTS {} ({})").format(
                table(kind), sql.SQL(",").join(columns)
            )
        )
        db.execute(sql.SQL("ALTER TABLE {} REPLICA IDENTITY FULL").format(table(kind)))
    if not db.execute("SELECT 1 FROM pg_roles WHERE rolname='p7_capture'").fetchone():
        db.execute(
            sql.SQL("CREATE ROLE p7_capture WITH LOGIN REPLICATION PASSWORD {}").format(
                sql.Literal(os.environ["P7_CDC_PASSWORD"])
            )
        )
    db.execute("GRANT USAGE ON SCHEMA logistics,memberships TO p7_capture")
    db.execute("GRANT SELECT ON ALL TABLES IN SCHEMA logistics,memberships TO p7_capture")
    if not db.execute("SELECT 1 FROM pg_publication WHERE pubname='p7_capture'").fetchone():
        db.execute(
            sql.SQL("CREATE PUBLICATION p7_capture FOR TABLE {}").format(
                sql.SQL(",").join(table(k) for k in FIELDS)
            )
        )


def apply_event(db, event):
    original = event
    event = {key: value for key, value in validate(event).items() if key != "provenance"}
    kind, key, version = event["entity_type"], event["entity_id"], event["entity_version"]
    if event["source_system"] != f"pg.{domain(kind)}":
        raise ValueError("foreign_source_system")
    digest = hashlib.sha256(
        json.dumps(event, sort_keys=True, separators=(",", ":")).encode()
    ).hexdigest()
    # The upsert also locks this identity against concurrent writers until transaction commit.
    values = (kind, key, version, digest)
    eligible = sql.SQL("")
    if event["op"] == "delete":
        # A rejected delete must not reserve a revision if the caller catches its error.
        eligible = sql.SQL("WHERE EXISTS (SELECT 1 FROM {} WHERE id=%s)").format(table(kind))
        values += (key,)
    wrote = db.execute(
        sql.SQL("""INSERT INTO p7_control.revisions SELECT %s,%s,%s,%s {}
        ON CONFLICT (kind,entity_id) DO UPDATE SET version=excluded.version,digest=excluded.digest
        WHERE p7_control.revisions.version<excluded.version RETURNING version""").format(eligible),
        values,
    ).fetchone()
    if not wrote:
        current = db.execute(
            "SELECT version,digest FROM p7_control.revisions WHERE kind=%s AND entity_id=%s",
            (kind, key),
        ).fetchone()
        if not current or current[0] < version:
            raise ValueError("delete_requires_existing_record")
        if current[0] == version and current[1] != digest:
            # Old stores hashed the original timestamp spelling and route metadata.
            old_digest = hashlib.sha256(
                json.dumps(original, sort_keys=True, separators=(",", ":")).encode()
            ).hexdigest()
            if current[1] != old_digest:
                from psycopg.rows import dict_row

                from ingestion.cdc import canonical

                with db.cursor(row_factory=dict_row) as cursor:
                    cursor.execute(
                        sql.SQL("SELECT * FROM {} WHERE id=%s").format(table(kind)), (key,)
                    )
                    image = cursor.fetchone()
                if (
                    not image
                    or canonical({"op": "r", "source": {"table": kind}, "after": image}) != event
                ):
                    raise ValueError("conflicting_revision")
            db.execute(
                """UPDATE p7_control.revisions SET digest=%s
                WHERE kind=%s AND entity_id=%s AND version=%s AND digest=%s""",
                (digest, kind, key, version, current[1]),
            )
        return False
    if event["op"] == "delete":
        # Preserve the business deletion timestamp in the before-image of the physical DELETE.
        changed = db.execute(
            sql.SQL("UPDATE {} SET delete_event=%s WHERE id=%s").format(table(kind)),
            (Jsonb(event), key),
        ).rowcount
        if not changed:
            raise ValueError("delete_requires_existing_record")
        db.execute(sql.SQL("DELETE FROM {} WHERE id=%s").format(table(kind)), (key,))
        return True
    data = {"id": key}
    for name in (
        "entity_version",
        "schema_version",
        "event_id",
        "event_time",
        "ingested_at",
        "correlation_id",
    ):
        data[name] = event[name]
    data.update(event["payload"])
    if kind == "shipment":
        data.setdefault("service_level", None)
    names = list(map(sql.Identifier, data))
    setters = [sql.SQL("{}=excluded.{}").format(name, name) for name in names[1:]]
    db.execute(
        sql.SQL("INSERT INTO {} ({}) VALUES ({}) ON CONFLICT(id) DO UPDATE SET {}").format(
            table(kind),
            sql.SQL(",").join(names),
            sql.SQL(",").join([sql.Placeholder()] * len(names)),
            sql.SQL(",").join(setters),
        ),
        tuple(data.values()),
    )
    return True


def snapshot(db, target):
    from psycopg.rows import dict_row

    from ingestion.cdc import canonical

    db.execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ, READ ONLY")
    # Write to an unpublished file. A failure leaves the previous complete extraction visible.
    from tempfile import NamedTemporaryFile

    target = Path(target)
    target.parent.mkdir(parents=True, exist_ok=True)
    with NamedTemporaryFile(dir=target.parent, delete=False) as handle:
        temporary = Path(handle.name)

    def records():
        for kind in FIELDS:
            with db.cursor(name=f"extract_{kind}", row_factory=dict_row) as cursor:
                cursor.execute(sql.SQL("SELECT * FROM {} ORDER BY id").format(table(kind)))
                for row in cursor:
                    yield canonical({"op": "r", "source": {"table": kind}, "after": row})

    try:
        write_lines(temporary, records())
        temporary.replace(target)
    finally:
        temporary.unlink(missing_ok=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("action", choices=("init", "apply", "snapshot"))
    parser.add_argument("path", type=Path, nargs="?")
    args = parser.parse_args()
    with connect() as db:
        if args.action == "init":
            initialize(db)
        elif args.action == "apply":
            with args.path.open(encoding="utf-8") as stream:
                print(sum(apply_event(db, json.loads(line)) for line in stream))
        else:
            snapshot(db, args.path)
