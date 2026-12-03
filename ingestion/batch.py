"""Local raw landing, contract quarantine, revision deduplication and extraction checkpoints."""

from __future__ import annotations

import argparse
import csv
import hashlib
import io
import json
import sqlite3
import time
from contextlib import closing
from http.client import IncompleteRead
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode
from urllib.request import Request, urlopen

from contracts.events import ContractError, validate
from sources.generate import write_lines

MAX_BYTES = 64 * 1024 * 1024


class DocumentError(ValueError):
    """The file cannot be decoded into a complete sequence of records."""


def open_landing(path):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    db = sqlite3.connect(path, timeout=30)
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA foreign_keys=ON")
    db.executescript("""
        CREATE TABLE IF NOT EXISTS raw(source TEXT, digest TEXT, format TEXT, content BLOB NOT NULL,
                                        PRIMARY KEY(source,digest));
        CREATE TABLE IF NOT EXISTS events(event_id TEXT PRIMARY KEY, system TEXT, kind TEXT,
            entity_id TEXT, revision INTEGER, document TEXT, source TEXT, digest TEXT, line INTEGER,
            UNIQUE(system,kind,entity_id,revision), FOREIGN KEY(source,digest) REFERENCES raw);
        CREATE TABLE IF NOT EXISTS quarantine(source TEXT, digest TEXT, line INTEGER, reason TEXT,
            PRIMARY KEY(source,digest,line), FOREIGN KEY(source,digest) REFERENCES raw);
        CREATE TABLE IF NOT EXISTS cursor(source TEXT PRIMARY KEY, generation TEXT NOT NULL, position INTEGER NOT NULL);
    """)
    return db


def rows(data, fmt):
    try:
        yield from _rows(data, fmt)
    except (ValueError, csv.Error, RecursionError) as exc:
        raise DocumentError("malformed_document") from exc


def _rows(data, fmt):
    if fmt == "jsonl":
        for i, line in enumerate(data.splitlines(), 1):
            try:
                yield i, json.loads(line)
            except (ValueError, RecursionError):
                yield i, None
    elif fmt == "json":
        value = json.loads(data)
        records = value.get("items") if isinstance(value, dict) else value
        if not isinstance(records, list):
            raise ValueError("expected_record_array")
        yield from enumerate(records, 1)
    elif fmt == "csv":
        reader = csv.DictReader(io.StringIO(data.decode("utf-8-sig"), newline=""), strict=True)
        if not reader.fieldnames or len(set(reader.fieldnames)) != len(reader.fieldnames):
            raise ValueError("missing_or_duplicate_header")
        for i, row in enumerate(reader, 1):
            try:
                if None in row or None in row.values():
                    raise ValueError("field_count")
                for field in ("schema_version", "entity_version"):
                    row[field] = int(row[field])
                row["payload"] = json.loads(row["payload"])
                yield i, row
            except (KeyError, TypeError, ValueError):
                yield i, None
    elif fmt == "parquet":
        import pyarrow.parquet as pq

        for i, row in enumerate(pq.read_table(io.BytesIO(data)).to_pylist(), 1):
            if isinstance(row.get("payload"), str):
                try:
                    row["payload"] = json.loads(row["payload"])
                except json.JSONDecodeError:
                    row = None
            yield i, row
    else:
        raise ValueError("unsupported_input_format")


def persist(db, source, data, fmt, expected_digest):
    digest = hashlib.sha256(data).hexdigest()
    if digest != expected_digest:
        raise ValueError("incomplete_or_changed_source")
    inserted = db.execute(
        "INSERT OR IGNORE INTO raw VALUES (?,?,?,?)", (source, digest, fmt, data)
    ).rowcount
    counts = {"accepted": 0, "duplicate": 0, "quarantined": 0, "duplicate_document": 1 - inserted}
    if not inserted:
        return counts
    db.execute("SAVEPOINT decode_document")
    try:
        persist_records(db, source, digest, data, fmt, counts)
    except DocumentError:
        db.execute("ROLLBACK TO decode_document")
        db.execute("INSERT INTO quarantine VALUES (?,?,0,'malformed_document')", (source, digest))
        counts.update(accepted=0, duplicate=0, quarantined=1)
    db.execute("RELEASE decode_document")
    return counts


def persist_records(db, source, digest, data, fmt, counts):
    for line, event in rows(data, fmt):
        try:
            event = validate(event)
            # Transport provenance is attached by each route and excluded from revision equality.
            business = {key: val for key, val in event.items() if key != "provenance"}
            business_doc = json.dumps(
                business, sort_keys=True, separators=(",", ":"), ensure_ascii=False
            )
            identity = (
                event["source_system"],
                event["entity_type"],
                event["entity_id"],
                event["entity_version"],
            )
            saved = db.execute(
                """SELECT document FROM events WHERE
                (system,kind,entity_id,revision)=(?,?,?,?) OR event_id=?""",
                (*identity, event["event_id"]),
            ).fetchall()
            if saved:
                if any(
                    row[0] != business_doc and validate(json.loads(row[0])) != business
                    for row in saved
                ):
                    raise ContractError("identity_or_revision_conflict")
                counts["duplicate"] += 1
                continue
            db.execute(
                "INSERT INTO events VALUES (?,?,?,?,?,?,?,?,?)",
                (event["event_id"], *identity, business_doc, source, digest, line),
            )
            counts["accepted"] += 1
        except ContractError as exc:
            db.execute("INSERT INTO quarantine VALUES (?,?,?,?)", (source, digest, line, str(exc)))
            counts["quarantined"] += 1


def ingest_file(db, source, path, digest):
    path = Path(path)
    if path.suffix.lower() not in (".jsonl", ".json", ".csv", ".parquet"):
        raise ValueError("uncommitted_or_unsupported_file")
    with path.open("rb") as handle:
        data = handle.read(MAX_BYTES + 1)
    if len(data) > MAX_BYTES:
        raise ValueError("split_file_into_manifested_parts")
    with db:
        return persist(db, source, data, path.suffix.lower()[1:], digest)


def fetch_page(url, token, retries=3):
    request = Request(url)
    if token:
        request.add_unredirected_header("Authorization", f"Bearer {token}")
    for attempt in range(retries + 1):
        try:
            with urlopen(request, timeout=15) as response:
                data = response.read(MAX_BYTES + 1)
                if len(data) > MAX_BYTES:
                    raise ValueError("page_too_large")
                length = response.headers.get("Content-Length")
                if length is not None and int(length) > len(data):
                    raise IncompleteRead(data, int(length) - len(data))
                return data
        except HTTPError as exc:
            if exc.code not in (429, 500, 502, 503, 504) or attempt == retries:
                raise
            delay = exc.headers.get("Retry-After", "")
            time.sleep(min(30, int(delay)) if delay.isdigit() else 0.25 * 2**attempt)
        except (TimeoutError, URLError, ConnectionError, IncompleteRead):
            if attempt == retries:
                raise
            time.sleep(0.25 * 2**attempt)


def ingest_api(db, source, endpoint, token=None, limit=100, max_pages=None):
    """Each page and its cursor commit together. Cursors address an append-only stream generation."""
    pages = 0
    if limit < 1 or limit > 1000:
        raise ValueError("invalid_page_limit")
    while max_pages is None or pages < max_pages:
        previous = db.execute(
            "SELECT generation,position FROM cursor WHERE source=?", (source,)
        ).fetchone()
        generation, pos = previous or ("", 0)
        query = urlencode({"cursor": pos, "limit": limit, "generation": generation})
        data = fetch_page(f"{endpoint}?{query}", token)
        page = json.loads(data)
        if not isinstance(page, dict) or not isinstance(page.get("items"), list):
            raise TypeError("malformed_page")
        new_generation, next_pos = page.get("next_generation"), page.get("next")
        if (
            not isinstance(new_generation, str)
            or not new_generation
            or page.get("generation") != generation
        ):
            raise ValueError("source_generation_changed")
        if (
            type(next_pos) is not int
            or next_pos != pos + len(page["items"])
            or len(page["items"]) > limit
        ):
            raise ValueError("invalid_page_boundary")
        if type(page.get("has_more")) is not bool or (page["has_more"] and next_pos <= pos):
            raise ValueError("nonprogressing_page")
        with db:
            db.execute("BEGIN IMMEDIATE")
            current = db.execute(
                "SELECT generation,position FROM cursor WHERE source=?", (source,)
            ).fetchone()
            if current != previous:
                continue
            persist(db, source, data, "json", hashlib.sha256(data).hexdigest())
            db.execute(
                "INSERT OR REPLACE INTO cursor VALUES (?,?,?)", (source, new_generation, next_pos)
            )
        pages += 1
        if not page["has_more"]:
            break
    return pages


if __name__ == "__main__":
    import os

    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--landing", type=Path, required=True)
    subs = parser.add_subparsers(dest="command", required=True)
    file = subs.add_parser("file")
    file.add_argument("--source", required=True)
    file.add_argument("--path", required=True, type=Path)
    file.add_argument("--sha256", required=True)
    api = subs.add_parser("api")
    api.add_argument("--source", required=True)
    api.add_argument("--url", required=True)
    export = subs.add_parser("export")
    export.add_argument("--path", type=Path, required=True)
    args = parser.parse_args()
    with closing(open_landing(args.landing)) as conn:
        if args.command == "file":
            print(ingest_file(conn, args.source, args.path, args.sha256))
        elif args.command == "api":
            print(ingest_api(conn, args.source, args.url, os.getenv("P7_API_TOKEN")))
        else:
            write_lines(
                args.path,
                (
                    json.loads(row[0])
                    for row in conn.execute("SELECT document FROM events ORDER BY rowid")
                ),
            )
