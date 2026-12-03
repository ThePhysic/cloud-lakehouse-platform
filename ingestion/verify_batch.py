"""Compare a complete replay with one incremental interval on the same synthetic history."""

import argparse
import hashlib
import json
import platform
import sqlite3
import statistics
import sys
import time
from contextlib import closing
from pathlib import Path
from tempfile import TemporaryDirectory

from ingestion.batch import ingest_file, open_landing
from sources.generate import generate


def materialize(db):
    # Includes all version identities and payloads. A checksum over just totals could miss a swapped payment.
    value = hashlib.sha256()
    for (row,) in db.execute("SELECT document FROM events ORDER BY system,kind,entity_id,revision"):
        value.update(row.encode() + b"\n")
    return value.hexdigest()


def load(db, path):
    sha256 = hashlib.sha256(path.read_bytes()).hexdigest()
    start = time.perf_counter()
    counts = ingest_file(db, "source-feed", path, sha256)
    return time.perf_counter() - start, counts


def experiment(scale=300, repeats=3):
    if repeats < 1:
        raise ValueError("repeats must be positive")
    with TemporaryDirectory() as run:
        run = Path(run)
        generate(run, scale=scale)
        complete = run / "events.jsonl"
        lines = complete.read_bytes().splitlines(keepends=True)
        boundary = len(lines) * 9 // 10
        prefix, delta = run / "prefix.jsonl", run / "delta.jsonl"
        prefix.write_bytes(b"".join(lines[:boundary]))
        delta.write_bytes(b"".join(lines[boundary:]))
        full_times, incremental_times = [], []
        for i in range(repeats):
            with (
                closing(open_landing(run / f"incremental{i}.sqlite")) as inc,
                closing(open_landing(run / f"full{i}.sqlite")) as full,
            ):
                load(inc, prefix)
                # Alternate execution order so one comparison does not always get warmer file pages.
                if i % 2 == 0:
                    full_time, full_stats = load(full, complete)
                    inc_time, inc_stats = load(inc, delta)
                else:
                    inc_time, inc_stats = load(inc, delta)
                    full_time, full_stats = load(full, complete)
                digest = materialize(full)
                if (
                    materialize(inc) != digest
                    or full_stats["quarantined"]
                    or inc_stats["quarantined"]
                ):
                    raise AssertionError("incremental ledger differs from complete extraction")
                full_times.append(full_time)
                incremental_times.append(inc_time)
        full_median = statistics.median(full_times)
        inc_median = statistics.median(incremental_times)
        return {
            "seed": 42,
            "scale": scale,
            "repetitions": repeats,
            "platform": platform.platform(),
            "python": sys.version.split()[0],
            "sqlite": sqlite3.sqlite_version,
            "full": {
                "rows": len(lines),
                "bytes": complete.stat().st_size,
                "seconds": full_times,
                "median_rows_per_second": round(len(lines) / full_median, 1),
            },
            "incremental": {
                "rows": len(lines) - boundary,
                "bytes": delta.stat().st_size,
                "seconds": incremental_times,
                "median_rows_per_second": round((len(lines) - boundary) / inc_median, 1),
            },
            "equal_revision_digest": digest,
            "cache": "new databases per trial; OS file cache retained",
            "boundary": "read and hash input inside ingest_file, validate, insert immutable raw and revisions, commit; producer digest calculation excluded",
        }


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--scale", type=int, default=300)
    parser.add_argument("--repeats", type=int, default=3)
    parser.add_argument("--report", type=Path, required=True)
    args = parser.parse_args()
    result = experiment(args.scale, args.repeats)
    args.report.write_text(json.dumps(result, indent=2) + "\n", encoding="utf-8")
