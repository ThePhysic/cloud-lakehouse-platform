"""Compare equivalent date-filtered carrier queries on three physical file layouts."""

import argparse
import json
import os
import platform
import statistics
import tempfile
from pathlib import Path
from time import perf_counter

import duckdb


def measure(work, rows, repeats):
    if rows < 365 or repeats < 2:
        raise ValueError("Use at least one year of observations and two measured repetitions")
    work.mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(dir=work) as scratch, duckdb.connect() as con:
        path = Path(scratch)
        con.execute("set threads=2")
        con.execute(
            """create table shipments as select i as shipment_id, (i % 23)::int as carrier_id,
            date '2025-01-01' + (i % 365)::integer as day,
            (((i * 19) % 79) + 1)::integer as cost_dollars,
            ((i % 365) // 31)::int as period from range(?) r(i)""",
            [rows],
        )
        scans = {}
        for kind, dest, fmt, scan in [
            ("csv", "all.csv", "format csv,header true", "read_csv_auto"),
            ("parquet", "all.parquet", "format parquet,compression zstd", "read_parquet"),
            (
                "date_partitioned",
                "periods",
                "format parquet,compression zstd,partition_by(period)",
                "read_parquet",
            ),
        ]:
            location = path / dest
            uri = location.as_posix().replace("'", "''")
            con.execute(f"copy shipments to '{uri}' ({fmt})")
            files = sorted(location.rglob("*.parquet")) if location.is_dir() else [location]
            glob = uri + "/**/*.parquet" if location.is_dir() else uri
            scans[kind] = (f"{scan}('{glob}')", len(files), sum(p.stat().st_size for p in files))
        results = {}
        for kind, (scan, count, size) in scans.items():
            query = f"select carrier_id,count(*),sum(cost_dollars) from {scan} where period=5 group by 1 order by 1"
            expected = con.execute(query.replace(scan, "shipments")).fetchall()
            samples = []
            for repetition in range(repeats + 1):
                start = perf_counter()
                actual = con.execute(query).fetchall()
                elapsed = perf_counter() - start
                if actual != expected:
                    raise ValueError("Physical layout changed analytical results")
                if repetition:
                    samples.append(round(elapsed, 6))
            results[kind] = dict(
                file_count=count,
                stored_bytes=size,
                records_returned=len(expected),
                median_seconds=statistics.median(samples),
                seconds=samples,
            )
        return dict(
            rows=rows,
            repeats=repeats,
            warmups=1,
            cache="warm OS cache, one DuckDB connection",
            distribution="cyclic synthetic day, carrier and cost; one year, 12 time partitions",
            python=platform.python_version(),
            duckdb=duckdb.__version__,
            threads=2,
            hardware=platform.processor() or platform.machine(),
            logical_cpus=os.cpu_count(),
            results=results,
        )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--work", type=Path, default=Path(".p7/layout"))
    parser.add_argument("--rows", type=int, default=300000)
    parser.add_argument("--repeats", type=int, default=5)
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    payload = json.dumps(measure(args.work, args.rows, args.repeats), indent=2) + "\n"
    if args.report:
        args.report.write_text(payload, encoding="utf-8")
    print(payload)
