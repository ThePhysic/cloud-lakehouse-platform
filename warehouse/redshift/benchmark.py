"""Measure Redshift replicated and automatically distributed joins on the same release."""

import argparse
import json
import time
from contextlib import closing

from warehouse.redshift.load import connect


def measure(repeats):
    if repeats < 2:
        raise ValueError("use at least two repetitions")
    report = {
        "engine": "Amazon Redshift",
        "result_cache": "off",
        "repeats": repeats,
        "plans": {},
        "trials": [],
    }
    with closing(connect()) as conn, conn.cursor() as cur:
        cur.execute("set enable_result_cache_for_session to off")
        cur.execute("select version()")
        report["version"] = cur.fetchone()[0]
        cur.execute("select release_id,as_of from p7_reporting.publication")
        report["publication"] = [str(x) for x in cur.fetchone()]
        for style in ("even", "all"):
            cur.execute(
                f"create temp table loc_{style} diststyle {style} as select * from p7_reporting.locations"
            )
            cur.execute(f"analyze loc_{style}")
        reference = None
        for i in range(repeats):
            for style in ("all", "even") if i % 2 else ("even", "all"):
                query = (
                    "select l.state_code,count(*) from p7_reporting.visits v "
                    f"join loc_{style} l on l.location_id=v.location_id group by l.state_code order by l.state_code"
                )
                if style not in report["plans"]:
                    cur.execute("explain " + query)
                    report["plans"][style] = [r[0] for r in cur.fetchall()]
                start = time.perf_counter()
                cur.execute(query)
                result = cur.fetchall()
                report["trials"].append({"layout": style, "seconds": time.perf_counter() - start})
                if reference is not None and result != reference:
                    raise ValueError("warehouse benchmark changed business results")
                reference = result
    return report


if __name__ == "__main__":
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--repeats", type=int, default=3)
    print(json.dumps(measure(cli.parse_args().repeats), indent=2))
