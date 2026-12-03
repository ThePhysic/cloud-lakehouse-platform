"""Render a refreshable carrier dashboard from the watermarked operational Delta feed."""

import argparse
from datetime import UTC, datetime
from html import escape
from pathlib import Path
from time import sleep

from pyspark.sql import Window
from pyspark.sql import functions as F

from lakehouse.runtime import session


def by_carrier(events):
    ordering = Window.partitionBy("source_system", "entity_id").orderBy(
        F.desc("entity_version"), F.asc("event_id")
    )
    current = (
        events.withColumn("rn", F.row_number().over(ordering))
        .where("rn=1 AND op='upsert'")
        .selectExpr(
            "payload['carrier_id'] AS carrier",
            "payload['status'] AS status",
            "to_timestamp(payload['delivered_at']) AS delivered",
            "to_timestamp(payload['promised_at']) AS promised",
            "event_time",
            "visible_at",
            "unix_millis(visible_at)-unix_millis(landed_at) AS processing_ms",
        )
    )
    return current.groupBy("carrier").agg(
        F.count("*").alias("shipments"),
        F.count_if(F.col("status") == "delivered").alias("completed"),
        F.count_if(F.col("delivered") <= F.col("promised")).alias("on_time"),
        F.date_format(F.max("event_time"), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("latest_event"),
        F.date_format(F.max("visible_at"), "yyyy-MM-dd'T'HH:mm:ss.SSSXXX").alias("latest_update"),
        F.expr("percentile_approx(processing_ms,0.95)").alias("processing_p95_ms"),
    )


def render(rows, path, refresh):
    def row(r):
        rate = f"{100 * r.on_time / r.completed:.1f}%" if r.completed else "—"
        cells = (
            r.carrier,
            r.shipments,
            r.completed,
            r.completed - r.on_time,
            rate,
            r.latest_event,
            r.latest_update,
            r.processing_p95_ms,
        )
        return "<tr>" + "".join("<td>" + escape(str(value)) + "</td>" for value in cells) + "</tr>"

    page = """<!DOCTYPE html><html lang="en"><head><meta charset="utf-8">
<meta name="viewport" content="width=device-width, initial-scale=1"><title>Shipment operations</title>"""
    if refresh:
        page += f'<meta http-equiv="refresh" content="{int(refresh)}">'
    page += """<style>body{font:16px/1.5 system-ui;margin:3vw auto;max-width:1150px;color:#173448;padding:1em}
h1{line-height:1.1}table{width:100%;border-collapse:collapse}td,th{text-align:left;padding:.6em;
border-bottom:1px solid #a5b6bd}th{background:#e8f0f2}section{overflow:auto}small{color:#385461}</style>
</head><body><h1>Shipment operations</h1><p>Latest accepted shipment status by carrier.
Events beyond the two-day watermark flow into the reconciled shipment product.</p><section>
<table><thead><tr><th>Carrier</th><th>Shipments</th><th>Delivered</th><th>Late deliveries</th>
<th>On time</th><th>Latest event (UTC)</th><th>Visible at (UTC)</th><th>Landing to visibility, p95 (ms)</th>
</tr></thead><tbody>"""
    page += "".join(row(r) for r in rows)
    page += (
        "</tbody></table></section><p><small>Rendered "
        + datetime.now(UTC).isoformat()
        + "</small></p></body></html>"
    )
    path.parent.mkdir(parents=True, exist_ok=True)
    temp = path.with_name(path.name + ".tmp")
    temp.write_text(page, encoding="utf-8")
    temp.replace(path)


def main():
    cli = argparse.ArgumentParser(description=__doc__)
    cli.add_argument("--lake", required=True)
    cli.add_argument("--html", type=Path, required=True)
    cli.add_argument("--refresh-seconds", type=int, default=0, help="Zero produces one snapshot")
    args = cli.parse_args()
    if args.refresh_seconds < 0:
        cli.error("refresh interval must be nonnegative")
    spark = session("P7 carrier operations")
    try:
        while True:
            source = spark.read.format("delta").load(args.lake + "/operational/shipment_events")
            render(by_carrier(source).orderBy("carrier").collect(), args.html, args.refresh_seconds)
            if not args.refresh_seconds:
                break
            sleep(args.refresh_seconds)
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
