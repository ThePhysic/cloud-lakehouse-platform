"""Run bounded catch-up from Kafka or a directory containing only landed JSONL files."""

import argparse
import json
import os
from pathlib import Path

from lakehouse.products import publish
from lakehouse.runtime import session
from lakehouse.stream import process


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--mode", choices=("catchup", "live", "publish"), default="catchup")
    source = parser.add_mutually_exclusive_group()
    source.add_argument("--input", help="Directory with immutable, atomically landed *.jsonl files")
    source.add_argument("--kafka", help="Reachable bootstrap host:port for p7.events")
    parser.add_argument("--output", required=True, help="New or existing durable lakehouse root")
    parser.add_argument("--cutoff")
    parser.add_argument(
        "--oracle", type=Path, help="Independent source controls for the exact cutoff"
    )
    parser.add_argument(
        "--progress", type=Path, help="Optional driver-local Spark progress JSON file"
    )
    parser.add_argument(
        "--kafka-options-env",
        help="Environment variable with Spark Kafka authentication options as JSON",
    )
    args = parser.parse_args()
    if args.mode != "publish" and not (args.input or args.kafka):
        parser.error("catchup and live require --input or --kafka")
    if args.mode != "live" and not (args.cutoff and args.oracle):
        parser.error("catchup and publish require --cutoff and --oracle")
    options = json.loads(os.environ[args.kafka_options_env]) if args.kafka_options_env else {}
    spark = session("P7 logistics catch-up", kafka=bool(args.kafka))
    try:
        if args.mode != "publish":
            progress = process(
                spark,
                args.output,
                input_path=args.input,
                kafka=args.kafka,
                kafka_options=options,
                continuous=args.mode == "live",
            )
            if args.mode == "live":
                return
            if args.progress:
                args.progress.write_text(json.dumps(progress, default=str, indent=2) + "\n")
        oracle = json.loads(args.oracle.read_text(encoding="utf-8"))
        print(json.dumps(publish(spark, args.output, args.cutoff, oracle)))
    finally:
        spark.stop()


if __name__ == "__main__":
    main()
