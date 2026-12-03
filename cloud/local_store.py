"""Exercise the production S3 delivery functions against a disposable local SeaweedFS process."""

import argparse
import hashlib
import json
import os
import secrets
import subprocess
import time
from pathlib import Path

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError, EndpointConnectionError, ConnectionClosedError

from cloud.manifests import read_json, record_receipt
from cloud.stage import stage


IMAGE = "chrislusf/seaweedfs:4.27"
BUCKET = "p7-local-fixtures"


def check(events, as_of):
    key_id, secret = secrets.token_hex(12), secrets.token_hex(32)
    env = dict(os.environ, AWS_ACCESS_KEY_ID=key_id, AWS_SECRET_ACCESS_KEY=secret, S3_BUCKET=BUCKET)
    container = subprocess.check_output(
        [
            "docker",
            "run",
            "--rm",
            "--detach",
            "--publish",
            "127.0.0.1::8333",
            "--env",
            "AWS_ACCESS_KEY_ID",
            "--env",
            "AWS_SECRET_ACCESS_KEY",
            "--env",
            "S3_BUCKET",
            IMAGE,
        ],
        env=env,
        text=True,
    ).strip()
    try:
        bind = subprocess.check_output(["docker", "port", container, "8333/tcp"], text=True).strip()
        if bind.split(":")[0] != "127.0.0.1":
            raise RuntimeError("Expected loopback object storage endpoint")
        client = boto3.client(
            "s3",
            endpoint_url="http://" + bind,
            region_name="us-east-1",
            aws_access_key_id=key_id,
            aws_secret_access_key=secret,
            config=Config(connect_timeout=1, read_timeout=3, retries={"max_attempts": 1}),
        )
        for _ in range(60):
            try:
                client.head_bucket(Bucket=BUCKET)
                break
            except (ClientError, EndpointConnectionError, ConnectionClosedError):
                time.sleep(1)
        else:
            raise RuntimeError("Local bucket did not become ready")
        delivery = stage(client, events, BUCKET, as_of)
        receipt = record_receipt(client, BUCKET, delivery)
        if (
            stage(client, events, BUCKET, as_of) != delivery
            or record_receipt(client, BUCKET, delivery) != receipt
        ):
            raise AssertionError("Duplicate notification changed the delivery identity")
        raw = read_json(client, BUCKET, receipt)
        remote = client.get_object(Bucket=BUCKET, Key=raw["key"])
        with remote["Body"] as body:
            digest = hashlib.file_digest(body, "sha256").hexdigest()
        keys = client.list_objects_v2(Bucket=BUCKET)["KeyCount"]
        if raw["sha256"] != digest or keys != 3:
            raise AssertionError("Object store replay did not preserve expected contents")
        return {
            "runtime": IMAGE,
            "requests": "two uploads, two receipt invocations, one raw readback",
            "sha256": digest,
            "objects": keys,
            "event_rows": raw["rows"],
            "source_bytes": raw["bytes"],
        }
    finally:
        subprocess.run(["docker", "stop", container], stdout=subprocess.DEVNULL, check=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path)
    parser.add_argument("--as-of", default="2025-03-31")
    parser.add_argument("--report", type=Path)
    args = parser.parse_args()
    result = json.dumps(check(args.events, args.as_of), indent=2) + "\n"
    if args.report:
        args.report.write_text(result, encoding="utf-8")
    print(result)
