"""Upload one content-addressed synthetic data delivery; Lambda creates its receipt."""

import argparse
import hashlib
import json
from pathlib import Path

import boto3

from cloud.manifests import digest_bytes, identity, put_once, read_json


def stage(s3, path, bucket, as_of):
    with path.open("rb") as file:
        digest = hashlib.file_digest(file, "sha256").hexdigest()
        file.seek(0)
        rows = sum(1 for _ in file)
        size = file.tell()
        manifest = dict(
            key=f"raw/{digest}.jsonl", bytes=size, rows=rows, sha256=digest, as_of=as_of
        )
        identity(manifest)
        file.seek(0)
        put_once(s3, bucket, manifest["key"], file, ChecksumSHA256=digest_bytes(digest))
    key = f"deliveries/{as_of}/{digest}.json"
    if not put_once(
        s3,
        bucket,
        key,
        json.dumps(manifest, sort_keys=True).encode(),
        ContentType="application/json",
    ):
        if read_json(s3, bucket, key) != manifest:
            raise ValueError("Existing delivery differs")
    return key


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("events", type=Path)
    parser.add_argument("--bucket", required=True)
    parser.add_argument("--as-of", required=True)
    args = parser.parse_args()
    print(stage(boto3.client("s3"), args.events, args.bucket, args.as_of))
