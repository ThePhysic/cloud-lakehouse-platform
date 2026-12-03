"""Bounded input manifests and write-once S3 receipts shared by Lambda and operators."""

import base64
import json
import re
from datetime import date

from botocore.exceptions import ClientError


def digest_bytes(hex_digest):
    if not isinstance(hex_digest, str) or not re.fullmatch(r"[a-f0-9]{64}", hex_digest):
        raise ValueError("Invalid SHA-256 digest")
    return base64.b64encode(bytes.fromhex(hex_digest)).decode()


def put_once(s3, bucket, key, body, **options):
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=body, IfNoneMatch="*", **options)
        return True
    except ClientError as exc:
        if exc.response["Error"]["Code"] not in {"PreconditionFailed", "412"}:
            raise
        return False


def identity(manifest):
    digest = manifest["sha256"]
    digest_bytes(digest)
    day = manifest.get("as_of")
    if not isinstance(day, str) or date.fromisoformat(day).isoformat() != day:
        raise ValueError("Expected a canonical YYYY-MM-DD delivery day")
    if (
        manifest.get("key") != f"raw/{digest}.jsonl"
        or type(manifest.get("bytes")) is not int
        or manifest["bytes"] < 1
        or type(manifest.get("rows")) is not int
        or manifest["rows"] < 1
    ):
        raise ValueError("Invalid raw delivery")
    return digest


def read_json(s3, bucket, key):
    obj = s3.get_object(Bucket=bucket, Key=key)
    with obj["Body"] as stream:
        if obj["ContentLength"] > 65536:
            raise ValueError("Manifest exceeds size bound")
        return json.loads(stream.read())


def record_receipt(s3, bucket, manifest_key):
    manifest = read_json(s3, bucket, manifest_key)
    digest = identity(manifest)
    if manifest_key != f"deliveries/{manifest['as_of']}/{digest}.json":
        raise ValueError("Delivery key mismatch")
    head = s3.head_object(Bucket=bucket, Key=manifest["key"], ChecksumMode="ENABLED")
    if head["ContentLength"] != manifest["bytes"] or head.get("ChecksumSHA256") != digest_bytes(
        digest
    ):
        raise ValueError("Raw object size or checksum mismatch")
    body = json.dumps(manifest, sort_keys=True).encode()
    key = f"receipts/{manifest['as_of']}/{digest}.json"
    created = put_once(s3, bucket, key, body, ContentType="application/json")
    if not created and read_json(s3, bucket, key) != manifest:
        raise ValueError("Receipt identity collision")
    return key
