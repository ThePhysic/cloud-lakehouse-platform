import hashlib
import io
import json

import pytest
from botocore.exceptions import ClientError

from cloud.glue_job import normalize
from cloud.manifests import digest_bytes, record_receipt
from cloud.stage import stage
from cloud.workflow import wait_until
from sources.generate import generate


class MemoryS3:
    def __init__(self):
        self.objects = {}

    def put_object(self, Bucket, Key, Body, IfNoneMatch, **options):
        assert IfNoneMatch == "*"
        if Key in self.objects:
            raise ClientError(
                {"Error": {"Code": "PreconditionFailed", "Message": "exists"}}, "PutObject"
            )
        data = Body.read() if hasattr(Body, "read") else Body
        self.objects[Key] = (data, options)

    def get_object(self, Bucket, Key):
        data, _ = self.objects[Key]
        return {"Body": io.BytesIO(data), "ContentLength": len(data)}

    def head_object(self, Bucket, Key, ChecksumMode):
        data, _ = self.objects[Key]
        return {
            "ContentLength": len(data),
            "ChecksumSHA256": digest_bytes(hashlib.sha256(data).hexdigest()),
        }


def test_duplicate_notification_and_corrupt_raw(tmp_path):
    file = tmp_path / "events.jsonl"
    file.write_bytes(b"{}\n{}\n")
    storage = MemoryS3()
    key = stage(storage, file, "test", "2025-03-31")
    receipt = record_receipt(storage, "test", key)
    assert stage(storage, file, "test", "2025-03-31") == key
    assert record_receipt(storage, "test", key) == receipt
    assert len(storage.objects) == 3
    raw_key = json.loads(storage.objects[receipt][0])["key"]
    storage.objects[raw_key] = (b"[]\n[]\n", {})
    with pytest.raises(ValueError, match="checksum"):
        record_receipt(storage, "test", key)


def test_glue_enforces_shared_contract_without_exposing_payload(tmp_path):
    generate(tmp_path, seed=2, scale=3)
    records = (tmp_path / "events.jsonl").read_text().splitlines()
    assert all(normalize(record)[0] for record in records)
    event = json.loads(records[0])
    event["schema_version"] = 999
    ok, (digest, code) = normalize(json.dumps(event))
    assert not ok and len(digest) == 64 and code == "unsupported_schema_version"
    assert normalize("{bad private payload")[1][1] == "invalid_json"


def test_managed_terminal_failure_propagates():
    with pytest.raises(RuntimeError, match="FAILED"):
        wait_until(lambda: "FAILED", {"RUNNING"}, "SUCCEEDED", 0)
