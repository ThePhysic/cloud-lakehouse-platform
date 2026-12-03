import hashlib
import io
import json

import pytest
from botocore.exceptions import ClientError

from cloud.glue_job import normalize
from cloud.manifests import digest_bytes, record_receipt
from cloud.stage import stage
from cloud.workflow import wait_until
from cloud.lambda_handler import handler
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


def test_delivery_rejects_noncanonical_date_before_upload(tmp_path):
    events = tmp_path / "events"
    events.write_bytes(b"{}\n")
    s3 = MemoryS3()
    with pytest.raises(ValueError, match="YYYY-MM-DD"):
        stage(s3, events, "test", "20250331")
    assert not s3.objects


def test_s3_notification_configuration_probe(monkeypatch):
    monkeypatch.setenv("P7_BUCKET", "example")
    assert handler({"Event": "s3:TestEvent", "Bucket": "example"}, None) == {"receipts": []}


def test_databricks_retry_reattaches_and_advances_only_after_terminal_failure(monkeypatch):
    from datetime import date
    from types import SimpleNamespace
    from unittest.mock import Mock
    from databricks.sdk.service.jobs import RunResultState
    from cloud.workflow import databricks_run

    jobs = Mock()
    state = {}
    keys = []

    def submit(*, job_id, job_parameters, idempotency_token):
        assert job_parameters["cutoff"].endswith("23:59:59.999999Z")
        keys.append(idempotency_token)
        waiter = Mock()
        outcome = state.setdefault(idempotency_token, TimeoutError("poll timed out"))
        if isinstance(outcome, Exception):
            waiter.result.side_effect = outcome
        else:
            waiter.result.return_value = SimpleNamespace(
                run_id=7, state=SimpleNamespace(result_state=outcome)
            )
        return waiter

    jobs.run_now.side_effect = submit
    monkeypatch.setattr("databricks.sdk.WorkspaceClient", lambda: SimpleNamespace(jobs=jobs))
    monkeypatch.setenv("P7_DATABRICKS_JOB", "23")
    monkeypatch.setenv("P7_CONTROLS_VOLUME", "/Volumes/example")
    args = (date(2025, 3, 31), "a" * 64, "dag_run")
    with pytest.raises(TimeoutError):
        databricks_run(*args, 1)
    with pytest.raises(TimeoutError):
        databricks_run(*args, 2)
    assert len(set(keys)) == 1
    state[keys[0]] = RunResultState.FAILED
    with pytest.raises(TimeoutError):
        databricks_run(*args, 2)
    assert keys[-1] != keys[0]
    state[keys[-1]] = RunResultState.SUCCESS
    databricks_run(*args, 2)
    assert len(state) == 2
