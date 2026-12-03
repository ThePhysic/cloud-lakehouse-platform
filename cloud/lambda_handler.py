"""An S3 delivery notification verifies metadata without launching billable compute."""

import os
from urllib.parse import unquote_plus

import boto3

try:
    from cloud.manifests import record_receipt
except ModuleNotFoundError:  # Terraform packages the two modules at the Lambda zip root.
    from manifests import record_receipt


def handler(event, context):
    bucket = os.environ["P7_BUCKET"]
    if event.get("Event") == "s3:TestEvent" and event.get("Bucket") == bucket:
        return {"receipts": []}
    s3 = boto3.client("s3")
    receipts = []
    for record in event["Records"]:
        if record["s3"]["bucket"]["name"] != bucket:
            raise ValueError("Unexpected bucket")
        key = unquote_plus(record["s3"]["object"]["key"])
        receipts.append(record_receipt(s3, bucket, key))
    return {"receipts": receipts}
