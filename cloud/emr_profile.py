"""EMR Serverless spark-submit entry point. Inspect only files in one Glue COPY manifest."""

import argparse
import json
from urllib.parse import urlparse

import boto3
from pyspark.sql import SparkSession


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--manifest", required=True)
    args = parser.parse_args()
    source = urlparse(args.manifest)
    obj = boto3.client("s3").get_object(Bucket=source.netloc, Key=source.path.lstrip("/"))
    with obj["Body"] as body:
        paths = [entry["url"] for entry in json.load(body)["entries"]]
    spark = SparkSession.builder.appName("p7-cdc-profile").getOrCreate()
    events = spark.read.parquet(*paths)
    result = events.groupBy("entity_type", "op").count()
    result.explain("formatted")
    for row in result.orderBy("entity_type", "op").collect():
        print(json.dumps(row.asDict()))


if __name__ == "__main__":
    main()
