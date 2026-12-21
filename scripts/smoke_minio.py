import os
import sys
import uuid

import boto3
from botocore.client import Config
from botocore.exceptions import ClientError

ENDPOINT = os.getenv("MINIO_ENDPOINT", "http://localhost:9000")
USER = os.getenv("MINIO_ROOT_USER", "minioadmin")
PASSWORD = os.getenv("MINIO_ROOT_PASSWORD", "minioadmin123")
BUCKETS = ["bronze", "silver", "gold", "checkpoints"]

s3 = boto3.client(
    "s3",
    endpoint_url=ENDPOINT,
    aws_access_key_id=USER,
    aws_secret_access_key=PASSWORD,
    config=Config(signature_version="s3v4", s3={"addressing_style": "path"}),
    region_name="us-east-1",
)

for b in BUCKETS:
    try:
        s3.create_bucket(Bucket=b)
        print(f"created bucket {b}")
    except ClientError as e:
        if e.response["Error"]["Code"] not in ("BucketAlreadyOwnedByYou", "BucketAlreadyExists"):
            raise

found = {b["Name"] for b in s3.list_buckets()["Buckets"]}
missing = set(BUCKETS) - found
if missing:
    sys.exit(f"FAIL: missing buckets {missing}")

key = f"smoke/{uuid.uuid4()}.txt"
payload = b"hello lakehouse"
s3.put_object(Bucket="bronze", Key=key, Body=payload)
got = s3.get_object(Bucket="bronze", Key=key)["Body"].read()
s3.delete_object(Bucket="bronze", Key=key)

if got != payload:
    sys.exit("FAIL: roundtrip mismatch")
print("PASS: buckets exist and write/read/delete roundtrip works")