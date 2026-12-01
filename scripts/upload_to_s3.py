import os
from pathlib import Path
import boto3
from botocore.exceptions import ClientError

endpoint = os.environ.get("S3_ENDPOINT")  # unset = real AWS S3
bucket = os.environ.get("S3_BUCKET", "nyc-taxi")
s3 = boto3.client(
    "s3",
    endpoint_url=endpoint,
    aws_access_key_id=os.environ["S3_KEY"],
    aws_secret_access_key=os.environ["S3_SECRET"],
    region_name="us-east-1",
)
try:
    s3.head_bucket(Bucket=bucket)
except ClientError:
    s3.create_bucket(Bucket=bucket)

root = Path("output/trips_by_date")
files = [p for p in root.rglob("*") if p.is_file()]
for p in files:
    s3.upload_file(str(p), bucket, "spark/trips_by_date/" + p.relative_to(root).as_posix())
print(len(files), "files,", round(sum(p.stat().st_size for p in files) / 1e6, 1), "MB uploaded")
