#!/bin/sh
set -eu

s3() {
  aws --endpoint-url "$S3_ENDPOINT" --cli-connect-timeout 2 --cli-read-timeout 3 "$@"
}

attempt=1
until s3 s3api list-buckets > /dev/null 2>&1; do
  if [ "$attempt" -eq 30 ]; then
    echo "S3 endpoint did not become ready" >&2
    exit 1
  fi
  attempt=$((attempt + 1))
  sleep 2
done

if ! s3 s3api head-bucket --bucket etl-lake > /dev/null 2>&1; then
  s3 s3api create-bucket --bucket etl-lake
fi
s3 s3 cp --recursive /sample-data/ s3://etl-lake/bronze/
