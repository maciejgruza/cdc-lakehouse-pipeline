#!/bin/sh
# Create the data lake bucket. Safe to run repeatedly.
# docker compose runs this automatically (service "minio-init"). By hand:
#   docker compose run --rm minio-init
set -eu
mc alias set lake "$MINIO_URL" "$MINIO_ROOT_USER" "$MINIO_ROOT_PASSWORD" >/dev/null
mc mb --ignore-existing "lake/$BUCKET"
mc ls lake
