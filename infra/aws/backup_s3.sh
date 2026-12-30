#!/usr/bin/env bash
# Daily off-VM DR backup helper for P8 AWS Lightsail:
# 1. Acquires a non-overlapping lock so concurrent runs cannot collide.
# 2. Runs Backup v2 (lake + DuckDB) + pg_dump -Fc (--keep-last 1 on VM SSD).
# 3. Verifies SHA-256 manifest before uploading a single encrypted .tar.gz to S3.
set -euo pipefail

REPO_DIR="${CRYPTO_QUANT_REPO:-/home/ubuntu/crypto-quant}"
STATE_ROOT="${AWS_STATE_ROOT:-/srv/crypto-quant}"
OUT_DIR="${STATE_ROOT}/full-dr"
OPS_PYTHON="${OPS_PYTHON:-/home/ubuntu/ops-venv/bin/python}"
S3_BUCKET="${AWS_DR_S3_BUCKET:?Set AWS_DR_S3_BUCKET (e.g. crypto-quant-dr-ap-south-1-...)}"
S3_PREFIX="${AWS_DR_S3_PREFIX:-aws-dr}"
LOCK_FILE="${STATE_ROOT}/.dr-backup.lock"

exec 9>"${LOCK_FILE}"
flock -n 9 || { echo "DR backup already running; skipping." >&2; exit 0; }

cd "${REPO_DIR}"
"${OPS_PYTHON}" -m infra.aws.ops backup --root "${STATE_ROOT}" --out "${OUT_DIR}" --keep-last 1
LATEST="$(ls -1d "${OUT_DIR}"/backup_* | sort | tail -1)"
"${OPS_PYTHON}" -m infra.aws.ops verify-backup --bundle "${LATEST}"

BUNDLE_NAME="$(basename "${LATEST}")"
ARCHIVE="/tmp/${BUNDLE_NAME}.tar.gz"
trap 'rm -f "${ARCHIVE}"' EXIT
tar -czf "${ARCHIVE}" -C "${OUT_DIR}" "${BUNDLE_NAME}"
aws s3 cp "${ARCHIVE}" "s3://${S3_BUCKET}/${S3_PREFIX}/${BUNDLE_NAME}.tar.gz" --sse AES256 --only-show-errors
echo "Uploaded verified DR archive: s3://${S3_BUCKET}/${S3_PREFIX}/${BUNDLE_NAME}.tar.gz"
