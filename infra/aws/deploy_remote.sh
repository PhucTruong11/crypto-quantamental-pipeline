#!/usr/bin/env bash
# Safe, incremental remote deploy script for AWS Lightsail 0.01 (4 GB RAM / 2 vCPU).
# Invoked by GitHub Actions (.github/workflows/deploy-aws.yml) over SSH as ubuntu.
set -euo pipefail

REPO_DIR="${CRYPTO_QUANT_REPO:-/home/ubuntu/crypto-quant}"
STATE_ROOT="${AWS_STATE_ROOT:-/srv/crypto-quant}"
COMPOSE="docker compose -p quant-aws --env-file ${STATE_ROOT}/compose.env -f ${REPO_DIR}/infra/aws/compose.yaml"
LOCK_FILE="/tmp/crypto-quant-deploy.lock"
FORCE_REBUILD="${FORCE_REBUILD:-none}"
TARGET_SHA="${TARGET_SHA:-}"

exec 9>"${LOCK_FILE}"
flock -n 9 || { echo "Another deploy is already running; exiting." >&2; exit 1; }

cd "${REPO_DIR}"
OLD_SHA="$(git rev-parse HEAD)"
git fetch origin main --quiet
git checkout main --quiet
if [[ -n "${TARGET_SHA}" ]]; then
  git merge-base --is-ancestor "${TARGET_SHA}" origin/main
  git merge --ff-only "${TARGET_SHA}" --quiet
else
  git pull --ff-only origin main --quiet
fi
NEW_SHA="$(git rev-parse HEAD)"
chmod +x infra/aws/backup_s3.sh infra/aws/deploy_remote.sh 2>/dev/null || true

CHANGED="$(git diff --name-only "${OLD_SHA}" "${NEW_SHA}" || true)"
echo "Deploy commit: ${OLD_SHA:0:7} -> ${NEW_SHA:0:7} (force=${FORCE_REBUILD})"

NEED_RUNTIME=0
NEED_WEB=0
NEED_AIRFLOW=0
NEED_COMPOSE=0

if [[ -n "${CHANGED}" ]]; then
  echo "${CHANGED}" | grep -Eq '^(Dockerfile|requirements\.txt|src/|dbt/|config/|sql/|infra/runtime/)' && NEED_RUNTIME=1 || true
  echo "${CHANGED}" | grep -Eq '^(web/|dashboard/data\.py|infra/runtime/db\.py)' && NEED_WEB=1 || true
  echo "${CHANGED}" | grep -Eq '^infra/aws/Dockerfile\.airflow$' && NEED_AIRFLOW=1 || true
  echo "${CHANGED}" | grep -Eq '^(infra/aws/(compose\.yaml|Caddyfile|prometheus\.yml|resources\.json|budget_docker\.py|platform_resource_policy\.py)|infra/compact/|infra/dags/)' && NEED_COMPOSE=1 || true
fi

case "${FORCE_REBUILD}" in
  none|"") ;;
  runtime) NEED_RUNTIME=1 ;;
  web)     NEED_WEB=1 ;;
  airflow) NEED_AIRFLOW=1 ;;
  all)     NEED_RUNTIME=1; NEED_WEB=1; NEED_AIRFLOW=1; NEED_COMPOSE=1 ;;
  *) echo "Invalid FORCE_REBUILD value: ${FORCE_REBUILD}" >&2; exit 2 ;;
esac

echo "Plan: runtime=${NEED_RUNTIME} web=${NEED_WEB} airflow=${NEED_AIRFLOW} compose=${NEED_COMPOSE}"
if (( NEED_RUNTIME + NEED_WEB + NEED_AIRFLOW + NEED_COMPOSE == 0 )); then
  echo "Docs/tests/scripts-only change -> skipping image builds and container restarts."
  exit 0
fi

# Wait up to 5 minutes so an active Airflow batch container is never interrupted mid-run.
WAITED=0
while true; do
  ACTIVE="$(docker ps -q --filter 'label=com.airflow.project=crypto_quant')"
  if [[ -z "${ACTIVE}" ]]; then
    break
  fi
  if (( WAITED >= 300 )); then
    echo "Timed out waiting for active crypto_quant batch container to finish." >&2
    exit 3
  fi
  echo "Active batch container detected; waiting 10s (${WAITED}s/300s)..."
  sleep 10
  WAITED=$((WAITED + 10))
done

if (( NEED_RUNTIME == 1 )); then
  echo "Building crypto-quant-runtime:aws-v1..."
  docker build -t crypto-quant-runtime:aws-v1 .
fi
if (( NEED_WEB == 1 )); then
  echo "Building crypto-quant-web:aws-v1..."
  docker build -f web/Dockerfile -t crypto-quant-web:aws-v1 .
fi
if (( NEED_AIRFLOW == 1 )); then
  echo "Building crypto-quant-airflow:aws-v1..."
  docker build -f infra/aws/Dockerfile.airflow -t crypto-quant-airflow:aws-v1 .
fi

$COMPOSE --profile p8-scheduler up -d

echo "Verifying web /api/health..."
sleep 2
curl --retry 20 --retry-delay 2 --retry-all-errors --max-time 5 -fsS http://127.0.0.1:3001/api/health
echo ""

if (( NEED_WEB == 1 || NEED_COMPOSE == 1 )); then
  echo "Warming up /api/dashboard cache (gzip + ETag 304)..."
  $COMPOSE run --rm --no-deps -v "${REPO_DIR}/infra/aws:/app/infra/aws:ro" \
    bootstrap python -m infra.aws.ops warmup --url http://web:8000
fi

docker image prune -f >/dev/null || true
echo "Deploy succeeded: ${NEW_SHA:0:7}"
