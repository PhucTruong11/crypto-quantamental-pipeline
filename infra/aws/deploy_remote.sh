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
MARKER="${STATE_ROOT}/last-successful-deploy"
git fetch origin main --quiet
NEW_SHA="$(git rev-parse origin/main)"
[[ "${TARGET_SHA:-$NEW_SHA}" == "$NEW_SHA" ]] || { echo "Superseded deployment"; exit 1; }
OLD_SHA="$(git rev-parse HEAD)"
if [[ -s "$MARKER" && ! -f "$MARKER.pending" ]]; then
  OLD_SHA="$(cat "$MARKER")"
  [[ "$OLD_SHA" =~ ^[0-9a-f]{40}$ ]] || exit 1
else
  # First deploy or an interrupted build must reconcile all images.
  FORCE_REBUILD=all
fi
CHANGED="$(git diff --name-only "$OLD_SHA" "$NEW_SHA")"
echo "Deploy commit: ${OLD_SHA:0:7} -> ${NEW_SHA:0:7} (force=${FORCE_REBUILD})"

NEED_RUNTIME=0
NEED_WEB=0
NEED_AIRFLOW=0
NEED_COMPOSE=0
NEED_COLLECTOR=0

if [[ -n "${CHANGED}" ]]; then
  grep -qx 'infra/aws/collector.py' <<< "$CHANGED" && NEED_COLLECTOR=1 || true
  grep -Eq '^(\.dockerignore|Dockerfile|requirements\.txt|src/|dashboard/|dbt/|config/|sql/|infra/runtime/)' <<< "$CHANGED" && NEED_RUNTIME=1 || true
  grep -Eq '^(web/|dashboard/data\.py|infra/runtime/db\.py)' <<< "$CHANGED" && NEED_WEB=1 || true
  grep -Eq '^infra/aws/(Dockerfile\.airflow|budget_docker\.py|platform_resource_policy\.py)$' <<< "$CHANGED" && NEED_AIRFLOW=1 || true
  grep -Eq '^(infra/aws/(compose\.yaml|Caddyfile|.*\.yml|ops\.py|resources\.json|budget_docker\.py|platform_resource_policy\.py)|infra/compact/|infra/dags/)' <<< "$CHANGED" && NEED_COMPOSE=1 || true
fi

case "${FORCE_REBUILD}" in
  none|"") ;;
  runtime) NEED_RUNTIME=1 ;;
  web)     NEED_WEB=1 ;;
  airflow) NEED_AIRFLOW=1 ;;
  all)     NEED_RUNTIME=1; NEED_WEB=1; NEED_AIRFLOW=1; NEED_COMPOSE=1; NEED_COLLECTOR=1 ;;
  *) echo "Invalid FORCE_REBUILD value: ${FORCE_REBUILD}" >&2; exit 2 ;;
esac

echo "Plan: runtime=${NEED_RUNTIME} web=${NEED_WEB} airflow=${NEED_AIRFLOW} compose=${NEED_COMPOSE}"
# Share the bind-mounted directory lock with AWS task runners, even across Git updates.
exec 8<"$REPO_DIR/infra/dags"
flock -w 300 -x 8 || { echo "Busy task runner"; exit 3; }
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

if (( NEED_COLLECTOR )); then
  unit="$(sed -n 's/^AWS_COLLECTOR_UNIT=//p' "$STATE_ROOT/compose.env")"
  unit="${unit:-crypto-quant-collector.service}"
  [[ "$unit" =~ ^[a-zA-Z0-9_-]*quant[a-zA-Z0-9_-]*collector[a-zA-Z0-9_-]*\.service$ ]] || exit 2
  systemctl is-active --quiet "$unit"
  sudo -n -l systemctl restart "$unit" >/dev/null
fi
git checkout main --quiet
git merge --ff-only "$NEW_SHA" --quiet
[[ "$(git rev-parse HEAD)" == "$NEW_SHA" ]] || exit 1
if (( NEED_RUNTIME + NEED_WEB + NEED_AIRFLOW + NEED_COMPOSE + NEED_COLLECTOR == 0 )); then
  echo "Docs/tests/scripts-only change -> skipping image builds and container restarts."
  if [[ "$OLD_SHA" != "$NEW_SHA" ]]; then
    printf '%s\n' "$NEW_SHA" > "$MARKER.tmp"
    mv "$MARKER.tmp" "$MARKER"
  fi
  exit 0
fi

# Keep the last confirmed SHA and previous images through failed promotions.
if [[ ! -f "$MARKER.pending" ]]; then
  printf 'building\n' > "$MARKER.pending"
fi
SCHEDULER="$($COMPOSE --profile p8-scheduler ps --status running -q scheduler)"
PROFILE=()
if [[ -n "$SCHEDULER" ]]; then PROFILE=(--profile p8-scheduler); fi
if (( NEED_RUNTIME == 1 )); then
  echo "Building crypto-quant-runtime:aws-v1..."
  docker build --label "org.opencontainers.image.revision=$NEW_SHA" -t crypto-quant-runtime:candidate .
fi
if (( NEED_WEB == 1 )); then
  echo "Building crypto-quant-web:aws-v1..."
  docker build -f web/Dockerfile --label "org.opencontainers.image.revision=$NEW_SHA" -t crypto-quant-web:candidate .
fi
if (( NEED_AIRFLOW == 1 )); then
  echo "Building crypto-quant-airflow:aws-v1..."
  docker build -f infra/aws/Dockerfile.airflow --label "org.opencontainers.image.revision=$NEW_SHA" -t crypto-quant-airflow:candidate .
fi

# Freeze the whole rollback set before changing any live tag, once per promotion.
if [[ "$(cat "$MARKER.pending")" != promoting ]]; then
  for component in runtime web airflow; do
    image="crypto-quant-$component"
    if docker image inspect "$image:aws-v1" >/dev/null 2>&1; then
      docker tag "$image:aws-v1" "$image:previous"
    fi
  done
  printf 'promoting\n' > "$MARKER.tmp"
  mv "$MARKER.tmp" "$MARKER.pending"
fi
promote() {
  local image="crypto-quant-$1"
  docker tag "$image:candidate" "$image:aws-v1"
  [[ "$(docker image inspect -f '{{ index .Config.Labels "org.opencontainers.image.revision" }}' "$image:aws-v1")" == "$NEW_SHA" ]]
}
if (( NEED_RUNTIME )); then promote runtime; fi
if (( NEED_WEB )); then promote web; fi
if (( NEED_AIRFLOW )); then promote airflow; fi
$COMPOSE "${PROFILE[@]}" up -d
if (( NEED_COMPOSE )); then
  # Bind-mounted rules and exporter code require a new process.
  $COMPOSE up -d --no-deps --force-recreate exporter prometheus grafana
  if grep -qx 'infra/aws/Caddyfile' <<< "$CHANGED"; then
    $COMPOSE up -d --no-deps --force-recreate caddy
  fi
fi

if (( NEED_COLLECTOR )); then
  started=$(date +%s)
  sudo -n systemctl restart "$unit"
  systemctl is-active --quiet "$unit"
  for attempt in {1..12}; do
    if python3 -c 'import json,sys
with open(sys.argv[1]) as f:
    sample=json.load(f)
sys.exit(0 if sample["timestamp"] > int(sys.argv[2]) and sample["disk_bytes"] > 0 and
         0 <= sample["host_ram_used_ratio"] <= 1 else 1)' "$STATE_ROOT/metrics/resources.json" "$started" 2>/dev/null; then
      break
    fi
    (( attempt < 12 )) || { echo "No fresh collector sample"; exit 1; }
    sleep 3
  done
fi

# Compare actual running containers against the locally promoted images.
VERIFY_PAIRS=(web:web exporter:web api:airflow processor:airflow)
if [[ -n "$SCHEDULER" ]]; then VERIFY_PAIRS+=(scheduler:airflow); fi
for pair in "${VERIFY_PAIRS[@]}"; do
  component="${pair#*:}"
  if [[ "$component" == web && "$NEED_WEB" == 0 ]] || [[ "$component" == airflow && "$NEED_AIRFLOW" == 0 ]]; then
    continue
  fi
  cid="$($COMPOSE ps -q "${pair%:*}")"
  [[ -n "$cid" ]] || exit 1
  [[ "$(docker inspect -f '{{.Image}}' "$cid")" == "$(docker image inspect -f '{{.Id}}' "crypto-quant-$component:aws-v1")" ]] || exit 1
done
echo "Verifying web /api/health..."
sleep 2
curl --retry 20 --retry-delay 2 --retry-all-errors --max-time 5 -fsS http://127.0.0.1:3001/api/health
echo ""

echo "Verifying public Serving releases, freshness and cache..."
DOMAIN="$(sed -n 's/^AWS_TLS_DOMAIN=//p' "$STATE_ROOT/compose.env")"
[[ "$DOMAIN" =~ ^[A-Za-z0-9.-]+$ ]] || exit 1
curl --retry 6 --retry-all-errors --max-time 10 -fsS "https://$DOMAIN/api/health" >/dev/null
$COMPOSE run --rm --no-deps -v "${REPO_DIR}/infra/aws:/app/infra/aws:ro" \
  bootstrap python -m infra.aws.ops warmup --url http://web:8000 --require-fresh </dev/null
printf '%s\n' "$NEW_SHA" > "$MARKER.tmp"
mv "$MARKER.tmp" "$MARKER"
unlink "$MARKER.pending"
echo "Deploy succeeded: ${NEW_SHA:0:7}"
