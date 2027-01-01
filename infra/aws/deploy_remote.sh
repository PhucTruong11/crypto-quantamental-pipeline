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
if [[ -s "$MARKER" ]]; then
  OLD_SHA="$(cat "$MARKER")"
  [[ "$OLD_SHA" =~ ^[0-9a-f]{40}$ ]] || exit 1
else
  # First deploy or an interrupted build must reconcile all images.
  FORCE_REBUILD=all
fi
if [[ -f "$MARKER.pending" ]]; then FORCE_REBUILD=all; fi
CHANGED="$(git diff --name-only "$OLD_SHA" "$NEW_SHA")"
echo "Deploy commit: ${OLD_SHA:0:7} -> ${NEW_SHA:0:7} (force=${FORCE_REBUILD})"

# A release containing Serving DDL needs an independently verified backup,
# compatibility migration and an operator receipt for this exact revision.
if grep -q '^sql/serving/' <<< "$CHANGED"; then
  if [[ ! -s "$STATE_ROOT/schema-ready" || "$(cat "$STATE_ROOT/schema-ready")" != "$NEW_SHA" ]]; then
    echo "Serving schema change requires a reviewed schema-ready receipt" >&2
    exit 4
  fi
fi

# State migrations are prefix-specific and are never executed by CD.
if grep -q '^sql/state/' <<< "$CHANGED"; then
  if [[ ! -s "$STATE_ROOT/state-schema-ready" || "$(cat "$STATE_ROOT/state-schema-ready")" != "$NEW_SHA" ]]; then
    echo "Ingestion state change requires a reviewed state-schema-ready receipt" >&2
    exit 4
  fi
fi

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
if (( NEED_RUNTIME + NEED_WEB + NEED_AIRFLOW )); then
  [[ "${IMAGE_DIGESTS:-}" =~ ^[0-9a-f]{64}(,[0-9a-f]{64}){2}$ ]] || exit 2
  IFS=, read -r runtime web airflow <<< "$IMAGE_DIGESTS"
  for component in runtime web airflow; do
    need="NEED_${component^^}"
    if (( ! ${!need} )); then continue; fi
    ref="ghcr.io/phuctruong11/crypto-quantamental-pipeline-$component@sha256:${!component}"
    docker pull "$ref"
    [[ "$(docker image inspect -f '{{ index .Config.Labels "org.opencontainers.image.revision" }}' "$ref")" == "$NEW_SHA" ]] || exit 1
    docker tag "$ref" "crypto-quant-$component:candidate"
  done
fi

if grep -q '^sql/state/' <<< "$CHANGED"; then
  # Validate the actual prefix with the pinned candidate before touching the checkout.
  AWS_RUNTIME_IMAGE=crypto-quant-runtime:candidate $COMPOSE run --rm -T --no-deps \
    -e PGOPTIONS="-c default_transaction_read_only=on" bootstrap \
    python -m src.ingestion.state_store check --state-table-prefix p1a50_ </dev/null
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
# Freeze the whole rollback set before changing any live tag, once per promotion.
if [[ "$(cat "$MARKER.pending")" != promoting ]]; then
  : > "$MARKER.rollback"
  for component in runtime web airflow; do
    image="crypto-quant-$component"
    if docker image inspect "$image:aws-v1" >/dev/null 2>&1; then
      docker tag "$image:aws-v1" "$image:previous"
      docker image inspect -f '{{.Id}}' "$image:previous" >> "$MARKER.rollback"
    fi
  done
  printf 'promoting\n' > "$MARKER.tmp"
  mv "$MARKER.tmp" "$MARKER.pending"
fi
rollback_images() {
  local rc=$?
  trap - EXIT
  if (( rc == 0 )); then return; fi
  # Only image-only changes can revert without rolling back bind mounts or schema.
  if [[ ! -s "$MARKER.rollback" ]] || grep -Eq '^(infra/(aws|dags|compact)/|sql/|dbt/seeds/)' <<< "$CHANGED"; then
    echo "Manual recovery required: check bind mounts and schema" >&2
    exit "$rc"
  fi
  local ids=() names=(runtime web airflow)
  mapfile -t ids < "$MARKER.rollback"
  [[ ${#ids[@]} == 3 ]] || exit "$rc"
  for i in 0 1 2; do
    [[ "$(docker image inspect -f '{{.Id}}' "crypto-quant-${names[i]}:previous")" == "${ids[i]}" ]] || exit "$rc"
  done
  for i in 0 1 2; do
    docker tag "${ids[i]}" "crypto-quant-${names[i]}:aws-v1"
  done
  $COMPOSE "${PROFILE[@]}" up -d
  echo "Restored prior image set. Verify service health before retry." >&2
  exit "$rc"
}
trap rollback_images EXIT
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
echo "Verifying web /api/health and /api/ready..."
sleep 2
curl --retry 20 --retry-delay 2 --retry-all-errors --max-time 5 -fsS http://127.0.0.1:3001/api/health
echo ""
curl --retry 20 --retry-delay 2 --retry-all-errors --max-time 5 -fsS http://127.0.0.1:3001/api/ready
echo ""

echo "Verifying public Serving releases, freshness and cache..."
DOMAIN="$(sed -n 's/^AWS_TLS_DOMAIN=//p' "$STATE_ROOT/compose.env")"
[[ "$DOMAIN" =~ ^[A-Za-z0-9.-]+$ ]] || exit 1
curl --retry 6 --retry-all-errors --max-time 10 -fsS "https://$DOMAIN/api/health" >/dev/null
curl --retry 6 --retry-all-errors --max-time 10 -fsS "https://$DOMAIN/api/ready" >/dev/null
if [[ "$(curl --max-time 10 -sS -o /dev/null -w '%{http_code}' "https://$DOMAIN/metrics")" != 403 ]]; then
  echo "Expected HTTP 403 for public /metrics" >&2
  exit 1
fi
$COMPOSE run --rm --no-deps -v "${REPO_DIR}/infra/aws:/app/infra/aws:ro" \
  bootstrap python -m infra.aws.ops warmup --url http://web:8000 --require-fresh </dev/null
health_flags=()
if [[ -n "$SCHEDULER" ]]; then health_flags+=(--scheduled); fi
python3 infra/aws/verify_stack.py "${health_flags[@]}"
# Never run a second Python interpreter in the 384 MiB DAG processor.
$COMPOSE run --rm -T --no-deps cli airflow dags list-import-errors -o json </dev/null |
  python3 -c 'import json,sys; sys.exit(0 if json.load(sys.stdin) == [] else 1)'
trap - EXIT
printf '%s\n' "$NEW_SHA" > "$MARKER.tmp"
mv "$MARKER.tmp" "$MARKER"
unlink "$MARKER.pending"
# P8.11.7 Image retention: keep live (:aws-v1), rollback (:previous) and running images only.
prune_old_images() {
  local keep_ids="" component img id ref
  for component in runtime web airflow; do
    for tag in aws-v1 previous; do
      id="$(docker image inspect -f '{{.Id}}' "crypto-quant-$component:$tag" 2>/dev/null || true)"
      [[ -n "$id" ]] && keep_ids+="$id"$'\n'
    done
    docker rmi "crypto-quant-$component:candidate" >/dev/null 2>&1 || true
  done
  while IFS= read -r id; do
    [[ -n "$id" ]] && keep_ids+="$id"$'\n'
  done < <(docker ps -q | xargs -r docker inspect -f '{{.Image}}' 2>/dev/null || true)
  for component in runtime web airflow; do
    while IFS=$'\t' read -r ref id; do
      [[ -n "$ref" && "$ref" != "<none>:<none>" ]] || continue
      grep -Fqx "$id" <<< "$keep_ids" && continue
      docker rmi "$ref" >/dev/null 2>&1 || true
    done < <(docker images --no-trunc --format '{{.Repository}}:{{.Tag}}\t{{.ID}}' "ghcr.io/phuctruong11/crypto-quantamental-pipeline-$component" 2>/dev/null || true)
    while IFS=$'\t' read -r ref id; do
      [[ -n "$ref" ]] || continue
      grep -Fqx "$id" <<< "$keep_ids" && continue
      docker rmi "$ref" >/dev/null 2>&1 || true
    done < <(docker images --no-trunc --digests --format '{{.Repository}}@{{.Digest}}\t{{.ID}}' "ghcr.io/phuctruong11/crypto-quantamental-pipeline-$component" 2>/dev/null || true)
  done
}
prune_old_images
echo "Deploy succeeded: ${NEW_SHA:0:7}"
