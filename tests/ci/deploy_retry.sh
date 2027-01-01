#!/usr/bin/env bash
# Exercise the real planner against isolated state, without a network or Docker daemon.
set -euo pipefail
export CRYPTO_QUANT_REPO="$PWD"
export AWS_STATE_ROOT
AWS_STATE_ROOT="$(mktemp -d)"
export TARGET_SHA=0123456789012345678901234567890123456789
echo 'AWS_TLS_DOMAIN=example.invalid' > "$AWS_STATE_ROOT/compose.env"
export IMAGE_DIGESTS="$(printf '%064d,%064d,%064d' 1 2 3)"
export LOG="$AWS_STATE_ROOT/invocations"
git() {
  echo "git $1" >> "$LOG"
  case "$1" in
    rev-parse) echo "$TARGET_SHA" ;;
    diff) if [[ -f "$AWS_STATE_ROOT/schema" ]]; then echo "sql/$(cat "$AWS_STATE_ROOT/schema")/006.sql"; fi ;; # the failed checkout is already at HEAD
    fetch|checkout|merge) : ;;
    *) return 99 ;;
  esac
}
docker() {
  echo "$*" >> "$LOG"
  if [[ "$1" == ps && -f "$AWS_STATE_ROOT/busy" ]]; then echo active; fi
  if [[ "$1" == images && "$*" == *"--digests"* ]]; then
    echo "ghcr.io/phuctruong11/crypto-quantamental-pipeline-web@sha256:0000000000000000000000000000000000000000000000000000000000000000	old-id"
    echo "ghcr.io/phuctruong11/crypto-quantamental-pipeline-web@sha256:1111111111111111111111111111111111111111111111111111111111111111	same-id"
    return 0
  fi
  if [[ "$*" == *"org.opencontainers.image.revision"* && $1 == image ]]; then echo "$TARGET_SHA"; fi
  if [[ "$*" == *" ps -q "* ]]; then echo "test-container"; fi
  if [[ "$*" == *"{{.Image}}"* || "$*" == *"{{.Id}}"* ]]; then echo "same-id"; fi
  if [[ "$*" == *"src.ingestion.state_store check"* && -f "$AWS_STATE_ROOT/unmigrated" ]]; then return 44; fi
  if [[ "$*" == *"src.ingestion.state_store check"* ]]; then cat >/dev/null; fi
  if [[ $1 == pull && -f "$AWS_STATE_ROOT/fail" ]]; then return 42; fi
  if [[ "$*" == *"warmup"* && -f "$AWS_STATE_ROOT/cold" ]]; then return 43; fi
}
curl() {
  if [[ "${!#}" == https://example.invalid/metrics ]]; then echo 403; fi
}
flock() { :; }
sleep() { :; }
python3() { [[ ! -f "$AWS_STATE_ROOT/no-sample" ]]; }
systemctl() { echo "systemctl $*" >> "$LOG"; }
sudo() {
  test "$1" = -n || return 1
  shift
  if [[ "$1" == -l ]]; then test ! -f "$AWS_STATE_ROOT/denied"; return; fi
  test "$1" = systemctl || return 1
  "$@"
}
export -f git docker curl flock sleep systemctl sudo python3
mkdir "$AWS_STATE_ROOT/metrics"
echo serving > "$AWS_STATE_ROOT/schema"
bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 4
! grep -q '^git merge' "$LOG" || exit 1
echo state > "$AWS_STATE_ROOT/schema"
echo 1111111111111111111111111111111111111111 > "$AWS_STATE_ROOT/state-schema-ready"
bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 4
! grep -q '^git merge' "$LOG" || exit 1
echo "$TARGET_SHA" > "$AWS_STATE_ROOT/state-schema-ready"
touch "$AWS_STATE_ROOT/busy"
bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 3
! grep -q '^git merge' "$LOG" || exit 1
mv "$AWS_STATE_ROOT/busy" "$AWS_STATE_ROOT/unmigrated"
bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 44
grep -q 'src.ingestion.state_store check --state-table-prefix p1a50_' "$LOG"
! grep -q '^git merge' "$LOG" || exit 1
mv "$LOG" "$AWS_STATE_ROOT/preflight-log"
mv "$AWS_STATE_ROOT/schema" "$AWS_STATE_ROOT/checked"
mv "$AWS_STATE_ROOT/unmigrated" "$AWS_STATE_ROOT/denied"
bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 1
! grep -q '^git merge' "$LOG" || exit 1
mv "$AWS_STATE_ROOT/denied" "$AWS_STATE_ROOT/idle"
IMAGE_DIGESTS=invalid bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 2
! grep -q '^pull ' "$LOG" || exit 1
touch "$AWS_STATE_ROOT/fail"
# Force a known good prior deploy into the failure path.
echo 1111111111111111111111111111111111111111 > "$AWS_STATE_ROOT/last-successful-deploy"
export FORCE_REBUILD=all
bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 42
unset FORCE_REBUILD
test "$(cat "$AWS_STATE_ROOT/last-successful-deploy")" = 1111111111111111111111111111111111111111
! grep -q "^git merge" "$LOG" || exit 1
export FORCE_REBUILD=all
mv "$AWS_STATE_ROOT/fail" "$AWS_STATE_ROOT/cold"
bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 43
unset FORCE_REBUILD
test "$(cat "$AWS_STATE_ROOT/last-successful-deploy")" = 1111111111111111111111111111111111111111
test -s "$AWS_STATE_ROOT/last-successful-deploy.pending"
test "$(grep -c '^tag .*:previous$' "$LOG")" = 3
test "$(grep -c '^tag same-id .*:aws-v1$' "$LOG")" = 3
mv "$AWS_STATE_ROOT/cold" "$AWS_STATE_ROOT/no-sample"
bash infra/aws/deploy_remote.sh && exit 1 || test "$?" = 1
test "$(cat "$AWS_STATE_ROOT/last-successful-deploy")" = 1111111111111111111111111111111111111111
mv "$AWS_STATE_ROOT/no-sample" "$AWS_STATE_ROOT/ok"
bash infra/aws/deploy_remote.sh
test "$(cat "$AWS_STATE_ROOT/last-successful-deploy")" = "$TARGET_SHA"
grep -q '^pull ghcr.io/phuctruong11/crypto-quantamental-pipeline-web@sha256:' "$LOG"
test "$(grep -c '^pull ' "$LOG")" = 10
test "$(grep -c '^tag .*:previous$' "$LOG")" = 3
grep -q 'run --rm -T --no-deps cli airflow dags list-import-errors' "$LOG"
grep -q 'force-recreate .*grafana' "$LOG"
grep -q 'systemctl restart crypto-quant-collector.service' "$LOG"
grep -q 'rmi crypto-quant-web:candidate' "$LOG"
grep -q 'rmi ghcr.io/phuctruong11/crypto-quantamental-pipeline-web@sha256:0000000000000000000000000000000000000000000000000000000000000000' "$LOG"
if grep -q 'rmi ghcr.io/phuctruong11/crypto-quantamental-pipeline-web@sha256:1111111111111111111111111111111111111111111111111111111111111111' "$LOG"; then exit 1; fi
if grep -q 'profile p8-scheduler up' "$LOG"; then exit 1; fi
bash infra/aws/deploy_remote.sh
test "$(grep -c '^pull ' "$LOG")" = 10
# SSH streams the script. Compose must not consume the commands after the state check.
echo state > "$AWS_STATE_ROOT/schema"
echo 1111111111111111111111111111111111111111 > "$AWS_STATE_ROOT/last-successful-deploy"
cat infra/aws/deploy_remote.sh | bash -s
test "$(cat "$AWS_STATE_ROOT/last-successful-deploy")" = "$TARGET_SHA"
