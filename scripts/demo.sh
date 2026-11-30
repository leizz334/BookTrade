#!/usr/bin/env bash
# Persistent foreground Compose lifecycle; no sleep/keepalive process, no global WSL changes.
set -euo pipefail
ROOT="$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd)"
BASE_ENV=/home/panda/.booktrade-m5-verify.env
DEMO_ENV=/home/panda/.booktrade-demo.env
PROJECT=booktrade-m5-verify
SERVICES=(db redis-critical redis-cache web proxy worker beat dispatcher)
cd -- "$ROOT"
[[ "$(id -u)" = 0 ]] || { echo 'Run inside Ubuntu-24.04 as root (existing Docker permission model).' >&2; exit 1; }
[[ -f "$BASE_ENV" ]] || { echo "Missing retained private environment: $BASE_ENV" >&2; exit 1; }
base() { docker compose -p "$PROJECT" --env-file "$BASE_ENV" -f compose.yml "$@"; }
demo() { docker compose -p "$PROJECT" --env-file "$DEMO_ENV" -f compose.yml -f compose.demo.yml "$@"; }
seed_demo() {
  demo run --rm --no-deps -v "$ROOT/scripts:/app/scripts:ro" \
    --env-from-file "$DEMO_ENV" -e PYTHONPATH=/app web python -m scripts.seed_demo "$1"
}
case "${1:-status}" in
  prepare)
    if [[ -f "$DEMO_ENV" ]]; then
      demo up -d --no-build --wait db redis-critical redis-cache
    else
      base up -d --no-build --wait db redis-critical redis-cache
    fi
    python3 -I "$ROOT/scripts/prepare_demo_environment.py"
    demo config --quiet
    # Cached pip/image layers are reused. Never pull/rebuild the other projects.
    demo build migrate
    demo run --rm --no-deps migrate
    ;;
  serve)
    export FLASH_SALE_DEMO_MODE=false
    demo stop stream observer prometheus grafana
    [[ -f "$DEMO_ENV" && -f frontend/dist/index.html ]] || { echo 'Run prepare and build the frontend first.' >&2; exit 1; }
    demo config --quiet
    demo up -d --no-build --wait db redis-critical redis-cache
    demo run --rm --no-deps migrate
    # Cache Redis is intentionally volatile. A no-op SQL replay restores only
    # missing synthetic ranking members after restart, never resets live scores.
    seed_demo --apply
    # Foreground up is a real application lifecycle, owned by a Windows scheduled task
    # or an operator terminal. Exactly one API; no monitoring/Stream profile.
    exec docker compose -p "$PROJECT" --env-file "$DEMO_ENV" -f compose.yml -f compose.demo.yml up --no-build --scale web=1 "${SERVICES[@]}"
    ;;
  stop)
    demo stop stream observer prometheus grafana "${SERVICES[@]}"
    ;;
  status)
    demo ps -a
    ;;
  seed|check)
    flag=--apply; [[ "$1" = check ]] && flag=--check
    seed_demo "$flag"
    ;;
  flash-on)
    # The application gate additionally verifies exact database/role/Redis identity.
    export FLASH_SALE_DEMO_MODE=true
    demo up -d --no-build --no-deps --wait web stream
    demo exec -T proxy nginx -s reload
    demo run --rm --no-deps -v "$ROOT/scripts:/app/scripts:ro" \n      --env-from-file "$DEMO_ENV" -e FLASH_SALE_DEMO_MODE=true -e PYTHONPATH=/app web python -m scripts.demo_flash prepare
    ;;
  flash-off)
    export FLASH_SALE_DEMO_MODE=false
    # Disable admission first, then stop consumption; pending work remains durable.
    demo up -d --no-build --no-deps --wait web
    demo exec -T proxy nginx -s reload
    demo stop stream
    ;;
  flash-check)
    demo run --rm --no-deps -v "$ROOT/scripts:/app/scripts:ro" \n      --env-from-file "$DEMO_ENV" -e FLASH_SALE_DEMO_MODE=true -e PYTHONPATH=/app web python -m scripts.demo_flash check
    ;;
  logs)
    demo logs --tail 60 web worker beat dispatcher proxy stream
    ;;
  *) echo 'Usage: scripts/demo.sh {prepare|serve|stop|status|seed|check|flash-on|flash-off|flash-check|logs}' >&2; exit 2 ;;
esac
