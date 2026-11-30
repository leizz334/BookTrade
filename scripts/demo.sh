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
case "${1:-status}" in
  prepare)
    base up -d --no-build --wait db redis-critical redis-cache
    python3 -I "$ROOT/scripts/prepare_demo_environment.py"
    demo config --quiet
    # Cached pip/image layers are reused. Never pull/rebuild the other projects.
    demo build migrate
    demo run --rm --no-deps migrate
    ;;
  serve)
    [[ -f "$DEMO_ENV" && -f frontend/dist/index.html ]] || { echo 'Run prepare and build the frontend first.' >&2; exit 1; }
    demo config --quiet
    # Foreground up is a real application lifecycle, owned by a Windows scheduled task
    # or an operator terminal. Exactly one API; no monitoring/Stream profile.
    exec docker compose -p "$PROJECT" --env-file "$DEMO_ENV" -f compose.yml -f compose.demo.yml up --no-build --scale web=1 "${SERVICES[@]}"
    ;;
  stop)
    demo stop "${SERVICES[@]}"
    ;;
  status)
    demo ps -a
    ;;
  seed|check)
    flag=--apply; [[ "$1" = check ]] && flag=--check
    # Mount code/data read-only; the existing app image deliberately omits scripts.
    demo run --rm --no-deps -v "$ROOT/scripts:/app/scripts:ro" \
      --env-from-file "$DEMO_ENV" -e PYTHONPATH=/app \
      web python -m scripts.seed_demo "$flag"
    ;;
  logs)
    demo logs --tail 60 web worker beat dispatcher proxy
    ;;
  *) echo 'Usage: scripts/demo.sh {prepare|serve|stop|status|seed|check|logs}' >&2; exit 2 ;;
esac
