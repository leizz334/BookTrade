#!/bin/sh
# Restart/stop only resources in our disposable isolated M4 test project.
set -eu
project=${1:?provide an M4 test project}
env_file=${2:?provide its isolated environment file}
case "$project" in booktrade-m4-*|booktrade-m5-*) ;; *) echo 'Refusing non-M4 project' >&2; exit 1;; esac
grep -qx 'POSTGRES_DB=booktrade_test' "$env_file"
grep -qx 'POSTGRES_USER=booktrade_test' "$env_file"
grep -qx 'CRITICAL_REDIS_DB=15' "$env_file"
grep -q '^REDIS_KEY_PREFIX=booktrade:test:' "$env_file"
grep -qx 'FLASH_SALE_TEST_MODE=true' "$env_file"
c() { docker compose -p "$project" --env-file "$env_file" --profile flash-test --profile monitoring "$@"; }
http_port=$(sed -n 's/^HTTP_PORT=//p' "$env_file")
prom_port=$(sed -n 's/^PROMETHEUS_PORT=//p' "$env_file")
http=http://127.0.0.1:${http_port:-18080}
prom=http://127.0.0.1:${prom_port:-19090}
metric() {
    curl --max-time 3 -fsS --get --data-urlencode "query=$1" "$prom/api/v1/query" |
        python3 -c 'import json,sys; print(json.load(sys.stdin)["data"]["result"][0]["value"][1])'
}
wait_metric() {
    for _ in $(seq 1 38); do
        observed=$(metric "$1" 2>/dev/null || true)
        if test "$observed" = "$2"; then
            printf '%s = %s\n' "$1" "$observed"
            return
        fi
        sleep 1
    done
    echo "Metric did not reach $2: $1 (last value $observed)" >&2
    exit 1
}
wait_http() {
    for _ in $(seq 1 20); do
        code=$(curl --max-time 4 -s -o /dev/null -w '%{http_code}' "$http$1" || true)
        if test "$code" = "$2"; then return; fi
        sleep 1
    done
    echo "HTTP $1 did not reach $2 (last value $code)" >&2; exit 1
}

# Confirm the DB/Redis identities in the actual running container before operating.
c exec -T web python -c 'from src.flash_sales.runtime import isolated_mode; from src.config import Config; assert isolated_mode() and Config.REDIS_URL == "redis://redis-critical:6379/15"'
wait_metric booktrade_worker_consumption_state 1
prior=$(metric booktrade_worker_autorestarts_total)
test "$prior" -lt 2
start_time=$(date +%s)
c stop redis-critical
wait_metric 'booktrade_dependency_up{dependency="redis_critical"}' 0
wait_metric booktrade_worker_consumption_state -1
c start --wait --wait-timeout 30 redis-critical
# Normal broker reconnection is allowed if a fresh nonce is consumed. The
# watchdog is only needed when that real probe stalls.
wait_metric booktrade_worker_consumption_state 1
used=$(metric booktrade_worker_autorestarts_total)
test "$used" -ge "$prior" && test "$used" -le 2
printf 'Automatic Worker restarts for this fault: %s
' "$((used-prior))"
c exec -T web python - < scripts/compose_outbox_smoke.py
printf 'Worker consumption restored without manual restart, from fault start %ss\n' "$(( $(date +%s)-start_time ))"

c stop db
wait_metric 'booktrade_dependency_up{dependency="postgres"}' 0
wait_http /health/ready 503
wait_http /health/live 200
c start --wait --wait-timeout 35 db
wait_metric 'booktrade_dependency_up{dependency="postgres"}' 1
wait_http /health/ready 200

# Single API failure, with DNS rediscovery and the other replica still serving.
replica=$(c ps -q web | tail -1)
test "$(c ps -q web | wc -l)" -eq 2
test "$(docker inspect -f '{{index .Config.Labels "com.docker.compose.project"}}' "$replica")" = "$project"
docker stop -t 10 "$replica" >/dev/null
wait_metric 'count(up{job="web"} == 1)' 1
wait_http /health/live 200
c start --wait --wait-timeout 25 web
wait_metric 'count(up{job="web"} == 1)' 2

# Stop Dispatcher, persist an event, then force a real cache DELETE error before recovery.
c stop dispatcher
c exec -T -e SMOKE_OUTBOX_DEADLINE=75 web python - < scripts/compose_outbox_smoke.py &
outbox=$!
wait_metric 'booktrade_outbox_backlog{state="PENDING"} > bool 0' 1
c stop redis-cache
c start dispatcher
wait_metric 'booktrade_dependency_up{dependency="redis_cache"}' 0
wait_http /health/ready 200
for _ in $(seq 1 15); do
    count=$(c exec -T db psql -U booktrade_test -d booktrade_test -Atc "SELECT count(*) FROM outbox_events WHERE last_error='handler_failed'")
    if test "$count" -ge 1; then break; fi
    sleep 1
done
test "$count" -ge 1
wait_metric 'count(ALERTS{alertname="SharedDependencyDown",alertstate="firing",dependency="redis_cache"}) or vector(0)' 1
c start --wait --wait-timeout 30 redis-cache
wait "$outbox"
wait_metric 'booktrade_dependency_up{dependency="redis_cache"}' 1
wait_metric 'booktrade_outbox_backlog{state="PENDING"}' 0

# Stop Stream, create genuine accepted traffic and strand one delivery in the PEL.
c stop stream
c exec -T -e SMOKE_STRAND_STREAM=1 web python - < scripts/compose_nginx_smoke.py &
flash=$!
wait_metric 'booktrade_stream_backlog{kind="pending"}' 1
wait_metric 'booktrade_stream_backlog{kind="unread"}' 2
c start stream
wait "$flash"
wait_metric 'sum(booktrade_stream_backlog)' 0
wait_metric booktrade_inventory_mismatches 0

password=$(sed -n 's/^GRAFANA_ADMIN_PASSWORD=//p' "$env_file")
grafana_port=$(sed -n 's/^GRAFANA_PORT=//p' "$env_file")
test -n "$password"
grafana=http://127.0.0.1:${grafana_port:-13000}
grafana_query() {
    curl -fsS --max-time 5 -u "admin:$password" --get --data-urlencode "query=$1" \
      "$grafana/api/datasources/proxy/uid/booktrade-prometheus/api/v1/query"
}
grafana_query 'min_over_time(booktrade_dependency_up[10m])' | python3 -c '
import json,sys
values={v["metric"]["dependency"]:int(v["value"][1]) for v in json.load(sys.stdin)["data"]["result"]}
assert all(values.get(d)==0 for d in ("postgres","redis_cache","redis_critical")), values
print("Grafana observed actual dependency outage history:",values)'
grafana_query 'booktrade_dependency_up' | python3 -c '
import json,sys
values={v["metric"]["dependency"]:int(v["value"][1]) for v in json.load(sys.stdin)["data"]["result"]}
assert len(values)==3 and set(values.values())=={1}, values
print("Grafana dependency recovery:",values)'
