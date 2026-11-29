#!/bin/sh
# Run from repo root inside WSL against a disposable booktrade-m4 test stack.
set -eu
project=${1:?provide an isolated project name}
env_file=${2:?provide the isolated Compose env file}
case "$project" in booktrade-m4-*|booktrade-m5-*) ;; *) echo 'Refusing non-M4 project' >&2; exit 1;; esac
c() { docker compose -p "$project" --env-file "$env_file" --profile flash-test --profile monitoring "$@"; }
c exec -T prometheus promtool check config /etc/prometheus/prometheus.yml
c exec -T web python - < scripts/compose_nginx_smoke.py
c exec -T web python - < scripts/compose_outbox_smoke.py
c logs --no-log-prefix web stream dispatcher worker | python3 -c '
import json,sys
logs=[]
for line in sys.stdin:
    try: logs.append(json.loads(line))
    except ValueError: pass
admitted={(x.get("trace_id"), x.get("flash_request_id")) for x in logs if x.get("event")=="flash.admission" and x.get("outcome")=="QUEUED"}
acked={(x.get("trace_id"), x.get("flash_request_id")) for x in logs if x.get("event")=="flash.ack" and x.get("outcome")=="SUCCEEDED"}
assert len(admitted & acked)>=3
published={(x.get("trace_id"),x.get("event_id")) for x in logs if x.get("event")=="outbox.publish" and x.get("outcome")=="published"}
consumed={(x.get("trace_id"),x.get("event_id")) for x in logs if x.get("event")=="outbox.worker_processed"}
assert published & consumed
print("Correlated at least three live admitted/ACKed flash requests and an Outbox publish/worker pair")'
c exec -T web python - <<'PY'
import time
import httpx
from src.flash_sales.runtime import isolated_mode
assert isolated_mode()
queries = {
    'web targets': ('count(up{job="web"} == 1)', 2),
    'HTTP requests': ('sum(booktrade_http_seconds_count{job="web"})', 1),
    'flash 202': ('sum(booktrade_http_seconds_count{route="/api/v1/flash-sales/{activity_uid}/purchase",status="202"})', 3),
    'PG commits': ('sum(booktrade_orders_committed_total{lane="flash_stream"})', 3),
    'cache hits': ('sum(booktrade_cache_events_total{job="web",outcome="hit"})', 1),
    'broker publish': ('sum(booktrade_outbox_publish_total{outcome="published"})', 1),
    'worker execution': ('sum(booktrade_celery_task_seconds_count{task="booktrade.outbox.consume",outcome="success"})', 1),
    'PG capacity': ('sum(booktrade_db_pool_capacity{job="web"})', 20),
    'shared dependency probes': ('sum(booktrade_dependency_up)', 3),
}
with httpx.Client(base_url='http://prometheus:9090', timeout=4, trust_env=False) as client:
    deadline=time.monotonic()+25
    while True:
        observed={}
        for label,(expr, minimum) in queries.items():
            response=client.get('/api/v1/query',params={'query':expr}).raise_for_status().json()
            series=response['data']['result']
            if series:
                observed[label]=float(series[0]['value'][1])
        if all(observed.get(k,-1)>=v[1] for k,v in queries.items()):
            print('Prometheus real series:',observed)
            break
        assert time.monotonic()<deadline, observed
        time.sleep(.8)
    assert client.get('/api/v1/rules').raise_for_status().json()['data']['groups']
with httpx.Client(base_url='http://proxy:8080',headers={'Host':'localhost'},trust_env=False) as client:
    assert client.get('/metrics').status_code==404
PY
# Only local Grafana, using the password of this disposable stack; never print it.
password=$(sed -n 's/^GRAFANA_ADMIN_PASSWORD=//p' "$env_file")
test -n "$password"
grafana_port=$(sed -n 's/^GRAFANA_PORT=//p' "$env_file")
grafana=http://127.0.0.1:${grafana_port:-13000}
curl -fsS -u "admin:$password" "$grafana/api/dashboards/uid/booktrade-ops" | python3 -c 'import json,sys; result=json.load(sys.stdin); print("Grafana provisioned panels:", len(result["dashboard"]["panels"])); assert len(result["dashboard"]["panels"])>=12'
curl -fsS -u "admin:$password" --get --data-urlencode 'query=sum(booktrade_orders_committed_total{lane="flash_stream"})' "$grafana/api/datasources/proxy/uid/booktrade-prometheus/api/v1/query" | python3 -c 'import json,sys; result=json.load(sys.stdin); value=float(result["data"]["result"][0]["value"][1]); assert value>=3; print("Grafana queried real committed orders:",value)'
