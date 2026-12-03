#!/usr/bin/env bash
set -euo pipefail
: "${SENTINEL_TEST_KEY:?Set SENTINEL_TEST_KEY to a key configured in .env}"
if ! command -v docker >/dev/null; then echo "Docker is required" >&2; exit 2; fi
if ! command -v curl >/dev/null; then echo "curl is required" >&2; exit 2; fi
docker compose up -d --build api worker scheduler
for i in $(seq 1 40); do
  if curl -fsS 'http://127.0.0.1:8000/healthz' >/dev/null; then break; fi
  sleep 2
done
curl -fsS 'http://127.0.0.1:8000/healthz' >/dev/null
docker compose exec -T api sentinel seed
docker compose exec -T api sentinel register /app/examples/pipelines/orders.yaml
KEY="$(date +%s)-$$"
RESULT=$(curl -fsS -X POST 'http://127.0.0.1:8000/v1/pipelines/alpha.orders-etl/runs' \
  -H "X-API-Key: $SENTINEL_TEST_KEY" -H 'Content-Type: application/json' \
  -d "{\"idempotency_key\":\"docker-smoke-$KEY\"}")
RUN_ID=$(python -c 'import json,sys;print(json.load(sys.stdin)["id"])' <<<"$RESULT")
for i in $(seq 1 40); do
  STATUS=$(curl -fsS -H "X-API-Key: $SENTINEL_TEST_KEY" "http://127.0.0.1:8000/v1/runs/$RUN_ID" | \
    python -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  case "$STATUS" in
    SUCCEEDED)
      mkdir -p artifacts
      RUN_ID="$RUN_ID" python - <<'PYRESULT'
import datetime,json,os,pathlib
r={'passed':True,'scope':'Docker Compose local API, worker and scheduler; not Kubernetes/Airflow/AWS',
   'run_id':os.environ['RUN_ID'],'verified_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat()}
pathlib.Path('artifacts/docker_verification.json').write_text(json.dumps(r,indent=2))
PYRESULT
      echo "PASS Docker integration: $RUN_ID"; exit 0;;
    FAILED|QUALITY_FAILED|CANCELLED) echo "FAIL $STATUS" >&2; exit 1;;
  esac
  sleep 2
done
echo 'FAIL timeout' >&2; exit 1
