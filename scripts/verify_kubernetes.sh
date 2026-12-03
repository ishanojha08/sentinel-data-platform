#!/usr/bin/env bash
set -euo pipefail
: "${SENTINEL_TEST_KEY:?Export the team key registered in the Kubernetes sentinel-config secret}"
command -v kubectl >/dev/null || { echo 'kubectl is required' >&2; exit 2; }
kubectl -n sentinel rollout status deployment/sentinel --timeout=120s
kubectl -n sentinel exec deployment/sentinel -c api -- sentinel seed
kubectl -n sentinel exec deployment/sentinel -c api -- sentinel register /app/examples/pipelines/orders.yaml
kubectl -n sentinel port-forward svc/sentinel-api 18000:8000 >/tmp/sentinel-port-forward.log 2>&1 &
FWD_PID=$!
trap 'kill "$FWD_PID" 2>/dev/null || true' EXIT
for i in $(seq 1 40); do
  if curl -fsS 'http://127.0.0.1:18000/healthz' >/dev/null 2>&1; then break; fi
  sleep 1
done
KEY="k8s-test-$(date +%s)-$$"
RESPONSE=$(curl -fsS -X POST 'http://127.0.0.1:18000/v1/pipelines/alpha.orders-etl/runs' \
  -H "X-API-Key: $SENTINEL_TEST_KEY" -H 'Content-Type: application/json' \
  -d "{\"idempotency_key\":\"$KEY\"}")
RUN_ID=$(python -c 'import json,sys;print(json.load(sys.stdin)["id"])' <<<"$RESPONSE")
for i in $(seq 1 40); do
  STATUS=$(curl -fsS -H "X-API-Key: $SENTINEL_TEST_KEY" "http://127.0.0.1:18000/v1/runs/$RUN_ID" | \
    python -c 'import json,sys;print(json.load(sys.stdin)["status"])')
  case "$STATUS" in
    SUCCEEDED)
      mkdir -p artifacts
      RUN_ID="$RUN_ID" python - <<'PYRESULT'
import datetime,json,os,pathlib
r={'passed':True,'scope':'Kubernetes single-pod demo deployment; not multi-node HA or production',
   'run_id':os.environ['RUN_ID'],'verified_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat()}
pathlib.Path('artifacts/kubernetes_verification.json').write_text(json.dumps(r,indent=2))
PYRESULT
      echo "PASS Kubernetes demo: $RUN_ID"; exit 0;;
    FAILED|QUALITY_FAILED|CANCELLED) echo "FAIL $STATUS" >&2; exit 1;;
  esac
  sleep 2
done
echo 'FAIL Kubernetes verification timeout' >&2
exit 1
