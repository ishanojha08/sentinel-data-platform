# Kubernetes single-node deployment (optional, not integration-verified)

This manifest runs the API, scheduler, and worker in **one pod** with a single RWO PVC to avoid cross-node SQLite corruption. Never scale this to multiple pods as-is. For real high availability replace SQLite with a transaction-capable external database and design distributed job claims with fencing.

```bash
kind create cluster --name sentinel
kind load docker-image sentinel-data-platform:local --name sentinel
kubectl create namespace sentinel
kubectl -n sentinel create secret generic sentinel-config \
  --from-literal=SENTINEL_API_KEYS_JSON='{"generate-a-real-32-byte-token":"alpha"}' \
  --from-literal=SENTINEL_DB_PATH=/data/metadata.sqlite \
  --from-literal=SENTINEL_DATA_ROOT=/data/datasets
kubectl apply -f deploy/kubernetes/sentinel.yaml
kubectl -n sentinel rollout status deployment/sentinel
kubectl -n sentinel port-forward svc/sentinel-api 8000:8000
```

**Security:** Replace the example key. Secret encryption at rest is not guaranteed by Kubernetes defaults. Use external secret management, TLS and workload identities for production. This demo manifest has neither network policies nor a production-grade identity provider.
