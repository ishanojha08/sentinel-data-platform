# Verification matrix and acceptance criteria

| Layer | Test suite | Pass condition | Runs here? |
|---|---|---|---|
| Contracts | `tests/test_spec.py` | Reject malformed names, commands, illegal schemas, bad bounds | Yes |
| CSV data quality | `tests/test_quality.py` | Typed validation, Decimal money, quarantines, dedupe, drift rejection | Yes |
| Metadata transactions | `tests/test_store.py` | Idempotent requests, snapshots, scheduling, retries, leases | Yes |
| End-to-end local worker | `tests/test_worker.py` | Process input, publish clean/quarantine, archive lineage | Yes |
| Auth API | `tests/test_api.py` | Team isolation, statuses, cancellation, validation, metrics | Yes |
| Recovery/concurrency | `tests/test_recovery_and_concurrency.py` | Exclusive claims, lease reclaim, path and formula protection | Yes |
| DAG propagation | `tests/test_dependencies.py` | Successful upstream triggers child; pinned output version; cycles rejected; quality failures block descendants | Yes |
| Real-clock recovery | `python scripts/fault_injection.py` | Abandoned lease recovered; expected financial sum | Yes |
| Local benchmark | `python -m sentinel_platform benchmark` | All runs succeed; report actual rate and run count | Yes |
| Docker service integration | `bash scripts/docker_smoke.sh` | API → queue → worker → result via Docker | Pending |
| Prometheus/Grafana | Docker Compose | Durable run gauge + dashboard resolves | Pending |
| Lineage receiver | Set `SENTINEL_LINEAGE_URL` | OpenLineage receiver acknowledges lifecycle events | Pending |
| Kubernetes | `bash scripts/verify_kubernetes.sh` after deployment | API/worker/scheduler pod ready, run success | Pending |
| Airflow 3 | `python scripts/verify_airflow.py --dag-run-id ...` | Authenticated trigger and poll success | Pending |
| Terraform | `terraform validate` / optional AWS apply | Validate/plan, encrypted S3 bucket created | Pending |

**No external services can be claimed verified just because the configuration files parse.** Save local result JSON under `artifacts/` and screenshots/logs from external systems when you perform those tests. The `assess_resume_claims.py` script deliberately distinguishes local evidence from deployment evidence.
