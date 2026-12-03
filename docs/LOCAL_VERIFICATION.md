# Reproducible local verification (2026-11-29)

The authoring environment executed these checks (results also saved as JSON):

| Check | Result |
|---|---|
| Python tests | **105 passing** |
| End-to-end temp-DB demo | **PASS**: 2 accepted, 1 quarantined, monetary sum $37.75 |
| Abandoned worker lease / new owner | **PASS**: `LOST_LEASE` -> `SUCCEEDED`, same run ID |
| Local benchmark | **100 runs × 1,000 rows = 100,000** processed; 100 terminal successes, 200 lineage events |
| Local stress | **200 runs × 1,000 rows = 200,000** processed; 200 terminal successes, 400 lineage events |
| Local benchmark run rate | **38.62 runs/sec** on one measured run; replay results depend on hardware and are not cloud metrics |
| Local stress run rate | **38.57 runs/sec** on one measured run |
| API security boundaries | Unit/integration-reference tests confirm same-team accesses and cross-team denial |
| Docker/Kubernetes/Airflow/AWS | **Not tested in this environment** |

Hardware/environment used for the local verification: Linux, Python 3.13.5, 5 reported logical CPU cores. Exact wall time, command output and timestamps are stored in `artifacts/local_verification.json` and `artifacts/local_stress_200_runs.json`.

These performance measurements are **single runs, not statistically robust averages**. They quantify local SQLite + CSV throughput, not networked orchestration or distributed cluster performance. Before writing strongly quantified portfolio bullets, rerun them several times on a fixed machine and independently verify Docker/Kubernetes integrations.
