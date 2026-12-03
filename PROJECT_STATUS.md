# Project status — 2026-11-29

## Verified in this authoring environment

- **105 automated tests passed** (Python 3.13.5), including API authentication/tenant isolation, contracts, deduplication, concurrency claims, retries, lease reclaim, schedule/version behavior, lineage outbox and three-stage dependency propagation.
- `sentinel demo` succeeded with **2 accepted orders**, **1 quarantined incorrect amount**, and **$37.75** in accepted cash.
- Real-clock failure simulation demonstrated an abandoned lease becoming eligible for recovery; the same run was completed on its second attempt with **$31.33** in expected payments.
- Local 100-run × 1,000-row benchmark processed **100,000 synthetic rows**, confirming 100 successful runs and 200 persisted OpenLineage lifecycle events. The measured run rate and machine details are recorded in `artifacts/local_verification.json`.
- Additional 200-run × 1,000-row local stress exercise processed **200,000 synthetic rows**, with 200 successful runs and 400 persisted lifecycle events (`artifacts/local_stress_200_runs.json`).
- API test client checks passed. Python source compilation and shell syntax checks passed. Package installed in editable mode with available local dependencies.

## Not verified; no production or distributed-performance claims

- Docker Compose end-to-end API/scheduler/worker execution and Prometheus/Grafana integration.
- Kubernetes cluster deployment, HA semantics or workloads across multiple worker nodes.
- Airflow 3 DAG triggering and polling a Sentinel run on an actual Airflow instance.
- Terraform provider validation, AWS apply or actual AWS S3 artifact delivery.
- Actual OpenLineage HTTP receiver or OTLP collector integration.
- Multi-tenant security hardened for public internet exposure.

## Engineering limits

This is a **single-node control-plane reference implementation**. Metadata is SQLite WAL (not external PostgreSQL); the concrete execution adapter processes validated CSV datasets (not arbitrary SQL/Spark/Airflow tasks). File writes stream, but unique-key state is held in process memory, and this is not a high-availability distributed job queue. Retry behavior is at-least-once at the attempt level, with fenced metadata acknowledgements and per-attempt output directories.

## Intended resume claims right now

- **Supported:** self-service API, declarative versioned job specs, idempotent run submission, lease-based recovery, typed data contracts, quarantine, audit history and 105 passing automated tests; local 200-run/200,000-row synthetic stress result.
- **Unsupported until externally verified:** fully deployed Kubernetes/Airflow platform, AWS-hosted processing, multi-node fault tolerance, high-availability production behavior, arbitrary pipeline execution, distributed latency/throughput.

Use `python scripts/assess_resume_claims.py` for conservative evidence gating. The all-three combined verification toolkit is distributed separately.
