# Sentinel · Self-Service Data Platform & Reliability Control Plane

> **An engineering portfolio project** — a functioning, single-node control-plane prototype designed to demonstrate pipeline-as-code registration, durable job execution, multi-team boundaries, quality contracts, idempotency, retries, lineage events and operations. **Not an enterprise SaaS product or a verified highly-available Kubernetes service.**

![CI](https://img.shields.io/badge/CI-Python%20%7C%20Docker%20smoke-206e6a) ![License](https://img.shields.io/badge/License-MIT-blue) ![Security](https://img.shields.io/badge/User%20supplied%20code-Disabled-informational)

## What makes it different from an ETL tutorial?

Sentinel does not hardcode a single batch pipeline. An authenticated team registers a **versioned declarative contract**; the control plane maintains a **durable run state machine**, schedules work, leases runs to workers, records attempts and quality outcomes, quarantines bad records, **automatically triggers downstream pipelines after successful upstream commits**, pins child runs to immutable upstream artifact paths, emits OpenLineage-style lifecycle events, and exposes operations through an API and dashboard.

The concrete execution adapter performs **safe, streaming CSV validation** and publishes clean/quarantine outputs. It deliberately forbids untrusted Python, shell commands, arbitrary plugins and third-party container images: the goal is a working control plane with explicit trust boundaries, not an unsecured arbitrary-code execution service.

## Architecture

```mermaid
flowchart TB
  U[Developer / team] -->|Team-scoped API key| API[FastAPI Control Plane]
  UI[Dashboard] --> API
  API --> DB[(SQLite durable metadata\nversioned specs, runs, attempts)]
  SCH[Interval Scheduler] --> DB
  DB -->|atomic claim / lease| W[Worker]
  W -->|contract + dedupe| RAW[(Team-scoped CSV input)]
  W -->|atomic run-attempt artifact| OUT[(Clean CSV / Quarantine CSV\nQuality JSON)]
  W --> DB
  DB -->|successful output triggers dependent jobs| SCH
  DB -->|transactional outbox| LIN[OpenLineage HTTP publisher]
  API --> MET[Prometheus / Grafana]
  W -.optional traces.-> OTEL[OpenTelemetry OTLP]
  AIR[Optional Airflow 3 DAG] --> API
```

**Technology:** Python 3.11+, FastAPI, Pydantic 2, SQLite/WAL, Prometheus, Grafana, optional OpenTelemetry and OpenLineage receiver; Docker Compose; optional Kubernetes and Airflow 3 integration; Terraform AWS S3 sample.

## Verified capabilities

| Feature | Evidence / behavior |
|---|---|
| Team-isolated API registry | Scoped API-key tests reject cross-team registration, reads and run control |
| Versioned pipeline definitions | Content hashes and per-run immutable spec snapshots |
| Transactional queue claims | SQLite `BEGIN IMMEDIATE` enforces exclusive worker leases and per-team concurrency limits |
| Run idempotency | `(pipeline_id, idempotency_key)` unique constraint reuses existing run |
| Crash recovery | An expired worker lease can be reclaimed, with previous attempt marked `LOST_LEASE` |
| Bounded retries | Exponential backoff, max-attempt limit, terminal failures and retriable infrastructure errors |
| Data quality | Typed columns, non-null, numeric bounds, uniqueness, date validation, decimal sums, minimum good rows, max bad ratio |
| Quarantine | Invalid rows isolated with reasons; schema drifts fail closed; accepted rows are separate |
| Atomic output publishing | Per-run/per-attempt output files are written to temporary files then atomically replaced |
| Pipeline scheduling | Interval scheduler persists next due time; no unbounded historical catchup |
| Data lineage and orchestration | Per-run lifecycle outbox; acyclic, team-scoped dependency graph; downstream jobs automatically enqueued on successful output |
| Observability | Durable status metrics, Prometheus API metrics, dashboard, optional OTLP tracing |
| Controlled fault injection | Tests cover retry recovery, lease expiry, corrupt input and permission boundaries |

See **[Verification status](PROJECT_STATUS.md)** for the actual executed tests and what remains unverified.

## 1 · Quickest start: local functional demonstration

No Docker required; the demo creates its own temporary metadata DB, seeded CSV, quarantined row and worker execution.

```bash
python -m pip install -e '.[dev]'
python -m sentinel_platform demo
python -m pytest -q
python scripts/verify_local.py
python scripts/assess_resume_claims.py --strict-local
```

The demo asserts **two accepted orders, one quarantined amount, and exactly $37.75 accepted cash**, then prints a small JSON result.

`verify_local.py` also runs a persistence/recovery scenario, a measured benchmark of 100 runs × 1,000 rows, and records machine information and test output under `artifacts/local_verification.json`. The benchmark measures the **local SQLite + CSV engine only**; it is not a Kubernetes, Airflow or enterprise scalability result.

## 2 · Local services: API, scheduler, worker, Grafana

> Docker integration has not been verified in the authoring environment. Run it on your computer or GitHub Actions. The workflow's outcome must determine what we can claim.

```bash
cp .env.example .env
# Replace the demo API keys and the Grafana password in .env.
docker compose up -d --build
```

| Service | Local URL |
|---|---|
| Dashboard + API | http://127.0.0.1:8000 |
| API documentation | http://127.0.0.1:8000/docs |
| Prometheus | http://127.0.0.1:9090 |
| Grafana | http://127.0.0.1:3000 |

Generate a synthetic input file inside the shared volume, register a contract and submit a run:

```bash
docker compose exec api sentinel seed
docker compose exec api sentinel register /app/examples/pipelines/orders.yaml
curl -s -X POST 'http://127.0.0.1:8000/v1/pipelines/alpha.orders-etl/runs' \
  -H 'X-API-Key: REPLACE_WITH_YOUR_ALPHA_KEY' \
  -H 'Content-Type: application/json' \
  -d '{"idempotency_key":"manual-demo-001"}'
curl -s 'http://127.0.0.1:8000/v1/runs' -H 'X-API-Key: REPLACE_WITH_YOUR_ALPHA_KEY'
```

The worker automatically claims the job. If you register a second pipeline whose `source_dataset` equals the first pipeline's `output_dataset`, a successful upstream run **automatically queues the downstream run**. That run consumes the precise upstream clean CSV artifact. Schema/quality failures never queue dependents. Inspect `output/curated/orders/<run-id>/attempt-1/clean.csv`, `quarantine.csv` and `quality_report.json` in the Docker volume. The dashboard lets the user see pipeline versions, runs, and outcomes and submit a run using a key entered in memory (not local storage).

To run the documented Docker smoke test:

```bash
export SENTINEL_TEST_KEY='REPLACE_WITH_YOUR_ALPHA_KEY'
bash scripts/docker_smoke.sh
```

Cleanup: `docker compose down`; use `docker compose down -v` **only if you intentionally want to delete local state**.

## 3 · Pipeline-as-code specification

`examples/pipelines/orders.yaml`:

```yaml
name: orders-etl
team: alpha
source_dataset: raw.orders
output_dataset: curated.orders
schedule_interval_minutes: 60
max_attempts: 3
retry_base_seconds: 2
contract:
  columns:
    - {name: order_id, dtype: integer}
    - {name: customer_id, dtype: string}
    - {name: amount, dtype: decimal, minimum: 0}
    - {name: order_date, dtype: date}
  unique_keys: [order_id]
  normalize_lowercase: [customer_id]
  max_invalid_ratio: 0.5
  amount_column: amount
```

The contract is validated using Pydantic. A source must exist at `<data_root>/<team>/input/raw/orders.csv`. Outputs are segregated under `<data_root>/<team>/output/curated/orders/<run-id>/attempt-<n>/`.

**No arbitrary code or custom SQL is accepted.** This is intentional. For broader workloads, add audited execution adapters rather than allowing user-submitted scripts.

### API endpoints

| Method | Route | Function |
|---|---|---|
| POST | `/v1/pipelines` | Register/update an owned pipeline |
| GET | `/v1/pipelines` | List team pipelines |
| GET | `/v1/pipelines/{id}` | Inspect version and contract |
| POST | `/v1/pipelines/{id}/runs` | Submit with idempotency key |
| GET | `/v1/runs` | List team runs |
| GET | `/v1/runs/{id}` | Get current state and report |
| GET | `/v1/runs/{id}/events` | Run transition audit log |
| POST | `/v1/runs/{id}/cancel` | Cancel only queued/waiting runs |
| GET | `/v1/lineage/downstream/{dataset}` | Compute transitive dependent datasets |
| GET | `/v1/datasets/{dataset}/versions` | View committed dataset version history |
| GET | `/v1/stats` | Durable run-state counts for team |
| GET | `/healthz`, `/metrics` | Health and monitoring; local-only exposition |

## 4 · Production-style reliability concepts demonstrated

1. **Idempotent submission:** identical requests return the same run ID, enforced by a database unique index.
2. **Immutable version snapshot:** changing a registered pipeline does not rewrite any already queued job's specification.
3. **Leased workers:** expired leases can be reclaimed; stale workers cannot acknowledge success.
4. **Fencing on outputs:** every attempt writes into a separate directory and only a successful run result records the winning path.
5. **Bounded retries:** transient errors retry with exponential backoff, and exhausted attempts become terminal failures.
6. **Contracts:** schema mismatches are terminal; invalid rows are quarantined for controlled review rather than silently dropped.
7. **Transactional lineage outbox:** run-state changes and lineage events commit in the same metadata transaction, while delivery retries independently.
8. **Exact numeric calculations:** money uses `decimal.Decimal`, avoiding ordinary float rounding errors.
9. **Dependency-aware processing:** successful output commits record dataset versions and automatically enqueue consumers, pinning each child's input to the winning upstream artifact. Quality failures do not propagate; registration rejects dependency cycles and duplicate dataset producers.
10. **Isolation by team:** both API reads and source/output directory paths are scoped to the authenticated tenant.

**Limits:** There is no global exactly-once guarantee for arbitrary external side effects, no distributed fencing of file writes across multiple hosts, no warehouse-scale batch engine and no encrypted-metadata secret vault. See [Security](SECURITY.md) and [Architecture](docs/ARCHITECTURE.md).

## 5 · Optional extensions and deployment samples

| Integration | Location | Verification status |
|---|---|---|
| Airflow 3 DAG submitting and polling Sentinel runs | `deploy/airflow/sentinel_pipeline.py`, `scripts/verify_airflow.py` | Example code and external verification supplied; external Airflow run pending |
| Kubernetes single-pod deployment | `deploy/kubernetes/`, `scripts/verify_kubernetes.sh` | Manifests and verification supplied; cluster deployment pending |
| Terraform AWS encrypted, versioned audit S3 bucket | `deploy/terraform/` | Configuration supplied; provider validate / AWS apply pending |
| Prometheus + Grafana | `compose.yaml`, `dashboards/` | Compose and dashboard supplied; integration pending |
| OTLP tracing | `src/sentinel_platform/observability.py` | Optional instrumented paths; collector integration pending |
| Lineage HTTP publisher | `src/sentinel_platform/runner.py` | Unit tested with mocked receiver; real backend integration pending |

Do **not** say the project has been deployed on AWS or operates Airflow/Kubernetes in production unless you do those runs yourself and retain evidence.

## 6 · Benchmarking and evidence

```bash
python scripts/run_csv_generation.py --rows 50000
python -m sentinel_platform benchmark --runs 100 --rows 1000
python scripts/verify_local.py
python scripts/assess_resume_claims.py
```

Published benchmark results are qualified as local. The execution harness creates its own synthetic CSV and fresh ephemeral SQLite database; it measures submission separately from processing and checks every final run state. Hardware and Python version are recorded in the verification JSON. Benchmarks should be repeated on a fixed machine and accompanied by CPU, disk and memory measurements before drawing performance conclusions.

The repo's `artifacts/` is gitignored for generated reports so source control contains no confidential data or fabricated benchmark claims.

## 7 · Reproduce and verify all three portfolio projects together

This project is the third part of the portfolio trilogy:

1. **Enterprise CDC Lakehouse** — PostgreSQL → Debezium → Kafka → Spark → Iceberg.
2. **MarketPulse** — Kafka-compatible broker → Flink → ClickHouse + market-risk analytics.
3. **Sentinel** — self-service pipeline control plane, quality contracts, retries and recovery.

Use the separate `data-engineering-trilogy-validation-kit.zip` supplied with this project. It includes all three repositories and a coordinated local test runner. Its distributed mode runs each stack separately (to avoid port collisions); **Docker must be installed** and the 10-million-event benchmark remains an explicit resource-intensive action.

## Architecture decisions and interview preparation

- [Design, data flow and state machine](docs/ARCHITECTURE.md)
- [Operational runbook and recovery](docs/RUNBOOK.md)
- [Security model and threat boundaries](SECURITY.md)
- [Performance testing and limitations](docs/BENCHMARKS.md)
- [Test matrix and acceptance criteria](docs/TEST_PLAN.md)
- [Architecture decision records](docs/DECISIONS.md)
- [Technical interview walkthrough](docs/INTERVIEW_GUIDE.md)
- [Publish to GitHub](docs/GITHUB_PUBLISH.md)
- [Project verification status](PROJECT_STATUS.md)

## Resume guidance — evidence first

**Credible today after running local verification:** a Python/FastAPI self-service pipeline control-plane prototype with team-scoped registration, dependency-aware scheduling, durable lease-based execution, idempotent requests, versioned datasets, automated data contracts, quarantine, and local failure-recovery tests.

**Target after independent integration:** validated Docker/Kubernetes service execution, externally confirmed Airflow scheduling, metrics/lineage integration, and reproducible fault-injection or performance measurements. Keep those as *goals* until they pass.

---

**Original work & data:** synthetic data generated for the project. No confidential company systems, market data or customer records are included. Licensed MIT. This is a learning/portfolio system, not a financial or production compliance product.
