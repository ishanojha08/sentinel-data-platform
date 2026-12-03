# Operations runbook

## Initial checks

```bash
python -m sentinel_platform demo
python -m pytest -q
python scripts/verify_local.py
```

If Docker is available:

```bash
cp .env.example .env  # then set secure keys
docker compose up -d --build
curl -fsS http://127.0.0.1:8000/healthz
docker compose ps
docker compose logs -f worker scheduler api
```

## Run stuck QUEUED

Check whether the worker container is running, whether the schedule time is due and whether the team concurrency cap is saturated. The queue is persistent; restarting the worker should not lose submissions. Inspect `/v1/stats` and `/v1/runs/{id}` with the owning team's key.

## Run stuck RUNNING

An abandoned run is eligible for recovery after `SENTINEL_LEASE_SECONDS`. Verify that only one worker successfully acknowledged the attempt. The old attempt is marked `LOST_LEASE`; a new attempt receives its own output path. Do not manually reset run status in SQLite in normal operations.

## QUALITY_FAILED

Read the `quality_report.json` and `quarantine.csv` path from the run result. Correct the upstream source/contract, register a new spec version if needed and submit a *new run with a new idempotency key*. No automatic retry is scheduled for contract violations.

## RETRY_WAIT / FAILED

Transient failures retry with bounded exponential backoff. `FAILED` means max attempts exhausted. Find the last error in the run metadata and attempt history. A new job submission is required after fixing the root cause. Cancel only applies to queued/retry-waiting jobs, not already executing work.

## Lineage receiver unreachable

Events remain in `lineage_outbox` as `delivered_at IS NULL`. Configure operator-controlled `SENTINEL_LINEAGE_URL` and run `sentinel publish-lineage --once`; inspect retries and `last_error` columns. A failed lineage request must not mark a successful data run as failed.

## Recover after a process crash

Run `python scripts/fault_injection.py` to exercise a real-clock abandoned lease. It must show two attempts (`LOST_LEASE`, `SUCCEEDED`), one stable run ID and correct financial sum. The demo intentionally does **not** claim multi-node fencing or remote sink exactly-once semantics.

## Data retention and disaster recovery

Back up the SQLite metadata database using the SQLite backup API or a consistent database checkpoint—not a live WAL file copy alone. Back up the associated dataset volume and consider volume snapshots. Use least-privilege filesystem ownership and avoid committing data directories or logs. A production system would require documented backup frequency, restore drills and immutable external audit storage.

## Alerts and dashboards

Prometheus scrapes `api:8000/metrics`. Look at `sentinel_durable_run_states{status="FAILED"}`, `sentinel_durable_run_states{status="QUALITY_FAILED"}` and queued runs. These gauges reflect the persisted state; process-local request counters reset when the API restarts. Worker latency histograms are available to a worker process but are not automatically aggregated into the API's Prometheus registry; do not claim end-to-end distributed instrumentation without configuring an external metrics collector.

## Resource concerns

The CSV adapter caps files at 512 MiB to reduce the blast radius in the demo. It streams rows into temporary output files, but deduplication retains in-memory keys proportional to the unique-key cardinality. Very large or multi-tenant production inputs require an external batch engine, memory quotas, partitioned state and a proper scheduling/queue service.
