# Architecture and invariants

## Control plane vs. data plane

The API and scheduler write metadata into SQLite. Successfully committed datasets automatically trigger downstream consumers through an acyclic dependency graph, with each child run pinned to a specific upstream artifact. Workers read an immutable spec snapshot for each claimed run, open a team-scoped CSV source, validate rows while streaming outputs to temporary files, and publish an accepted/quarantined pair with a JSON quality report. API requests do not run pipelines synchronously and a user cannot register arbitrary code; this decouples the control plane from the execution engine and establishes a safe adapter boundary.

## State machine

```mermaid
stateDiagram-v2
    [*] --> QUEUED
    QUEUED --> RUNNING: atomic claim + lease
    QUEUED --> CANCELLED
    RUNNING --> SUCCEEDED: data quality passes
    RUNNING --> QUALITY_FAILED: schema/contract fail
    RUNNING --> RETRY_WAIT: transient error, attempts remain
    RUNNING --> FAILED: transient error, attempts exhausted
    RUNNING --> RUNNING: lease expired, new worker attempt
    RETRY_WAIT --> RUNNING: due time reached
    RETRY_WAIT --> CANCELLED
```

`attempt` increases monotonically; `attempts` has a uniqueness constraint on `(run_id, number)`. A stale worker cannot commit status after losing its lease. The worker writes to `output/<dataset>/<run_id>/attempt-<n>/`, so a late write from a prior attempt cannot overwrite the committed winning attempt's path. This provides *metadata-level fenced acknowledgements*, **not** an end-to-end exactly-once protocol for arbitrary external sinks.

## Core invariants

1. Run acceptance is idempotent per `(pipeline_id, request_key)`.
2. Every job retains a versioned, immutable `PipelineSpec` snapshot.
3. Two workers cannot atomically claim the same active job; team concurrency is checked within one SQLite write transaction.
4. No user-provided shell commands, Python expressions or arbitrary URLs are executed by the worker.
5. Source/output paths are constrained to team-specific roots; symlinks resolving outside the root are rejected.
6. A schema/quality violation cannot transition to `SUCCEEDED`.
7. Bad records remain available for review in a separate quarantine file with a reason code.
8. For an accepted run, `input_rows == accepted_rows + quarantined_rows` and the accepted monetary sum is calculated exactly using Decimal.
9. A run lifecycle event is stored in a lineage outbox in the same transaction as its state transition; publishing failures do not erase the event.
10. Only a successful run publishes a current dataset version and atomically enqueues immediate consumers; an incompatible or quarantined failure cannot trigger dependent runs.
11. The registry rejects dependency cycles and multiple producers claiming the same output dataset for one team.
12. Retrying a failed job is an **attempt on the same run**; reprocessing corrected data after terminal failure requires a **new idempotency key** and creates a new run for an auditable trail.

## Scheduling semantics

A pipeline may declare `schedule_interval_minutes`. The scheduler atomically enqueues due jobs with a deterministic schedule key and advances `next_run_at`. It deliberately does not enqueue every missed interval after a long outage: the next run is scheduled relative to the scheduler recovery time. This avoids an accidental backfill storm. Explicit historical backfill orchestration is out of scope.

## Why not a fully distributed database?

SQLite/WAL is intentionally used to keep the demo reproducible and verify transactional claims without mandatory infrastructure costs. Its write-concurrency, single-node filesystem requirements and lack of distributed fencing are material limitations. For high availability, migrate the metadata store to PostgreSQL using `FOR UPDATE SKIP LOCKED`, lease fencing tokens, row-level security and external durable worker queues. The multi-container Docker demo shares one local named volume; Kubernetes example places all workers and API in one pod with an RWO PVC and exactly one replica.

## Failure behavior

| Failure | System response |
|---|---|
| Duplicate API submission | Return same run ID |
| Worker process disappears after claim | Lease expires; new worker increments attempt |
| Stale worker attempts success | Reject the acknowledgement |
| Missing source file | Retry with bounded exponential backoff |
| Extra/unexpected input column | Terminal quality failure |
| Invalid amount, duplicate key, invalid date | Quarantine row; enforce maximum invalid ratio |
| Lineage receiver is offline | Persist outbox event; retry delivery independently |
| Output write interrupted before publish | Staging files deleted; no committed result path |
| Invalid schema update while old run is queued | Old run still executes against old spec snapshot |
| Parent succeeds and downstream depends on its output | Queue downstream using immutable parent output path |
| Parent fails quality | Do not enqueue downstream consumers |
| Registration introduces cycle or duplicate producer | Reject registration before committing graph |

## Security and information flow

Authentication uses fixed developer-provided API keys and constant-time matching. API data is filtered by authorized team. Source path traversal, unsupported columns, unauthorized team registration and arbitrary execution parameters are denied. Files are local and unencrypted; use TLS, secret management and stronger RBAC before any external deployment.
