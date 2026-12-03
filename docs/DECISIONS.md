# Architectural decision records

## ADR-001 — Durable SQLite metadata for a reproducible local control plane

**Decision:** Use SQLite/WAL, explicit write transactions and unique indexes. **Alternatives:** Redis queue, Postgres + Celery, managed cloud queue. **Reason:** reproducibility without paid infrastructure; transactionally consistent claims and outbox. **Tradeoff:** single host, no distributed HA, limited write throughput. **Production migration:** PostgreSQL + row locks, external queue and fenced worker claims.

## ADR-002 — Strict declarative specs, no user executable code

**Decision:** Support vetted CSV schema/quality transformations only. **Alternatives:** arbitrary Python scripts, SQL expressions, container images. **Reason:** limit RCE and privilege escalation for a multi-team reference platform. **Tradeoff:** narrower workloads than an actual self-service PaaS. **Extension:** separately reviewed containerized adapters with quotas and workload identities.

## ADR-003 — Per-attempt file outputs and metadata-selected winning path

**Decision:** Every worker attempt writes separate atomic CSV artifacts under a unique run/attempt directory. **Alternatives:** shared dataset overwrite, two-phase database/object-store transaction. **Reason:** simple idempotent retries, stale workers cannot overwrite committed metadata. **Tradeoff:** orphaned attempts consume space, side effects are not globally exactly-once.

## ADR-004 — Terminal schema failures, row-level quarantine for data defects

**Decision:** Unknown columns or missing required columns fail a run; valid schema with bad individual values routes rows to quarantine, subject to an explicit bad-record ratio. **Reason:** schema drift should not quietly hide from downstream consumers, while allowing controlled partial acceptance. **Tradeoff:** users must resolve incompatible changes and start new runs manually.

## ADR-005 — Transactional outbox for lineage

**Decision:** Store lineage run events in the same SQLite transaction as state updates; publish asynchronously with retries. **Reason:** avoid losing audit events when a receiver is unavailable. **Tradeoff:** receivers may see duplicate deliveries and should deduplicate using event/run IDs; no authenticated lineage receiver is bundled.

## ADR-006 — Pin dependent runs to committed upstream data versions

**Decision:** A successful parent run records its exact output artifact and enqueues registered consumers in the same metadata transaction; the downstream run captures the parent artifact path. Reject dependency cycles and duplicate output producers. **Reason:** unpinned mutable `latest` inputs can lead to non-reproducible analytics when new runs overtake queued children. **Tradeoff:** output references are local paths and require stable artifact retention; production would use immutable object-version IDs and a lifecycle/garbage-collection policy.
