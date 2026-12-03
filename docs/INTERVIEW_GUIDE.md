# Technical interview: how to defend Sentinel

**Q1. What exactly did you build?** A metadata-backed API and worker control plane for declarative CSV ingestion and quality contracts, not a general-purpose Airflow/Spark replacement.

**Q2. How do you avoid executing attacker code?** Pydantic schemas reject extra fields and only allow vetted transformations; source identifiers are validated and never interpreted as shell/Python.

**Q3. What prevents two workers from executing the same job?** SQLite `BEGIN IMMEDIATE` writes serialize claim decisions; a live worker lease prevents duplicate active claims. Expiration allows recovery, which introduces an at-least-once attempt model.

**Q4. Can you promise exactly-once delivery?** No. API submission is idempotent, run-state acknowledgements are fenced by a worker lease and output paths are per-attempt; arbitrary external side effects are not governed by a distributed transaction.

**Q5. Why use SQLite instead of PostgreSQL?** It keeps the example runnable offline and proves queue transaction semantics. For HA, use Postgres `SKIP LOCKED`, external durable queue and fencing tokens.

**Q6. How do backoffs work?** Transient errors trigger exponential backoff and a configured attempt ceiling. Schema/contract failures terminate rather than looping.

**Q7. What is the recovery experiment?** Claim a run, abandon the lease, then reclaim the same run under a new worker and verify a single committed output plus correct monetary sum.

**Q8. How is data quality handled?** Required columns, numeric bounds, ISO dates, unique keys, thresholds, exact Decimal sums, and a separate quarantine CSV per run attempt.

**Q9. How are schema changes handled?** Unexpected columns fail closed. A new pipeline spec version can be registered, but in-flight runs use immutable snapshots.

**Q10. How does lineage work?** Create lifecycle events in a transactionally durable outbox; a separate HTTP publisher attempts delivery. Downstream impact uses a graph derived from owned pipeline specs.

**Q11. What are the security risks?** Fixed API keys, local unencrypted files, exposure of health/metrics to local network, single-node DB, no full RBAC/OIDC. Production requires stronger identity, TLS, secret management and external logging.

**Q12. What do the benchmarks mean?** The local execution adapter is measured separately from any Docker/Kubernetes service. A high records/sec benchmark does not imply distributed scalability or enterprise throughput.

**Q13. How is OpenTelemetry used?** If configured, API requests and job execution create spans exported via OTLP; without a collector they use no-op tracing. Integration needs a real receiver test.

**Q14. Why not just use Airflow?** Airflow solves orchestration. Sentinel is an example of a self-service registration/authentication/quality/audit layer that could trigger Airflow through its API. It does not replace DAG execution semantics.

**Q15. What would you improve first?** External PostgreSQL claims, workload-specific container isolation, delegated RBAC/OIDC, distributed object storage for artifacts, formal SLOs and remote integration tests.

**Q16. How do you guarantee downstream consistency?** On a successful parent commit, record an immutable dataset version and enqueue dependent runs in the same metadata transaction. Each child references the exact parent artifact, so a later parent update does not silently change its input.

**Q17. What prevents pipeline cycles?** The registry builds a tenant-scoped dependency graph from source/output datasets and rejects registrations or edits that would create a cycle or a second producer for one output.
