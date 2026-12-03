# Benchmark methodology

## Scope

The local benchmark generates a synthetic CSV of `rows` rows, registers a pipeline, enqueues `runs` independent requests and processes them sequentially. It separates *submission overhead* from *execution overhead* using `time.perf_counter`. It validates that all runs transition to `SUCCEEDED` and that each output is financial-data equivalent. The data and metadata are created in a fresh temporary directory.

```bash
python -m sentinel_platform benchmark --runs 100 --rows 1000
python scripts/verify_local.py
```

**Not a distributed throughput test.** All events are synthetic, local filesystem writes and SQLite metadata; numbers will depend heavily on disk and CPU. The demo's fixed source file is read once for each run; that intentionally measures orchestration overhead plus repeated work, not a batch cache or Spark cluster.

## Optional large input

```bash
python scripts/run_csv_generation.py --rows 50000 --output .sentinel/data/alpha/input/raw/orders.csv
# Set matching SENTINEL_DB_PATH, SENTINEL_DATA_ROOT and API key env vars,
# register an example pipeline, submit a run, and execute one worker.
```

The CSV adapter rejects files above 512 MiB. The bounded source file size and in-memory unique-key set make it unsuitable for billions of events. Use Spark/Flink projects in this trilogy for actual distributed data volume benchmarks.

## Proposed future comparisons

- One worker versus multiple concurrent workers; compare successful runs/sec and SQLite commit times.
- 10, 100, 1,000 jobs with identical input and strict idempotency keys; measure scheduling overhead and recovery after crash.
- P95 submission latency and p95 completion latency from `created_at` to `finished_at` while controlling for queue saturation.
- Contract violation rate, quarantine counts, mean time to recovery, and percentage of jobs exceeding a service-level target.
- Kubernetes vs local Docker resource use after independent integration tests pass.

Record every tested machine specification, CPU quota, I/O limits, seed, rows, repetitions and exceptions. Do not manufacture improvements or quote local figures as if they came from a Kubernetes deployment.
