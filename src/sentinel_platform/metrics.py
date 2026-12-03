from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram

REGISTRY = CollectorRegistry(auto_describe=True)
REQUESTS = Counter("sentinel_http_requests_total", "HTTP requests", ["method", "route", "status"], registry=REGISTRY)
RUNS = Counter("sentinel_runs_total", "Run terminal outcomes", ["status"], registry=REGISTRY)
RUN_SECONDS = Histogram("sentinel_run_seconds", "Run duration", buckets=(.001,.01,.1,.5,1,5,15,60,300), registry=REGISTRY)
WORKER_HEALTH = Gauge("sentinel_worker_poll_total", "Worker polls since startup", registry=REGISTRY)

DURABLE_STATES = Gauge("sentinel_durable_run_states", "Persisted runs by state", ["status"], registry=REGISTRY)
