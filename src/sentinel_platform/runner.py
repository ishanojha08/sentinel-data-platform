"""Worker runtime: fault injection, leased execution, bounded retries and lineage outbox."""
from __future__ import annotations

import json
import logging
import time
import uuid
from pathlib import Path

import httpx

from sentinel_platform.metrics import RUN_SECONDS, RUNS, WORKER_HEALTH
from sentinel_platform.observability import configure_tracing, span
from sentinel_platform.quality import QualityFailure, execute_csv
from sentinel_platform.settings import Settings
from sentinel_platform.spec import PipelineSpec
from sentinel_platform.store import Store

log=logging.getLogger(__name__)


class Worker:
    def __init__(self, store: Store, settings: Settings, worker_id: str | None = None):
        self.store=store
        self.settings=settings
        self.worker_id=worker_id or f"worker-{uuid.uuid4().hex[:10]}"
        configure_tracing()

    def process_once(self, *, inject_failure_after: int | None = None, now: float | None = None) -> dict | None:
        WORKER_HEALTH.inc()
        run=self.store.claim(self.worker_id,now=now)
        if run is None:
            return None
        started=time.perf_counter()
        spec=PipelineSpec.model_validate_json(run["spec_json"])
        def heartbeat() -> bool:
            return self.store.heartbeat(run["id"],self.worker_id)
        committed=self.store.current_dataset(spec.team,spec.source_dataset)
        source_override=run.get("source_override") or (committed["output_path"] if committed else None)
        try:
            with span("pipeline.execute_csv"):
                result=execute_csv(spec,self.settings.data_root,run["id"],run["attempt"],
                                   heartbeat=heartbeat,fail_after_rows=inject_failure_after,
                                   source_override=Path(source_override) if source_override else None)
        except QualityFailure as exc:
            state=self.store.finish(run["id"],self.worker_id,"QUALITY_FAILED",result=exc.result,error=str(exc))
        except ValueError as exc:
            # A structurally incompatible input is a permanent contract failure,
            # not an infrastructure error that benefits from blind retries.
            state=self.store.finish(run["id"],self.worker_id,"QUALITY_FAILED",error=f"ContractError: {exc}")
        except Exception as exc:
            # Store error codes, not source rows or secrets. Full logs are local-only.
            log.warning("Run %s attempt %d failed: %s",run["id"],run["attempt"],type(exc).__name__)
            state=self.store.finish(run["id"],self.worker_id,"ERROR",error=f"{type(exc).__name__}: {exc}")
        else:
            state=self.store.finish(run["id"],self.worker_id,"SUCCEEDED",result=result)
        RUN_SECONDS.observe(time.perf_counter()-started)
        if state["status"] in ("SUCCEEDED","QUALITY_FAILED","FAILED"):
            RUNS.labels(status=state["status"]).inc()
        return state


def publish_lineage(store: Store, settings: Settings, limit: int = 100) -> dict:
    if not settings.lineage_url:
        return {"published":0,"pending":len(store.outbox_pending()),"reason":"no endpoint configured"}
    # Avoid arbitrary URLs and SSRF from user-created definitions; endpoint is set only
    # by the platform operator via environment configuration.
    published=0
    for item in store.outbox_pending(limit):
        try:
            response=httpx.post(settings.lineage_url,json=json.loads(item["event_json"]),timeout=5)
            response.raise_for_status()
        except (httpx.HTTPError,ValueError) as exc:
            store.outbox_mark(item["id"],False,type(exc).__name__)
        else:
            store.outbox_mark(item["id"],True)
            published+=1
    return {"published":published,"pending":len(store.outbox_pending())}
