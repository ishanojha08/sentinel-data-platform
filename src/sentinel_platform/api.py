"""FastAPI control-plane application. All tenant data endpoints require scoped keys."""
from __future__ import annotations

import json
import time
from pathlib import Path
from typing import Annotated

from fastapi import Depends, FastAPI, Header, HTTPException, Request, Response
from fastapi.responses import FileResponse, HTMLResponse
from pydantic import BaseModel, Field
from prometheus_client import CONTENT_TYPE_LATEST, generate_latest

from sentinel_platform.auth import resolve_team
from sentinel_platform.metrics import REGISTRY, REQUESTS, DURABLE_STATES
from sentinel_platform.settings import Settings
from sentinel_platform.observability import configure_tracing, span
from sentinel_platform.spec import PipelineSpec
from sentinel_platform.store import Store


class SubmitRequest(BaseModel):
    idempotency_key: str = Field(min_length=1,max_length=128)


class AppContext:
    def __init__(self, settings: Settings):
        self.settings=settings
        self.store=Store(settings.db_path,settings.worker_lease_seconds,settings.max_concurrent_per_team,settings.namespace)


def create_app(settings: Settings | None = None) -> FastAPI:
    settings=settings or Settings.from_env()
    ctx=AppContext(settings)
    configure_tracing()
    app=FastAPI(title="Sentinel Data Platform",version="0.1.0",description="Policy-driven pipeline registration and durable run control.")
    app.state.context=ctx

    def team(x_api_key: Annotated[str | None, Header()] = None) -> str:
        return resolve_team(x_api_key,settings)

    @app.middleware("http")
    async def metrics_middleware(request: Request, call_next):
        try:
            with span("http.request"):
                response=await call_next(request)
        except Exception:
            REQUESTS.labels(request.method,request.scope.get("route").path if request.scope.get("route") else "unmatched", "500").inc()
            raise
        route=request.scope.get("route")
        path=route.path if route else "unmatched"  # bounded metric cardinality
        REQUESTS.labels(request.method,path,str(response.status_code)).inc()
        return response

    @app.get("/healthz")
    def health():
        with ctx.store.conn() as c:
            c.execute("SELECT 1").fetchone()
        return {"status":"ok","version":"0.1.0"}

    @app.get("/metrics")
    def metrics():
        # Unlike process-local worker counters, these reflect durable store history.
        with ctx.store.conn() as c:
            aggregate=c.execute("SELECT status,COUNT(*) AS n FROM runs GROUP BY status").fetchall()
        counts={r["status"]:r["n"] for r in aggregate}
        for label in ("QUEUED","RUNNING","RETRY_WAIT","SUCCEEDED","FAILED","QUALITY_FAILED","CANCELLED"):
            DURABLE_STATES.labels(status=label).set(counts.get(label,0))
        return Response(content=generate_latest(REGISTRY),media_type=CONTENT_TYPE_LATEST)

    @app.get("/",response_class=HTMLResponse)
    def homepage():
        path=Path(__file__).parent/"static"/"index.html"
        return path.read_text(encoding="utf-8")

    @app.post("/v1/pipelines",status_code=201)
    def register(spec: PipelineSpec, actor: str=Depends(team)):
        if spec.team!=actor:
            raise HTTPException(403,"cannot register pipelines for other teams")
        try: row=ctx.store.register(spec)
        except ValueError as exc: raise HTTPException(422,str(exc)) from None
        return {"id":row["id"],"version":row["version"],"sha256":row["spec_sha"]}

    @app.get("/v1/pipelines")
    def list_pipelines(actor: str=Depends(team)):
        return [{"id":p["id"],"version":p["version"],"spec":json.loads(p["spec_json"]),"next_run_at":p["next_run_at"]}
                for p in ctx.store.list_pipelines(actor)]

    @app.get("/v1/pipelines/{pipeline_id}")
    def get_pipeline(pipeline_id: str, actor: str=Depends(team)):
        row=ctx.store.get_pipeline(pipeline_id,actor)
        if not row: raise HTTPException(404,"pipeline not found")
        return {"id":row["id"],"version":row["version"],"spec":json.loads(row["spec_json"]),"sha256":row["spec_sha"]}

    @app.post("/v1/pipelines/{pipeline_id}/runs",status_code=202)
    def enqueue(pipeline_id: str, payload: SubmitRequest, actor: str=Depends(team)):
        try: run=ctx.store.enqueue(pipeline_id,actor,payload.idempotency_key)
        except KeyError: raise HTTPException(404,"pipeline not found") from None
        except ValueError as exc: raise HTTPException(422,str(exc)) from None
        return {"id":run["id"],"status":run["status"],"version":run["version"],"attempt":run["attempt"]}

    @app.get("/v1/runs")
    def list_runs(limit: int=50, actor: str=Depends(team)):
        return [public_run(r) for r in ctx.store.list_runs(actor,min(500,max(1,limit)))]

    @app.get("/v1/runs/{run_id}")
    def get_run(run_id: str, actor: str=Depends(team)):
        row=ctx.store.get_run(run_id,actor)
        if not row: raise HTTPException(404,"run not found")
        return public_run(row)

    @app.get("/v1/runs/{run_id}/events")
    def get_events(run_id: str, actor: str=Depends(team)):
        try: events=ctx.store.run_events(run_id,actor)
        except KeyError: raise HTTPException(404,"run not found") from None
        return [{"status":e["status"],"details":json.loads(e["details_json"]),"at":e["occurred_at"]} for e in events]

    @app.post("/v1/runs/{run_id}/cancel")
    def cancel(run_id: str, actor: str=Depends(team)):
        try: row=ctx.store.cancel(run_id,actor)
        except KeyError: raise HTTPException(404,"run not found") from None
        except ValueError as exc: raise HTTPException(409,str(exc)) from None
        return public_run(row)

    @app.get("/v1/stats")
    def stats(actor: str=Depends(team)):
        return ctx.store.history_stats(actor)

    @app.get("/v1/datasets/{dataset}/versions")
    def dataset_versions(dataset: str, actor: str=Depends(team)):
        return ctx.store.dataset_history(actor,dataset)

    @app.get("/v1/lineage/downstream/{dataset}")
    def downstream(dataset: str, actor: str=Depends(team)):
        return {"dataset":dataset,"downstream":ctx.store.downstream(dataset,actor)}

    return app


def public_run(r: dict) -> dict:
    return {"id":r["id"],"pipeline_id":r["pipeline_id"],"team":r["team"],"status":r["status"],
            "version":r["version"],"attempt":r["attempt"],"max_attempts":r["max_attempts"],
            "created_at":r["created_at"],"started_at":r["started_at"],"finished_at":r["finished_at"],
            "last_error":r["last_error"],"result":json.loads(r["result_json"]) if r["result_json"] else None}
