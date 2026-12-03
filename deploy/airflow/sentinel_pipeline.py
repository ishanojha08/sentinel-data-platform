"""OPTIONAL Airflow 3.4 DAG example. Not required for built-in interval scheduler.

This file is intentionally not imported by Sentinel's core tests. Airflow is large and
is deployed independently. The DAG uses the stable API v2 of the Sentinel control plane.
"""
from datetime import datetime, timezone
from uuid import uuid4

import httpx
from airflow.sdk import dag, task


@dag(schedule="@daily",start_date=datetime(2026, 1, 1, tzinfo=timezone.utc),catchup=False,
     tags=["sentinel","data-platform"])
def sentinel_orders_demo():
    @task()
    def trigger_and_poll():
        import os
        import time
        base=os.environ["SENTINEL_URL"].rstrip("/")
        key=os.environ["SENTINEL_API_KEY"]
        headers={"X-API-Key":key}
        with httpx.Client(base_url=base,headers=headers,timeout=10) as client:
            # Stable idempotency for a single Airflow scheduled DAG run.
            from airflow.sdk import get_current_context
            context=get_current_context()
            key_value=f"airflow:{context['dag_run'].run_id}"
            r=client.post("/v1/pipelines/alpha.orders-etl/runs",json={"idempotency_key":key_value})
            r.raise_for_status()
            run_id=r.json()["id"]
            for _ in range(120):
                r=client.get(f"/v1/runs/{run_id}")
                r.raise_for_status()
                status=r.json()["status"]
                if status=="SUCCEEDED": return run_id
                if status in {"FAILED","QUALITY_FAILED","CANCELLED"}:raise RuntimeError(f"Sentinel run finished with {status}")
                time.sleep(10)
            raise TimeoutError("Sentinel pipeline exceeded DAG wait budget")
    trigger_and_poll()


sentinel_orders_demo()
