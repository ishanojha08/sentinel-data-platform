"""Command-line operations for registration, scheduling, workers and benchmarks."""
from __future__ import annotations

import argparse
import csv
import json
import logging
import os
import shutil
import tempfile
import time
import uuid
from pathlib import Path

import yaml

from sentinel_platform.runner import Worker, publish_lineage
from sentinel_platform.settings import Settings
from sentinel_platform.spec import PipelineSpec
from sentinel_platform.store import Store


def command_demo() -> dict:
    with tempfile.TemporaryDirectory(prefix="sentinel-demo-") as td:
        root=Path(td)
        settings=Settings(root/"metadata.sqlite",root/"data",{"demo-secret":"alpha"})
        store=Store(settings.db_path,settings.worker_lease_seconds,settings.max_concurrent_per_team)
        source=settings.data_root/"alpha"/"input"/"raw"/"orders.csv"
        source.parent.mkdir(parents=True,exist_ok=True)
        with source.open("w",newline="",encoding="utf-8") as f:
            w=csv.writer(f);w.writerows([
                ["order_id","customer_id","amount","order_date"],
                ["1001","c-1","25.50","2026-02-01"],
                ["1002","c-2","12.25","2026-02-02"],
                ["1003","c-3","INVALID","2026-02-03"],
            ])
        spec=PipelineSpec.model_validate({
            "name":"orders-etl","team":"alpha","source_dataset":"raw.orders","output_dataset":"curated.orders",
            "contract":{"columns":[
                {"name":"order_id","dtype":"integer"},{"name":"customer_id"},
                {"name":"amount","dtype":"decimal","minimum":"0"},
                {"name":"order_date","dtype":"date"}],
                "unique_keys":["order_id"],"amount_column":"amount","max_invalid_ratio":0.5},
        })
        store.register(spec)
        submitted=store.enqueue("alpha.orders-etl","alpha","demo-1")
        outcome=Worker(store,settings).process_once()
        assert outcome and outcome["status"]=="SUCCEEDED"
        result=json.loads(outcome["result_json"])
        assert result["accepted_rows"]==2 and result["quarantined_rows"]==1 and result["accepted_amount"]=="37.75"
        return {"status":"PASS","pipeline":"alpha.orders-etl","submitted_run":submitted["id"],
                "accepted_rows":2,"quarantined_rows":1,"accepted_amount":"37.75",
                "events":[x["status"] for x in store.run_events(submitted["id"],"alpha")]}


def benchmark(runs: int = 100, rows: int = 1000) -> dict:
    if runs < 1 or rows < 1 or runs > 20000 or rows > 500000:
        raise ValueError("benchmark runs 1..20,000; rows 1..500,000")
    with tempfile.TemporaryDirectory(prefix="sentinel-bench-") as td:
        root=Path(td)
        settings=Settings(root/"metadata.sqlite",root/"data",{"demo-secret":"alpha"},max_concurrent_per_team=4)
        store=Store(settings.db_path,max_per_team=4)
        src=settings.data_root/"alpha"/"input"/"raw"/"events.csv"
        src.parent.mkdir(parents=True,exist_ok=True)
        with src.open("w",newline="",encoding="utf-8") as f:
            w=csv.writer(f);w.writerow(["event_id","amount"])
            for i in range(rows): w.writerow([str(i),"1.25"])
        spec=PipelineSpec.model_validate({"name":"benchmark","team":"alpha","source_dataset":"raw.events","output_dataset":"curated.events",
            "contract":{"columns":[{"name":"event_id","dtype":"integer"},{"name":"amount","dtype":"decimal","minimum":"0"}],
                        "unique_keys":["event_id"],"amount_column":"amount"}})
        store.register(spec)
        start=time.perf_counter()
        for i in range(runs): store.enqueue("alpha.benchmark","alpha",f"bench-{i}")
        enqueued=time.perf_counter()
        worker=Worker(store,settings)
        for i in range(runs):
            outcome=worker.process_once()
            if outcome is None or outcome["status"]!="SUCCEEDED":
                raise AssertionError("benchmark failed at iteration "+str(i))
        end=time.perf_counter()
        assert store.history_stats("alpha")=={"SUCCEEDED":runs}
        with store.conn() as c:
            attempts=c.execute("SELECT COUNT(*) FROM attempts").fetchone()[0]
            outbox=c.execute("SELECT COUNT(*) FROM lineage_outbox").fetchone()[0]
        assert attempts==runs and outbox==2*runs
        return {"workload":"local SQLite + CSV; NOT Kubernetes or Airflow throughput",
                "runs":runs,"rows_per_run":rows,"rows_processed":runs*rows,
                "submission_seconds":round(enqueued-start,3),"execution_seconds":round(end-enqueued,3),
                "runs_per_second":round(runs/(end-enqueued),2),
                "rows_per_second":round(runs*rows/(end-enqueued),2),
                "attempts":attempts,"lineage_events":outbox,"all_runs_succeeded":True}


def main(argv: list[str] | None = None) -> None:
    parser=argparse.ArgumentParser(prog="sentinel",description="Sentinel self-service data platform")
    sub=parser.add_subparsers(dest="command",required=True)
    sub.add_parser("demo")
    p_bench=sub.add_parser("benchmark")
    p_bench.add_argument("--runs",type=int,default=100)
    p_bench.add_argument("--rows",type=int,default=1000)
    p_reg=sub.add_parser("register");p_reg.add_argument("file",type=Path)
    p_sub=sub.add_parser("submit");p_sub.add_argument("pipeline_id");p_sub.add_argument("--key",default=None)
    p_worker=sub.add_parser("worker");p_worker.add_argument("--once",action="store_true");p_worker.add_argument("--poll-seconds",type=float,default=2)
    p_sched=sub.add_parser("scheduler");p_sched.add_argument("--once",action="store_true");p_sched.add_argument("--poll-seconds",type=float,default=10)
    p_pub=sub.add_parser("publish-lineage");p_pub.add_argument("--once",action="store_true");p_pub.add_argument("--poll-seconds",type=float,default=10)
    p_seed=sub.add_parser("seed");p_seed.add_argument("--team",default="alpha")
    args=parser.parse_args(argv)
    if args.command=="demo":
        print(json.dumps(command_demo(),indent=2));return
    if args.command=="benchmark":
        print(json.dumps(benchmark(args.runs,args.rows),indent=2));return
    settings=Settings.from_env()
    store=Store(settings.db_path,settings.worker_lease_seconds,settings.max_concurrent_per_team,settings.namespace)
    if args.command=="seed":
        source=Path(__file__).resolve().parents[2]/"examples"/"data"/"alpha"/"orders.csv"
        # Installed wheels may omit examples; use a deterministic fallback.
        dest=settings.data_root/args.team/"input"/"raw"/"orders.csv"
        dest.parent.mkdir(parents=True,exist_ok=True)
        with dest.open("w",newline="",encoding="utf-8") as f:
            writer=csv.writer(f)
            writer.writerows([["order_id","customer_id","amount","order_date"],
                              ["1001","C-1","25.50","2026-01-01"],
                              ["1002","C-2","13.75","2026-01-02"],
                              ["1003","C-3","BAD","2026-01-03"]])
        print(dest);return
    if args.command=="register":
        with args.file.open(encoding="utf-8") as f:
            spec=PipelineSpec.model_validate(yaml.safe_load(f))
        if spec.team not in settings.api_keys.values():
            raise SystemExit("team is not in local API key configuration")
        row=store.register(spec)
        print(json.dumps({"id":row["id"],"version":row["version"]}));return
    if args.command=="submit":
        team=args.pipeline_id.split(".")[0]
        print(json.dumps(store.enqueue(args.pipeline_id,team,args.key or str(uuid.uuid4()))));return
    if args.command=="worker":
        worker=Worker(store,settings)
        while True:
            row=worker.process_once()
            if row: print(json.dumps({"id":row["id"],"status":row["status"],"attempt":row["attempt"]}),flush=True)
            if args.once: return
            if row is None: time.sleep(max(.1,args.poll_seconds))
    if args.command=="scheduler":
        while True:
            created=store.schedule_due()
            if created: print(json.dumps({"scheduled":[r["id"] for r in created]}),flush=True)
            if args.once: return
            time.sleep(max(.1,args.poll_seconds))
    if args.command=="publish-lineage":
        while True:
            print(json.dumps(publish_lineage(store,settings)),flush=True)
            if args.once: return
            time.sleep(max(.1,args.poll_seconds))


if __name__=="__main__":
    main()
