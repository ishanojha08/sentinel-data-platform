#!/usr/bin/env python3
"""Verify an Airflow 3 DAG run from a connected external Airflow API v2 service."""
from __future__ import annotations
import argparse
import datetime
import json
import os
from pathlib import Path
from urllib.parse import quote

import httpx


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--base-url',default=os.getenv('AIRFLOW_API_URL'))
    p.add_argument('--dag-id',default='sentinel_orders_demo')
    p.add_argument('--dag-run-id',required=True)
    args=p.parse_args()
    if not args.base_url: p.error('set --base-url or AIRFLOW_API_URL')
    token=os.environ.get('AIRFLOW_API_TOKEN')
    if not token:p.error('AIRFLOW_API_TOKEN required')
    path=f'/api/v2/dags/{quote(args.dag_id,safe="")}/dagRuns/{quote(args.dag_run_id,safe="")}'
    result=httpx.get(args.base_url.rstrip('/')+path,headers={'Authorization':'Bearer '+token},timeout=10)
    result.raise_for_status()
    data=result.json()
    if data.get('state')!='success':raise SystemExit('Airflow DAG run is not successful')
    report={'passed':True,'dag_id':args.dag_id,'dag_run_id':args.dag_run_id,
            'scope':'External Airflow 3 DAG run reached success; Kubernetes not implied',
            'verified_at_utc':datetime.datetime.now(datetime.timezone.utc).isoformat()}
    Path('artifacts').mkdir(exist_ok=True)
    Path('artifacts/airflow_verification.json').write_text(json.dumps(report,indent=2))
    print(json.dumps(report,indent=2))


if __name__=='__main__': main()
