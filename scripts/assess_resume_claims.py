#!/usr/bin/env python3
"""Fail-closed evidence gate for resume claims. No self-awarded distributed marks."""
from __future__ import annotations
import argparse
import json
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]


def read(name):
    p=ROOT/'artifacts'/name
    return json.loads(p.read_text()) if p.exists() else None


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--strict-local',action='store_true')
    p.add_argument('--strict-deployment',action='store_true')
    args=p.parse_args()
    local=read('local_verification.json')
    distributed=read('docker_verification.json')
    k8s=read('kubernetes_verification.json')
    airflow=read('airflow_verification.json')
    allowed={
        'developed_local_self_service_control_plane':bool(local and local.get('passed') and local.get('test_count',0)>=50),
        'benchmarked_local_control_plane':bool(local and local.get('passed') and local.get('benchmark',{}).get('all_runs_succeeded')),
        'verified_docker_worker_and_api':bool(distributed and distributed.get('passed')),
        'verified_kubernetes_deployment':bool(k8s and k8s.get('passed')),
        'verified_airflow_integration':bool(airflow and airflow.get('passed')),
    }
    print(json.dumps({'verified':allowed,'disclaimer':'Automated local evidence never implies cloud production readiness'},indent=2))
    if args.strict_local and not all(allowed[k] for k in ('developed_local_self_service_control_plane','benchmarked_local_control_plane')):
        raise SystemExit(2)
    if args.strict_deployment and not all(allowed.values()):
        raise SystemExit(3)


if __name__=='__main__':main()
