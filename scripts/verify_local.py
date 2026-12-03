#!/usr/bin/env python3
"""Reproducible local verification. Re-executes tests, demo, resilience and benchmark."""
from __future__ import annotations
import datetime
import json
import os
import platform
import re
import subprocess
import sys
from pathlib import Path

ROOT=Path(__file__).resolve().parents[1]


def invoke(command: list[str]) -> dict:
    env={**os.environ,"PYTHONPATH":str(ROOT/"src")}
    p=subprocess.run(command,cwd=ROOT,env=env,capture_output=True,text=True,timeout=180)
    return {"command":" ".join(command),"returncode":p.returncode,"stdout":p.stdout[-12000:],"stderr":p.stderr[-4000:]}


def main():
    checks={
        "tests":invoke([sys.executable,"-m","pytest","-q","--disable-warnings"]),
        "demo":invoke([sys.executable,"-m","sentinel_platform","demo"]),
        "fault_injection":invoke([sys.executable,"scripts/fault_injection.py"]),
        "benchmark":invoke([sys.executable,"-m","sentinel_platform","benchmark","--runs","100","--rows","1000"]),
    }
    total=re.search(r"(\d+) passed",checks["tests"]["stdout"])
    benchmark=json.loads(checks["benchmark"]["stdout"]) if checks["benchmark"]["returncode"]==0 else None
    report={
        "generated_at_utc":datetime.datetime.now(datetime.timezone.utc).isoformat(),
        "platform":platform.platform(),"python":platform.python_version(),"cpu_count":os.cpu_count(),
        "verification_scope":"local FastAPI/SQLite/CSV engine; NOT Docker, Kubernetes, external Airflow or Terraform",
        "test_count":int(total.group(1)) if total else None,
        "benchmark":benchmark,
        "passed":all(x["returncode"]==0 for x in checks.values()),
        "checks":checks,
    }
    dest=ROOT/"artifacts"/"local_verification.json"
    dest.parent.mkdir(exist_ok=True)
    dest.write_text(json.dumps(report,indent=2,sort_keys=True),encoding="utf-8")
    print(json.dumps({k:v for k,v in report.items() if k!="checks"},indent=2))
    print("Report:",dest)
    if not report["passed"]:raise SystemExit(1)


if __name__=="__main__":main()
