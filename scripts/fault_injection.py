#!/usr/bin/env python3
"""Exercise local-worker lease reclamation and persistent recovery (no Docker required)."""
from __future__ import annotations
import csv
import json
import tempfile
import time
from pathlib import Path

from sentinel_platform.runner import Worker
from sentinel_platform.settings import Settings
from sentinel_platform.spec import PipelineSpec
from sentinel_platform.store import Store


def main():
    with tempfile.TemporaryDirectory(prefix="sentinel-recovery-") as tmp:
        root=Path(tmp)
        settings=Settings(root/"control.sqlite",root/"data",{"key":"alpha"},worker_lease_seconds=1)
        src=settings.data_root/"alpha"/"input"/"raw"/"payments.csv"
        src.parent.mkdir(parents=True,exist_ok=True)
        with src.open('w',newline='') as f:
            w=csv.writer(f);w.writerows([['payment_id','amount'],['p-1','10.10'],['p-2','21.23']])
        spec=PipelineSpec.model_validate({
            'name':'recovery-demo','team':'alpha','source_dataset':'raw.payments','output_dataset':'curated.payments',
            'contract':{'columns':[{'name':'payment_id'},{'name':'amount','dtype':'decimal','minimum':'0'}],
                        'unique_keys':['payment_id'],'amount_column':'amount'}})
        store=Store(settings.db_path,lease_seconds=1)
        store.register(spec)
        queued=store.enqueue('alpha.recovery-demo','alpha','single-customer-request')
        first=store.claim('simulated-dead-worker')
        assert first and first['attempt']==1
        # A deliberately abandoned lease emulates an abrupt process death. The next
        # worker can claim it only after the lease deadline has passed.
        time.sleep(1.1)
        outcome=Worker(store,settings,'restored-worker').process_once()
        assert outcome and outcome['status']=='SUCCEEDED' and outcome['attempt']==2
        assert json.loads(outcome['result_json'])['accepted_amount']=='31.33'
        with store.conn() as c:
            attempts=[r['status'] for r in c.execute('SELECT status FROM attempts ORDER BY number')]
        assert attempts==['LOST_LEASE','SUCCEEDED']
        print(json.dumps({'status':'PASS','scenario':'abandoned worker lease, reclaimed and finished',
                          'attempts':attempts,'cash_total':'31.33','same_run_id':outcome['id']==queued['id']}))


if __name__=='__main__':main()
