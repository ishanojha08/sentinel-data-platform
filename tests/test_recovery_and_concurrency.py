from __future__ import annotations
import csv
import json
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path

from sentinel_platform.quality import execute_csv
from sentinel_platform.runner import Worker
from sentinel_platform.settings import Settings
from sentinel_platform.store import Store


def test_concurrent_workers_exclusive_and_reconciled(store,settings,spec,source):
    store.register(spec)
    for i in range(24):store.enqueue('alpha.orders-etl','alpha',f'concurrent-{i}')
    def run_worker(i):
        worker=Worker(store,settings,f'parallel-{i}')
        count=0
        while True:
            result=worker.process_once()
            if result is None:break
            assert result['status']=='SUCCEEDED'
            assert json.loads(result['result_json'])['accepted_amount']=='20.00'
            count+=1
        return count
    with ThreadPoolExecutor(max_workers=6) as pool:
        consumed=list(pool.map(run_worker,range(6)))
    assert sum(consumed)==24
    with store.conn() as c:
        assert c.execute('SELECT COUNT(*) FROM attempts').fetchone()[0]==24
        assert c.execute('SELECT COUNT(*) FROM runs WHERE status="SUCCEEDED"').fetchone()[0]==24


def test_lease_crash_recover_real_clock(store,settings,spec,source):
    store.register(spec)
    r=store.enqueue('alpha.orders-etl','alpha','crash')
    first=store.claim('abandoned-worker')
    assert first['attempt']==1
    # Simulate unexpected process death: lease expires without finish() or heartbeat().
    with store.conn(write=True) as c:
        c.execute('UPDATE runs SET lease_until=? WHERE id=?',(time.time()-1,r['id']))
    recovered=Worker(store,settings,worker_id='recovery-worker').process_once()
    assert recovered['status']=='SUCCEEDED' and recovered['attempt']==2
    with store.conn() as c:
        statuses=[x['status'] for x in c.execute('SELECT status FROM attempts WHERE run_id=? ORDER BY number',(r['id'],))]
        assert statuses==['LOST_LEASE','SUCCEEDED']


def test_schema_drift_quarantines_whole_run(store,settings,spec,source):
    store.register(spec)
    with source.open('a',encoding='utf8') as f:pass
    source.write_text('order_id,customer_id,amount,order_date,extra\n1,A,12.50,2026-01-01,x\n')
    store.enqueue('alpha.orders-etl','alpha','schema-change')
    result=Worker(store,settings).process_once()
    assert result['status']=='QUALITY_FAILED' and result['attempt']==1


def test_csv_formula_injection_is_escaped(spec,settings,source):
    source.write_text('order_id,customer_id,amount,order_date\n1,=HYPERLINK("http://evil.test"),12.50,2026-01-01\n',encoding='utf8')
    out=execute_csv(spec,settings.data_root,'safe',1)
    with open(out['output_path'],newline='') as f:
        rows=list(csv.DictReader(f))
    assert rows[0]['customer_id'].startswith("'=")


def test_error_quarantine_formula_injection_escaped(spec,settings,source):
    source.write_text('order_id,customer_id,amount,order_date\n1,=2+2,BAD,2026-01-01\n2,OK,1.00,2026-01-02\n',encoding='utf8')
    out=execute_csv(spec,settings.data_root,'safe',1)
    with open(out['quarantine_path'],newline='') as f:
        assert next(csv.DictReader(f))['customer_id']=="'=2+2"


def test_no_tenant_injection_in_dataset_path(settings,spec,source):
    from sentinel_platform.spec import PipelineSpec
    raw=spec.model_dump(mode='json');raw['team']='beta'
    beta=PipelineSpec.model_validate(raw)
    # Same dataset path under another team cannot read alpha's input.
    from pytest import raises
    with raises(FileNotFoundError):execute_csv(beta,settings.data_root,'b',1)
