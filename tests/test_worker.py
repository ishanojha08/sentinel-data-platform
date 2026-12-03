from __future__ import annotations
import csv
import json
from pathlib import Path
from unittest.mock import Mock

import pytest

from sentinel_platform.cli import benchmark, command_demo
from sentinel_platform.runner import Worker,publish_lineage


def test_end_to_end_worker(store,settings,spec,source):
    store.register(spec)
    run=store.enqueue('alpha.orders-etl','alpha','k')
    out=Worker(store,settings).process_once()
    assert out['status']=='SUCCEEDED'
    result=json.loads(out['result_json'])
    assert result['accepted_amount']=='20.00'
    assert Path(result['output_path']).exists()
    assert store.get_run(run['id'],'alpha')['status']=='SUCCEEDED'


def test_contract_failure_does_not_retry(store,settings,spec,source):
    s=spec.model_copy(update={'contract':spec.contract.model_copy(update={'max_invalid_ratio':0})})
    store.register(s)
    store.enqueue('alpha.orders-etl','alpha','k')
    out=Worker(store,settings).process_once()
    assert out['status']=='QUALITY_FAILED' and out['attempt']==1
    assert Worker(store,settings).process_once() is None


def test_fault_injection_retries_and_recovers(store,settings,spec,source):
    store.register(spec)
    r=store.enqueue('alpha.orders-etl','alpha','k')
    out=Worker(store,settings).process_once(inject_failure_after=1)
    assert out['status']=='RETRY_WAIT' and out['attempt']==1
    # Use deterministic time to make retry immediately eligible; later worker runs at real time.
    with store.conn(write=True) as c:
        c.execute('UPDATE runs SET due_at=0 WHERE id=?',(r['id'],))
    out=Worker(store,settings).process_once()
    assert out['status']=='SUCCEEDED' and out['attempt']==2


def test_missing_source_transient_then_terminal(store,settings,spec):
    s=spec.model_copy(update={'max_attempts':1})
    store.register(s)
    store.enqueue('alpha.orders-etl','alpha','key')
    assert Worker(store,settings).process_once()['status']=='FAILED'


def test_demo_executes():
    assert command_demo()['status']=='PASS'


def test_benchmark_self_validates():
    out=benchmark(runs=4,rows=12)
    assert out['rows_processed']==48 and out['all_runs_succeeded']


def test_lineage_publisher_no_endpoint(store,settings,spec,source):
    store.register(spec)
    store.enqueue('alpha.orders-etl','alpha','k')
    Worker(store,settings).process_once()
    r=publish_lineage(store,settings)
    assert r['published']==0 and r['pending']==2


def test_lineage_publisher_http_failure_and_success(store,settings,spec,source,monkeypatch):
    import httpx
    store.register(spec)
    store.enqueue('alpha.orders-etl','alpha','k')
    Worker(store,settings).process_once()
    cfg=settings.__class__(settings.db_path,settings.data_root,settings.api_keys,lineage_url='https://example.invalid/events')
    def fail(*args,**kwargs): raise httpx.TimeoutException('timeout')
    monkeypatch.setattr('sentinel_platform.runner.httpx.post',fail)
    assert publish_lineage(store,cfg)['published']==0
    response=Mock();response.raise_for_status=lambda:None
    monkeypatch.setattr('sentinel_platform.runner.httpx.post',lambda *args,**kw:response)
    assert publish_lineage(store,cfg)['published']==2


def test_lineage_event_fields(store,settings,spec,source):
    store.register(spec)
    run=store.enqueue('alpha.orders-etl','alpha','k')
    Worker(store,settings).process_once()
    events=[json.loads(x['event_json']) for x in store.outbox_pending()]
    assert [x['eventType'] for x in events]==['START','COMPLETE']
    assert all(x['run']['runId']==run['id'] for x in events)
    assert all(x['inputs'][0]['name']=='raw.orders' for x in events)
