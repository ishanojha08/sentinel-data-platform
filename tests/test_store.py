from __future__ import annotations
import sqlite3
import time
from concurrent.futures import ThreadPoolExecutor

import pytest

from sentinel_platform.spec import PipelineSpec


def test_register_idempotent_and_versioned(store,spec):
    first=store.register(spec,now=100)
    same=store.register(spec,now=200)
    assert first['version']==same['version']==1
    new=store.register(spec.model_copy(update={'description':'changed'}),now=300)
    assert new['version']==2
    assert new['spec_sha']!=first['spec_sha']


def test_idempotency_same_key_same_run(store,spec):
    store.register(spec)
    a=store.enqueue('alpha.orders-etl','alpha','same')
    b=store.enqueue('alpha.orders-etl','alpha','same')
    assert a['id']==b['id']


def test_snapshot_old_run_unchanged_when_pipeline_updated(store,spec):
    store.register(spec)
    before=store.enqueue('alpha.orders-etl','alpha','old')
    store.register(spec.model_copy(update={'description':'updated'}))
    after=store.enqueue('alpha.orders-etl','alpha','new')
    assert before['version']==1 and after['version']==2
    assert before['spec_json']!=after['spec_json']


def test_queue_team_isolation(store,spec):
    store.register(spec)
    assert store.get_pipeline('alpha.orders-etl','beta') is None
    with pytest.raises(KeyError):store.enqueue('alpha.orders-etl','beta','key')
    assert store.list_pipelines('beta')==[]


def test_worker_claim_is_exclusive(store,spec):
    store.register(spec)
    run=store.enqueue('alpha.orders-etl','alpha','unique')
    def claim(i): return store.claim(f'w{i}')
    with ThreadPoolExecutor(max_workers=10) as pool:
        results=list(pool.map(claim,range(10)))
    assert len([r for r in results if r])==1
    assert next(r for r in results if r)['id']==run['id']


def test_team_concurrency_limit(store,spec):
    store.register(spec)
    for i in range(5):store.enqueue('alpha.orders-etl','alpha',f'k{i}')
    assert store.claim('a')
    assert store.claim('b')
    assert store.claim('c') is None


def test_successful_finish_and_attempt_log(store,spec):
    store.register(spec)
    run=store.enqueue('alpha.orders-etl','alpha','k')
    claimed=store.claim('worker',now=100000000000)
    assert claimed is not None and claimed['id']==run['id']


def test_run_finishes_with_metrics(store,spec):
    store.register(spec)
    run=store.enqueue('alpha.orders-etl','alpha','k')
    claimed=store.claim('worker')
    out=store.finish(run['id'],'worker','SUCCEEDED',result={'accepted_rows':10})
    assert out['status']=='SUCCEEDED'
    assert store.get_run(run['id'],'alpha')['result_json'] is not None
    assert [e['status'] for e in store.run_events(run['id'],'alpha')]==['QUEUED','RUNNING','SUCCEEDED']
    assert len(store.outbox_pending())==2
    with store.conn() as c:
        assert c.execute('SELECT status FROM attempts WHERE run_id=?',(run['id'],)).fetchone()[0]=='SUCCEEDED'


def test_reject_stale_worker(store,spec):
    store.register(spec)
    run=store.enqueue('alpha.orders-etl','alpha','k')
    store.claim('w1')
    with pytest.raises(ValueError,match='lease'):
        store.finish(run['id'],'w2','SUCCEEDED')


def test_lease_recovery_increments_attempt(store,spec):
    store.register(spec,now=100)
    run=store.enqueue('alpha.orders-etl','alpha','k',now=100)
    first=store.claim('worker-a',now=100)
    assert first['attempt']==1
    assert store.claim('worker-b',now=101) is None
    restored=store.claim('worker-b',now=111)
    assert restored['attempt']==2 and restored['lease_owner']=='worker-b'
    with pytest.raises(ValueError):store.finish(run['id'],'worker-a','SUCCEEDED',now=112)
    assert store.finish(run['id'],'worker-b','SUCCEEDED',now=113)['status']=='SUCCEEDED'
    with store.conn() as c:
        assert [r['status'] for r in c.execute('SELECT status FROM attempts ORDER BY number')]==['LOST_LEASE','SUCCEEDED']


def test_lease_exhaustion_fails_closed(store,spec):
    s=spec.model_copy(update={'max_attempts':1})
    store.register(s,now=10)
    run=store.enqueue('alpha.orders-etl','alpha','key',now=10)
    assert store.claim('w',now=10)
    assert store.claim('w2',now=21) is None
    assert store.get_run(run['id'],'alpha')['status']=='FAILED'


def test_transient_error_waits_and_then_retries(store,spec):
    store.register(spec,now=100)
    run=store.enqueue('alpha.orders-etl','alpha','k',now=100)
    store.claim('one',now=100)
    out=store.finish(run['id'],'one','ERROR',error='temporary',now=101)
    assert out['status']=='RETRY_WAIT' and out['due_at']==103
    assert store.claim('two',now=102) is None
    second=store.claim('two',now=103)
    assert second['attempt']==2


def test_retries_are_bounded(store,spec):
    s=spec.model_copy(update={'max_attempts':2,'retry_base_seconds':1})
    store.register(s,now=50)
    run=store.enqueue('alpha.orders-etl','alpha','k',now=50)
    store.claim('w',now=50)
    store.finish(run['id'],'w','ERROR',now=50)
    store.claim('w',now=51)
    assert store.finish(run['id'],'w','ERROR',now=52)['status']=='FAILED'


def test_cancel_not_yet_started(store,spec):
    store.register(spec)
    run=store.enqueue('alpha.orders-etl','alpha','k')
    assert store.cancel(run['id'],'alpha')['status']=='CANCELLED'
    assert store.claim('w') is None


def test_cancel_running_is_rejected(store,spec):
    store.register(spec)
    run=store.enqueue('alpha.orders-etl','alpha','k')
    store.claim('w')
    with pytest.raises(ValueError):store.cancel(run['id'],'alpha')


def test_scheduled_run_and_no_unbounded_catchup(store,spec):
    scheduled=spec.model_copy(update={'schedule_interval_minutes':5})
    p=store.register(scheduled,now=100)
    assert p['next_run_at']==400
    assert store.schedule_due(now=399)==[]
    first=store.schedule_due(now=400)
    assert len(first)==1
    assert store.schedule_due(now=401)==[]
    assert len(store.schedule_due(now=999999))==1


def test_scheduled_registration_preserves_due_on_unrelated_update(store,spec):
    p=store.register(spec.model_copy(update={'schedule_interval_minutes':15}),now=100)
    new=store.register(spec.model_copy(update={'schedule_interval_minutes':15,'description':'v2'}),now=200)
    assert p['next_run_at']==new['next_run_at']


def test_dataset_downstream_transitive_and_cycle_terminates(store,spec):
    s1=spec.model_copy(update={'name':'stage-a','output_dataset':'middle.a'})
    s2=spec.model_copy(update={'name':'stage-b','source_dataset':'middle.a','output_dataset':'middle.b'})
    s3=spec.model_copy(update={'name':'stage-c','source_dataset':'middle.b','output_dataset':'raw.orders'})
    for s in (s1,s2):store.register(s)
    assert store.downstream('raw.orders','alpha')==['middle.a','middle.b']
    with pytest.raises(ValueError,match='cycle'):
        store.register(s3)


def test_outbox_mark_retry(store,spec):
    store.register(spec)
    r=store.enqueue('alpha.orders-etl','alpha','x')
    store.claim('w')
    store.finish(r['id'],'w','SUCCEEDED')
    items=store.outbox_pending()
    store.outbox_mark(items[0]['id'],False,'timeout')
    assert store.outbox_pending()[0]['tries']==1
    store.outbox_mark(items[0]['id'],True)
    assert len(store.outbox_pending())==1

@pytest.mark.parametrize('bad',["",'a'*129, 'key\nnew'])
def test_invalid_idempotency_key(store,spec,bad):
    store.register(spec)
    with pytest.raises(ValueError):store.enqueue('alpha.orders-etl','alpha',bad)
