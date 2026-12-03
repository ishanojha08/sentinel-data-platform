from __future__ import annotations
import json
from pathlib import Path

import pytest

from sentinel_platform.runner import Worker
from sentinel_platform.quality import execute_csv
from sentinel_platform.spec import PipelineSpec


def test_complete_upstream_automatically_enqueues_downstream(store,settings,spec,source):
    down=spec.model_copy(update={'name':'orders-curate',
                                  'source_dataset':'curated.orders',
                                  'output_dataset':'analytics.orders'})
    store.register(spec)
    store.register(down)
    original=store.enqueue('alpha.orders-etl','alpha','input-run')
    worker=Worker(store,settings)
    first=worker.process_once()
    assert first['id']==original['id'] and first['status']=='SUCCEEDED'
    children=[r for r in store.list_runs('alpha') if r['pipeline_id']=='alpha.orders-curate']
    assert len(children)==1
    child=children[0]
    result_first=json.loads(first['result_json'])
    assert child['source_override']==result_first['output_path']
    assert Path(child['source_override']).is_file()
    second=worker.process_once()
    assert second['id']==child['id'] and second['status']=='SUCCEEDED'
    result_second=json.loads(second['result_json'])
    assert result_second['accepted_rows']==2
    assert result_second['quarantined_rows']==0
    assert result_second['accepted_amount']=='20.00'
    assert store.current_dataset('alpha','curated.orders')['run_id']==original['id']
    assert store.current_dataset('alpha','analytics.orders')['run_id']==child['id']
    assert len(store.dataset_history('alpha','analytics.orders'))==1
    assert store.downstream('raw.orders','alpha')==['analytics.orders','curated.orders']


def test_three_stage_chain_terminates(store,settings,spec,source):
    middle=spec.model_copy(update={'name':'stage-b','source_dataset':'curated.orders','output_dataset':'analytics.orders'})
    last=spec.model_copy(update={'name':'stage-c','source_dataset':'analytics.orders','output_dataset':'reporting.orders'})
    for s in (spec,middle,last):store.register(s)
    store.enqueue('alpha.orders-etl','alpha','first')
    worker=Worker(store,settings)
    assert [worker.process_once()['status'] for _ in range(3)]==['SUCCEEDED']*3
    assert worker.process_once() is None
    assert [x['pipeline_id'] for x in reversed(store.list_runs('alpha'))]==['alpha.orders-etl','alpha.stage-b','alpha.stage-c']
    assert len(store.dataset_history('alpha','reporting.orders'))==1


def test_failed_quality_does_not_trigger_child(store,settings,spec,source):
    strict=spec.model_copy(update={'contract':spec.contract.model_copy(update={'max_invalid_ratio':0.0})})
    down=spec.model_copy(update={'name':'down','source_dataset':'curated.orders','output_dataset':'reporting.orders'})
    for s in (strict,down):store.register(s)
    store.enqueue('alpha.orders-etl','alpha','bad')
    assert Worker(store,settings).process_once()['status']=='QUALITY_FAILED'
    assert len(store.list_runs('alpha'))==1
    assert store.current_dataset('alpha','curated.orders') is None


def test_reject_duplicate_producers(store,spec):
    store.register(spec)
    second=spec.model_copy(update={'name':'other-producer'})
    with pytest.raises(ValueError,match='already produced'):store.register(second)


def test_reject_changing_registered_graph_to_cycle(store,spec):
    a=spec.model_copy(update={'name':'stage-a','output_dataset':'stage.a'})
    b=spec.model_copy(update={'name':'stage-b','source_dataset':'stage.a','output_dataset':'stage.b'})
    store.register(a);store.register(b)
    invalid=a.model_copy(update={'source_dataset':'stage.b'})
    with pytest.raises(ValueError,match='cycle'):store.register(invalid)


def test_downstream_sources_remain_immutable_after_newer_upstream_completion(store,settings,spec,source):
    down=spec.model_copy(update={'name':'dependent','source_dataset':'curated.orders','output_dataset':'reporting.orders'})
    store.register(spec);store.register(down)
    store.enqueue('alpha.orders-etl','alpha','p1')
    worker=Worker(store,settings)
    a=worker.process_once()
    first_child=[r for r in store.list_runs('alpha') if r['pipeline_id']=='alpha.dependent'][0]
    store.enqueue('alpha.orders-etl','alpha','p2')
    # Manually force next claim to be the latest upstream before the dependent by
    # claiming and finishing direct, without allowing the worker to select child.
    upstream2=[r for r in store.list_runs('alpha') if r['pipeline_id']=='alpha.orders-etl' and r['id']!=a['id']][0]
    # If queued child executes first, that's still correct. The invariant is that
    # source_override never changes when newer upstream output appears.
    while True:
        nxt=worker.process_once()
        if nxt is None:break
    persisted=store.get_run(first_child['id'],'alpha')
    assert persisted['source_override']==first_child['source_override']
    assert json.loads(persisted['result_json'])['accepted_rows']==2


def test_api_dataset_versions_scoped(settings,spec,source):
    from fastapi.testclient import TestClient
    from sentinel_platform.api import create_app
    app=create_app(settings)
    with TestClient(app) as client:
        headers={'X-API-Key':'alpha-key'}
        client.post('/v1/pipelines',json=spec.model_dump(mode='json'),headers=headers)
        client.post('/v1/pipelines/alpha.orders-etl/runs',json={'idempotency_key':'k'},headers=headers)
        Worker(app.state.context.store,settings).process_once()
        response=client.get('/v1/datasets/curated.orders/versions',headers=headers)
        assert response.status_code==200 and len(response.json())==1
        assert client.get('/v1/datasets/curated.orders/versions',headers={'X-API-Key':'beta-key'}).json()==[]
