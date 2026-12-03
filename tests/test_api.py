from __future__ import annotations
import copy
from fastapi.testclient import TestClient
import pytest

from sentinel_platform.api import create_app

@pytest.fixture
def client(settings):
    return TestClient(create_app(settings))


def post(client,spec,api_key='alpha-key'):
    return client.post('/v1/pipelines',json=spec.model_dump(mode='json'),headers={'X-API-Key':api_key})


def test_health_and_metrics(client):
    assert client.get('/healthz').json()['status']=='ok'
    assert 'sentinel_http_requests_total' in client.get('/metrics').text
    assert '<html' in client.get('/').text

@pytest.mark.parametrize('key',[None,'wrong'])
def test_auth_required(client,key):
    headers={} if key is None else {'X-API-Key':key}
    assert client.get('/v1/pipelines',headers=headers).status_code==401


def test_cannot_register_for_other_team(client,spec):
    assert post(client,spec,'beta-key').status_code==403
    assert client.get('/v1/pipelines',headers={'X-API-Key':'beta-key'}).json()==[]


def test_registration_idempotency_and_submission(client,spec):
    assert post(client,spec).json()['version']==1
    assert post(client,spec).json()['version']==1
    headers={'X-API-Key':'alpha-key'}
    assert len(client.get('/v1/pipelines',headers=headers).json())==1
    payload={'idempotency_key':'user-request-1'}
    a=client.post('/v1/pipelines/alpha.orders-etl/runs',json=payload,headers=headers)
    b=client.post('/v1/pipelines/alpha.orders-etl/runs',json=payload,headers=headers)
    assert a.status_code==202 and a.json()['id']==b.json()['id']
    rid=a.json()['id']
    assert client.get(f'/v1/runs/{rid}',headers=headers).json()['status']=='QUEUED'
    assert [x['status'] for x in client.get(f'/v1/runs/{rid}/events',headers=headers).json()]==['QUEUED']
    assert len(client.get('/v1/runs',headers=headers).json())==1


def test_tenant_isolation_cannot_read_runs(client,spec):
    post(client,spec)
    rid=client.post('/v1/pipelines/alpha.orders-etl/runs',json={'idempotency_key':'k'},headers={'X-API-Key':'alpha-key'}).json()['id']
    h={'X-API-Key':'beta-key'}
    assert client.get(f'/v1/runs/{rid}',headers=h).status_code==404
    assert client.get(f'/v1/runs/{rid}/events',headers=h).status_code==404
    assert client.post(f'/v1/runs/{rid}/cancel',headers=h).status_code==404
    assert client.get('/v1/runs',headers=h).json()==[]


def test_cancel_succeeds_only_for_queued(client,spec):
    post(client,spec)
    h={'X-API-Key':'alpha-key'}
    rid=client.post('/v1/pipelines/alpha.orders-etl/runs',json={'idempotency_key':'k'},headers=h).json()['id']
    assert client.post(f'/v1/runs/{rid}/cancel',headers=h).json()['status']=='CANCELLED'
    assert client.post(f'/v1/runs/{rid}/cancel',headers=h).status_code==409


def test_pipeline_not_found(client):
    h={'X-API-Key':'alpha-key'}
    assert client.get('/v1/pipelines/unknown',headers=h).status_code==404
    assert client.post('/v1/pipelines/unknown/runs',json={'idempotency_key':'k'},headers=h).status_code==404


def test_invalid_spec_and_extra_fields(client,spec):
    raw=spec.model_dump(mode='json');raw['shell_command']='echo unsafe'
    assert client.post('/v1/pipelines',json=raw,headers={'X-API-Key':'alpha-key'}).status_code==422


def test_stats_and_downstream(client,spec):
    post(client,spec)
    h={'X-API-Key':'alpha-key'}
    assert client.get('/v1/lineage/downstream/raw.orders',headers=h).json()['downstream']==['curated.orders']
    client.post('/v1/pipelines/alpha.orders-etl/runs',json={'idempotency_key':'x'},headers=h)
    assert client.get('/v1/stats',headers=h).json()=={'QUEUED':1}
