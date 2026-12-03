from __future__ import annotations
import csv
from pathlib import Path

import pytest

from sentinel_platform.settings import Settings
from sentinel_platform.spec import PipelineSpec
from sentinel_platform.store import Store


@pytest.fixture
def settings(tmp_path):
    return Settings(tmp_path/'metadata.sqlite', tmp_path/'data', {'alpha-key':'alpha','beta-key':'beta'},
                    worker_lease_seconds=10,max_concurrent_per_team=2)


@pytest.fixture
def store(settings):
    return Store(settings.db_path,settings.worker_lease_seconds,settings.max_concurrent_per_team)


@pytest.fixture
def spec():
    return PipelineSpec.model_validate({
        'name':'orders-etl','team':'alpha','source_dataset':'raw.orders','output_dataset':'curated.orders',
        'max_attempts':3,'retry_base_seconds':2,
        'contract':{
            'columns':[{'name':'order_id','dtype':'integer'},{'name':'customer_id'},
                       {'name':'amount','dtype':'decimal','minimum':'0'},{'name':'order_date','dtype':'date'}],
            'unique_keys':['order_id'],'normalize_lowercase':['customer_id'],'amount_column':'amount',
            'max_invalid_ratio':.5}
    })


@pytest.fixture
def source(settings):
    path=settings.data_root/'alpha'/'input'/'raw'/'orders.csv'
    path.parent.mkdir(parents=True,exist_ok=True)
    with path.open('w',newline='',encoding='utf8') as f:
        w=csv.writer(f)
        w.writerows([['order_id','customer_id','amount','order_date'],
                     ['1','A','12.50','2026-01-01'],['2','B','7.50','2026-01-02'],
                     ['3','C','BAD','2026-01-03']])
    return path
