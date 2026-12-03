from __future__ import annotations
import pytest
from pydantic import ValidationError
from sentinel_platform.spec import PipelineSpec


def mutate(spec,**updates):
    return spec.model_dump(mode='json')|updates

@pytest.mark.parametrize('name',["a","Upper","a/b","../../", "a b", "x"*51,"a.1"])
def test_reject_bad_pipeline_names(spec,name):
    with pytest.raises(ValidationError): PipelineSpec.model_validate(mutate(spec,name=name))

@pytest.mark.parametrize('dataset',["../etc/passwd","orders","raw/../../secrets","raw.orders/test","raw..orders", "RAW.orders", "raw.orders.csv"])
def test_reject_bad_dataset_names(spec,dataset):
    with pytest.raises(ValidationError): PipelineSpec.model_validate(mutate(spec,source_dataset=dataset))

@pytest.mark.parametrize('extra',[{'command':'rm -rf /'},{'runtime':'python'},{'image':'evil'}])
def test_reject_arbitrary_execution_keys(spec,extra):
    with pytest.raises(ValidationError): PipelineSpec.model_validate(mutate(spec,**extra))

@pytest.mark.parametrize('bad',[{'unique_keys':['missing']},{'normalize_lowercase':['missing']},{'amount_column':'unknown'},
                               {'max_invalid_ratio':1.1},{'min_valid_rows':-1}])
def test_reject_bad_contracts(spec,bad):
    raw=spec.model_dump(mode='json');raw['contract'].update(bad)
    with pytest.raises(ValidationError): PipelineSpec.model_validate(raw)

@pytest.mark.parametrize('column_bad',[{'minimum':1,'dtype':'date'}, {'minimum':4,'maximum':3,'dtype':'decimal'},
                                        {'name':'a/b'},{'dtype':'exe'}])
def test_reject_invalid_column_rules(spec,column_bad):
    raw=spec.model_dump(mode='json');raw['contract']['columns'][0].update(column_bad)
    with pytest.raises(ValidationError): PipelineSpec.model_validate(raw)


def test_sha_stable(spec):
    assert spec.sha256()==spec.sha256()
    assert spec.sha256()!=spec.model_copy(update={'description':'new'}).sha256()


def test_cannot_output_to_input(spec):
    with pytest.raises(ValidationError): PipelineSpec.model_validate(mutate(spec,output_dataset='raw.orders'))


def test_max_attempts_bounds(spec):
    with pytest.raises(ValidationError): PipelineSpec.model_validate(mutate(spec,max_attempts=0))
    with pytest.raises(ValidationError): PipelineSpec.model_validate(mutate(spec,max_attempts=999))
