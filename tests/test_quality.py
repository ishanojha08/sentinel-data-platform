from __future__ import annotations
import csv
import json
from pathlib import Path
from decimal import Decimal

import pytest

from sentinel_platform.quality import QualityFailure, dataset_path, execute_csv
from sentinel_platform.spec import PipelineSpec


def write(source,records,columns=('order_id','customer_id','amount','order_date')):
    with source.open('w',newline='',encoding='utf8') as f:
        w=csv.writer(f);w.writerow(columns);w.writerows(records)


def run(spec,settings,source):
    return execute_csv(spec,settings.data_root,'00000000-0000-4000-8000-000000000001',1)


def test_valid_and_quarantine(spec,settings,source):
    result=run(spec,settings,source)
    assert (result['accepted_rows'],result['quarantined_rows'],result['accepted_amount'])==(2,1,'20.00')
    with open(result['output_path'],newline='') as f:
        rows=list(csv.DictReader(f))
    assert rows[0]['customer_id']=='a'
    with open(result['quarantine_path'],newline='') as f:
        errors=list(csv.DictReader(f))
    assert errors[0]['error_reason']=='invalid:amount'
    assert json.loads(Path(result['quality_report']).read_text())==result


def test_quality_contract_blocks_incorrect_data(spec,settings,source):
    strict=spec.model_copy(update={'contract':spec.contract.model_copy(update={'max_invalid_ratio':0})})
    with pytest.raises(QualityFailure) as err: run(strict,settings,source)
    assert err.value.result['accepted_rows']==2
    assert Path(err.value.result['quarantine_path']).exists()


def test_fraction_boundary_passes(spec,settings,source):
    write(source,[['1','A','1','2026-01-01'],['2','B','BAD','2026-01-02']])
    assert run(spec,settings,source)['invalid_ratio']==.5


def test_min_rows_applied_after_quarantine(spec,settings,source):
    stricter=spec.model_copy(update={'contract':spec.contract.model_copy(update={'min_valid_rows':3})})
    with pytest.raises(QualityFailure): run(stricter,settings,source)

@pytest.mark.parametrize('bad,expected',[
    ('-1','invalid:amount'),('NaN','invalid:amount'),('Infinity','invalid:amount'),('1e999999','invalid:amount'),
    ('abc','invalid:amount'),('','missing:amount')])
def test_reject_invalid_amounts(spec,settings,source,bad,expected):
    write(source,[['1','A',bad,'2026-01-01'],['2','B','2','2026-01-02']])
    result=run(spec,settings,source)
    with open(result['quarantine_path']) as f:
        badrow=next(csv.DictReader(f))
    assert badrow['error_reason']==expected


def test_detect_duplicate_key(spec,settings,source):
    write(source,[['1','A','10','2026-01-01'],['1','B','20','2026-01-02']])
    with open(run(spec,settings,source)['quarantine_path']) as f:
        assert next(csv.DictReader(f))['error_reason']=='duplicate_key'

@pytest.mark.parametrize('bad_date',["2026-99-20","01/02/2026","not-a-date"])
def test_detect_invalid_date(spec,settings,source,bad_date):
    write(source,[['1','A','2',bad_date],['2','B','1','2026-01-02']])
    with open(run(spec,settings,source)['quarantine_path']) as f:
        assert next(csv.DictReader(f))['error_reason']=='invalid:order_date'


def test_missing_header_fails_closed(spec,settings,source):
    write(source,[['1','A','12']],columns=('order_id','customer_id','amount'))
    with pytest.raises(ValueError,match='missing input columns'): run(spec,settings,source)


def test_extra_header_fails_closed(spec,settings,source):
    write(source,[['1','A','12','2026-01-01','x']],columns=('order_id','customer_id','amount','order_date','surprise'))
    with pytest.raises(ValueError,match='unexpected columns'):run(spec,settings,source)


def test_malformed_csv_row_is_quarantined(spec,settings,source):
    write(source,[['1','A','12','2026-01-01','extra'],['2','B','1','2026-01-02']])
    with open(run(spec,settings,source)['quarantine_path']) as f:
        assert next(csv.DictReader(f))['error_reason']=='malformed_csv'


def test_failure_injection_aborts_before_commits(spec,settings,source):
    with pytest.raises(RuntimeError,match='injected worker failure'):
        execute_csv(spec,settings.data_root,'a',1,fail_after_rows=1)
    assert not (dataset_path(settings.data_root,spec,True)/'a'/'attempt-1'/'clean.csv').exists()
    assert not (dataset_path(settings.data_root,spec,True)/'a'/'attempt-1'/'quarantine.csv').exists()


def test_symlink_escape_is_rejected(spec,settings,source,tmp_path):
    outside=tmp_path/'private.csv';outside.write_text('secret')
    source.unlink();source.symlink_to(outside)
    with pytest.raises(ValueError,match='escaped'): run(spec,settings,source)


def test_lease_loss_aborts(spec,settings,source):
    with pytest.raises(RuntimeError,match='lost lease'):
        execute_csv(spec,settings.data_root,'a',1,heartbeat=lambda:False)


def test_amount_precision_not_float(spec,settings,source):
    write(source,[['1','A','0.10','2026-01-01'],['2','B','0.20','2026-01-02']])
    assert run(spec,settings,source)['accepted_amount']=='0.30'


def test_empty_file_fails_quality(spec,settings,source):
    write(source,[])
    with pytest.raises(QualityFailure) as exc: run(spec,settings,source)
    assert exc.value.result['input_rows']==0
