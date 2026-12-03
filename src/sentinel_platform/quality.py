"""Streaming CSV contract validation, deterministic transformations, and quarantines.

This is a small, transparent execution engine for the control-plane demonstration.
It deliberately does NOT execute arbitrary user-supplied Python or SQL.
"""
from __future__ import annotations

import csv
import json
import os
import tempfile
from datetime import date
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Callable

from sentinel_platform.spec import ColumnRule, PipelineSpec


class QualityFailure(Exception):
    def __init__(self, message: str, result: dict):
        super().__init__(message)
        self.result = result


def _within(root: Path, path: Path) -> Path:
    root = root.resolve()
    p = path.resolve()
    if not p.is_relative_to(root):
        raise ValueError("dataset path escaped data root")
    return p


def dataset_path(root: Path, spec: PipelineSpec, output: bool = False) -> Path:
    name = spec.output_dataset if output else spec.source_dataset
    base = root / spec.team / ("output" if output else "input")
    # Dotted names are constrained by the spec; no slashes or traversal permitted.
    return _within(root, base / Path(*name.split(".")))


def _convert(text: str, rule: ColumnRule) -> str:
    if rule.dtype == "string":
        return text
    if rule.dtype == "date":
        return date.fromisoformat(text).isoformat()
    if rule.dtype == "integer":
        # bools/floats do not qualify as integer inputs.
        parsed = int(text)
        if str(parsed) != text and f"+{parsed}" != text:
            raise ValueError("integer must not contain decimal representation")
        number = Decimal(parsed)
    else:
        number = Decimal(text)
        if not number.is_finite() or (number != 0 and number.adjusted() > 18):
            raise ValueError("decimal must be finite and within practical financial magnitude")
    if rule.minimum is not None and number < rule.minimum:
        raise ValueError("below minimum")
    if rule.maximum is not None and number > rule.maximum:
        raise ValueError("above maximum")
    return str(number)


def _atomic_csv(path: Path, columns: list[str], rows: list[dict[str,str]]) -> None:
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", encoding="utf-8", newline="", dir=path.parent, delete=False) as f:
        tmp = Path(f.name)
        w = csv.DictWriter(f, fieldnames=columns, extrasaction="ignore")
        w.writeheader()
        w.writerows(rows)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,path)


def _atomic_json(path: Path, data: dict) -> None:
    path.parent.mkdir(parents=True,exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w",encoding="utf-8",dir=path.parent,delete=False) as f:
        tmp=Path(f.name)
        json.dump(data,f,indent=2,sort_keys=True)
        f.flush()
        os.fsync(f.fileno())
    os.replace(tmp,path)


def _excel_safe(value: str) -> str:
    # Avoid formula execution when somebody opens a generated CSV in Excel.
    return "'" + value if value and value.lstrip().startswith(("=", "+", "-", "@")) else value


def execute_csv(spec: PipelineSpec, data_root: Path, run_id: str, attempt: int,
                heartbeat: Callable[[], bool] | None = None,
                fail_after_rows: int | None = None,
                source_override: Path | None = None) -> dict:
    source = source_override if source_override is not None else dataset_path(data_root,spec).with_suffix(".csv")
    # Worker-assigned upstream artifact must still belong to this team.
    _within(data_root/spec.team,source)
    if not source.is_file():
        raise FileNotFoundError("source dataset not found")
    if source.stat().st_size > 512 * 1024 * 1024:
        raise ValueError("CSV exceeds 512MB demo execution limit")
    destination = dataset_path(data_root,spec,output=True) / run_id / f"attempt-{attempt}"
    _within(data_root,destination)
    destination.mkdir(parents=True,exist_ok=True)
    contract=spec.contract
    columns=[c.name for c in contract.columns]
    rules={c.name:c for c in contract.columns}
    seen=set()
    total=0
    accepted=0
    rejected=0
    amount=Decimal("0")
    clean_temp=None
    bad_temp=None
    try:
        with (source.open("r",encoding="utf-8-sig",newline="") as f,
              tempfile.NamedTemporaryFile(mode="w",encoding="utf-8",newline="",dir=destination,delete=False) as good,
              tempfile.NamedTemporaryFile(mode="w",encoding="utf-8",newline="",dir=destination,delete=False) as bad):
            clean_temp=Path(good.name)
            bad_temp=Path(bad.name)
            writer=csv.DictWriter(good,fieldnames=columns)
            err_writer=csv.DictWriter(bad,fieldnames=columns+["error_reason"])
            writer.writeheader()
            err_writer.writeheader()
            reader=csv.DictReader(f)
            headers=reader.fieldnames or []
            if len(headers)!=len(set(headers)):
                raise ValueError("duplicate CSV header names")
            missing=[name for name in columns if name not in headers]
            if missing:
                raise ValueError("missing input columns: "+",".join(missing))
            extra=[h for h in headers if h not in columns]
            if extra:
                raise ValueError("unexpected columns (contract mismatch): "+",".join(extra))
            for row in reader:
                total += 1
                if total % 250 == 0 and heartbeat is not None and not heartbeat():
                    raise RuntimeError("worker lost lease")
                if fail_after_rows is not None and total > fail_after_rows:
                    raise RuntimeError("injected worker failure for resilience test")
                record={}
                reason=None
                if None in row or any(v is None for v in row.values()):
                    reason="malformed_csv"
                else:
                    for name in columns:
                        rule=rules[name]
                        original=(row[name] or "").strip()
                        if not original and rule.required:
                            reason=f"missing:{name}"
                            break
                        if not original:
                            record[name]=""
                            continue
                        try:
                            value=_convert(original,rule)
                            if name in contract.normalize_lowercase:
                                value=value.lower()
                            record[name]=value
                        except (ValueError,InvalidOperation,OverflowError):
                            reason=f"invalid:{name}"
                            break
                    if reason is None and contract.unique_keys:
                        key=tuple(record[k] for k in contract.unique_keys)
                        if key in seen:
                            reason="duplicate_key"
                        else:
                            seen.add(key)
                if reason:
                    rejected+=1
                    err_writer.writerow({**{k:_excel_safe(row.get(k) or "") for k in columns},"error_reason":reason})
                else:
                    accepted+=1
                    writer.writerow({name:_excel_safe(record[name]) if rules[name].dtype=="string" else record[name] for name in columns})
                    if contract.amount_column and record[contract.amount_column]:
                        amount += Decimal(record[contract.amount_column])
            good.flush();os.fsync(good.fileno())
            bad.flush();os.fsync(bad.fileno())
        invalid_ratio=rejected/total if total else 0.0
        result={
            "run_id":run_id,"attempt":attempt,"input_rows":total,"accepted_rows":accepted,
            "quarantined_rows":rejected,"invalid_ratio":round(invalid_ratio,9),
            "accepted_amount":str(amount) if contract.amount_column else None,
            "source_dataset":spec.source_dataset,"output_dataset":spec.output_dataset,
            "output_path":str(destination / "clean.csv"),
            "quarantine_path":str(destination / "quarantine.csv"),
            "quality_report":str(destination / "quality_report.json"),
        }
        if heartbeat is not None and not heartbeat():
            raise RuntimeError("worker lost lease before publishing output")
        os.replace(clean_temp,destination/"clean.csv")
        clean_temp=None
        os.replace(bad_temp,destination/"quarantine.csv")
        bad_temp=None
        _atomic_json(destination / "quality_report.json",result)
        if accepted < contract.min_valid_rows or invalid_ratio > contract.max_invalid_ratio:
            raise QualityFailure("data contract violated",result)
        if heartbeat is not None and not heartbeat():
            raise RuntimeError("worker lost lease before success acknowledgement")
        return result
    finally:
        if clean_temp is not None: clean_temp.unlink(missing_ok=True)
        if bad_temp is not None: bad_temp.unlink(missing_ok=True)
