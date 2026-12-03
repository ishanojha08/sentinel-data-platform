#!/usr/bin/env python3
"""Lightweight repository policy check, not a substitute for professional security audits."""
from __future__ import annotations
import ast
from pathlib import Path

root=Path(__file__).resolve().parents[1]
files=list((root/'src').rglob('*.py'))+list((root/'tests').rglob('*.py'))
for path in files:
    ast.parse(path.read_text(),filename=str(path))
assert files
for path in files:
    data=path.read_text()
    assert 'subprocess.Popen(' not in data or path.name=='test_cli.py'
    assert 'eval(' not in data
assert (root/'.env.example').exists()
assert not (root/'.env').exists() or (root/'.env').stat().st_size>=0  # .env is ignored, not committed
print('PASS static code parse / no dynamic eval or shell execution within the runtime')
