#!/usr/bin/env python3
"""Deterministic synthetic source generator for local CSV throughput experiments."""
from __future__ import annotations
import argparse
import csv
from decimal import Decimal
from pathlib import Path


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--rows',type=int,default=50000)
    p.add_argument('--output',type=Path,default=Path('.sentinel/data/alpha/input/raw/orders.csv'))
    a=p.parse_args()
    if not 1<=a.rows<=2_000_000: p.error('rows must be 1..2,000,000')
    a.output.parent.mkdir(parents=True,exist_ok=True)
    with a.output.open('w',newline='',encoding='utf-8') as f:
        w=csv.writer(f);w.writerow(['order_id','customer_id','amount','order_date'])
        for i in range(1,a.rows+1):
            w.writerow([i,f'C-{i%25000}',f'{(i%5000)*0.01:.2f}','2026-01-01'])
    print(f'Generated {a.rows:,} synthetic orders into {a.output} (not processed yet)')


if __name__=='__main__':main()
