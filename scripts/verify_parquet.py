"""Контроль Parquet: типы, счётчики, инварианты, природа проблемных записей."""
from __future__ import annotations

import argparse
import sys
from collections import Counter
from pathlib import Path


def _find_root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists() or (c / "config" / "settings.py").exists():
            return c
    raise RuntimeError("Корень проекта не найден")


ROOT = _find_root(Path(__file__).resolve())
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pyarrow.parquet as pq

from config.settings import settings


def show_schema(path: Path) -> None:
    pf = pq.ParquetFile(path)
    print(f"\n── {path.name}  строк={pf.metadata.num_rows:,}  "
          f"row_groups={pf.metadata.num_row_groups}  {path.stat().st_size/1048576:.1f} МБ")
    for f in pf.schema_arrow:
        print(f"   {f.name:24s} {f.type}")


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--id-file", type=int, default=47319347)
    ap.add_argument("--dataset", type=int, default=64018)
    args = ap.parse_args()

    base = settings.data_dir / "parquet"
    cpath = base / str(args.dataset) / str(args.id_file) / "contracts.parquet"
    ppath = base / str(args.dataset) / str(args.id_file) / "contract_positions.parquet"

    for p in (cpath, ppath):
        if p.exists():
            show_schema(p)

    print("\n=== Инвариант cost ≈ positions_sum (допуск 0.05) ===")
    t = pq.read_table(cpath, columns=["contract_id", "cost", "positions_count", "positions_sum"])
    rows = t.to_pylist()
    bad = [r for r in rows
           if r["cost"] is not None and r["positions_sum"] is not None
           and abs(r["cost"] - r["positions_sum"]) > 0.05]
    print(f"   контрактов: {len(rows):,}, выше допуска: {len(bad)}")
    for r in bad[:5]:
        print(f"   {r}")
    zero_cost = sum(1 for r in rows if r["cost"] == 0)
    no_pos = sum(1 for r in rows if r["positions_count"] == 0)
    print(f"   cost=0: {zero_cost:,}, positions_count=0: {no_pos:,}")

    print("\n=== Природа zero_qty и no_pos_id ===")
    t = pq.read_table(ppath, columns=["contract_id", "position_seq", "position_id",
                                      "kpgz_code", "quantity", "position_sum", "unit_price"])
    prows = t.to_pylist()
    print(f"   позиций: {len(prows):,}")

    qty_null = sum(1 for r in prows if r["quantity"] is None)
    qty_zero = sum(1 for r in prows if r["quantity"] == 0)
    qty_neg = sum(1 for r in prows if r["quantity"] is not None and r["quantity"] < 0)
    print(f"   quantity IS NULL: {qty_null:,}")
    print(f"   quantity = 0:     {qty_zero:,}")
    print(f"   quantity < 0:     {qty_neg:,}")

    noid = [r for r in prows if r["position_id"] is None]
    print(f"   position_id IS NULL: {len(noid):,}")
    for r in noid[:3]:
        print(f"      пример: {r}")

    print("\n   топ КПГЗ среди позиций без количества:")
    cnt = Counter(r["kpgz_code"] for r in prows
                  if r["quantity"] is None or r["quantity"] == 0)
    for code, n in cnt.most_common(10):
        print(f"      {n:8,}  {code}")

    print("\n=== Уникальность ключа (contract_id, position_seq) ===")
    keys = {(r["contract_id"], r["position_seq"]) for r in prows}
    print(f"   уникальных: {len(keys):,} из {len(prows):,} → дублей {len(prows)-len(keys):,}")


if __name__ == "__main__":
    main()