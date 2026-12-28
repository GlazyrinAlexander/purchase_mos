"""Качество частей party_keys во время загрузки. Только чтение, БД не меняет."""
from __future__ import annotations

import argparse
import json
import sys
from datetime import datetime
from pathlib import Path


def _root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists():
            return c
    raise RuntimeError("Корень проекта не найден")


ROOT = _root(Path(__file__).resolve())
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pyarrow as pa
import pyarrow.compute as pc
import pyarrow.parquet as pq
import psycopg2

from ingestion.common.paths import DATA
from ingestion.common.pg import dsn


def parse_date(stem: str):
    for fmt in ("%d.%m.%Y", "%Y-%m-%d"):
        try:
            return datetime.strptime(stem, fmt).date()
        except ValueError:
            continue
    return None


def dim_ids(table: str, col: str) -> pa.Array:
    conn = psycopg2.connect(dsn())
    try:
        with conn.cursor() as cur:
            cur.execute(f"SELECT {col} FROM raw.{table} WHERE {col} IS NOT NULL")
            return pa.array([r[0] for r in cur.fetchall()], type=pa.int64())
    finally:
        conn.close()


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", type=int, default=64018)
    ap.add_argument("--id-file", type=int, required=True)
    args = ap.parse_args()

    parts_dir = DATA / "api_keys" / str(args.dataset) / str(args.id_file)
    parts = sorted(parts_dir.glob("*.parquet"))
    if not parts:
        sys.exit(f"Нет частей в {parts_dir}")

    print(f"Частей: {len(parts)}")
    tables, bad_date_files = [], []
    for p in parts:
        t = pq.read_table(p, columns=["contract_id", "customer_id",
                                      "supplier_id", "conclusion_date"])
        expected = parse_date(p.stem)
        if expected is not None and t.num_rows:
            got = pc.unique(t["conclusion_date"]).to_pylist()
            if any(d != expected for d in got if d is not None):
                bad_date_files.append(p.name)
        tables.append(t)

    t = pa.concat_tables(tables)
    n = t.num_rows
    uniq = pc.count_distinct(t["contract_id"]).as_py()

    print("\n=== ЦЕЛОСТНОСТЬ ===")
    print(f"строк:                 {n:,}")
    print(f"уникальных contract_id: {uniq:,}   дублей: {n - uniq:,}")
    for col in ("contract_id", "customer_id", "supplier_id"):
        nulls = t[col].null_count
        print(f"{col + ' IS NULL:':22} {nulls:,}  ({nulls / max(n,1) * 100:.3f}%)")
    print(f"файлов с чужой датой:  {len(bad_date_files)}")
    for f in bad_date_files[:5]:
        print(f"   {f}")

    print("\n=== СХОДИМОСТЬ СО СПРАВОЧНИКАМИ ===")
    for dim, col, key in (("suppliers", "supplier_id", "supplier_id"),
                          ("customers", "customer_id", "customer_id")):
        ids = dim_ids(dim, col)
        vals = t[key]
        non_null = pc.sum(pc.invert(pc.is_null(vals))).as_py() or 0
        hits = pc.sum(pc.is_in(vals, value_set=ids)).as_py() or 0
        print(f"{dim:10s} попаданий {hits:,} из {non_null:,} "
              f"({hits / max(non_null,1) * 100:.2f}%)")

    print("\n=== ПО ГОДАМ ===")
    years = pc.year(t["conclusion_date"])
    grouped = (pa.Table.from_arrays([years], names=["yr"])
               .group_by("yr").aggregate([("yr", "count_all")]))
    for row in grouped.sort_by([("yr", "ascending")]).to_pylist():
        print(f"   {row['yr']}: {row['yr_count_all']:,}")

    out = ROOT / "data" / "reports" / f"party_keys_qc_{args.id_file}.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps({
        "parts": len(parts), "rows": n, "unique_contract_id": uniq,
        "null_contract_id": t["contract_id"].null_count,
        "null_customer_id": t["customer_id"].null_count,
        "null_supplier_id": t["supplier_id"].null_count,
        "bad_date_files": bad_date_files,
    }, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nОтчёт: {out}")


if __name__ == "__main__":
    main()