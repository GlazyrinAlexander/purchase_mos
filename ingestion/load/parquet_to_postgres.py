"""Parquet -> PostgreSQL raw через COPY. Плоские типизированные таблицы."""
from __future__ import annotations

import argparse
import csv
import io
import re
import sys
from datetime import datetime, timezone
from pathlib import Path


def _find_root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists() or (c / "config" / "settings.py").exists():
            return c
    raise RuntimeError("Корень проекта не найден")


ROOT = _find_root(Path(__file__).resolve())
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import psycopg2
import pyarrow.parquet as pq

from config.settings import settings

DDL = {
    "contracts": """
CREATE TABLE IF NOT EXISTS {s}.contracts (
    contract_id         bigint,
    law                 text,
    contract_number     text,
    conclusion_date     date,
    execution_start_date date,
    execution_end_date  date,
    duration_start_date date,
    duration_end_date   date,
    customer_ref_raw    text,
    supplier_ref_raw    text,
    subject             text,
    reg_number_eis      text,
    cost                numeric(18,2),
    positions_count     integer,
    positions_sum       numeric(18,2),
    source_row_num      bigint,
    _source_dataset     integer,
    _source_id_file     integer,
    _release_date       date,
    _ingested_at        timestamptz
)""",
    "contract_positions": """
CREATE TABLE IF NOT EXISTS {s}.contract_positions (
    contract_id         bigint,
    position_seq        integer,
    position_id         bigint,
    kpgz_code           text,
    kpgz_name           text,
    quantity            numeric(18,4),
    unit_of_measurement text,
    position_sum        numeric(18,2),
    unit_price          numeric(18,4),
    _source_dataset     integer,
    _source_id_file     integer,
    _release_date       date,
    _ingested_at        timestamptz
)""",
    "suppliers": """
CREATE TABLE IF NOT EXISTS {s}.suppliers (
    supplier_id      bigint,
    mos_id           bigint,
    supplier_name    text,
    legal_address    text,
    okopf_code       text,
    inn              text,
    kpp              text,
    ogrn             text,
    is_small_business boolean,
    phones_raw       text,
    emails_raw       text,
    _source_dataset  integer,
    _source_id_file  integer,
    _release_date    date,
    _ingested_at     timestamptz
)""",
    "customers": """
CREATE TABLE IF NOT EXISTS {s}.customers (
    customer_id      bigint,
    mos_id           bigint,
    customer_name    text,
    grbs             text,
    legal_address    text,
    okopf_code       text,
    inn              text,
    kpp              text,
    ogrn             text,
    phones_raw       text,
    emails_raw       text,
    _source_dataset  integer,
    _source_id_file  integer,
    _release_date    date,
    _ingested_at     timestamptz
)""",
}

# Parquet-колонка -> колонка таблицы (порядок важен для COPY)
MAP = {
    "contracts": [(c, c) for c in [
        "contract_id", "law", "contract_number", "conclusion_date",
        "execution_start_date", "execution_end_date",
        "duration_start_date", "duration_end_date",
        "customer_ref_raw", "supplier_ref_raw", "subject", "reg_number_eis",
        "cost", "positions_count", "positions_sum", "source_row_num",
        "_source_dataset", "_source_id_file", "_release_date"]],
    "contract_positions": [(c, c) for c in [
        "contract_id", "position_seq", "position_id", "kpgz_code", "kpgz_name",
        "quantity", "unit_of_measurement", "position_sum", "unit_price",
        "_source_dataset", "_source_id_file", "_release_date"]],
    "suppliers": [
        ("entity_id", "supplier_id"), ("mos_id", "mos_id"), ("name", "supplier_name"),
        ("legal_address", "legal_address"), ("okopf_code", "okopf_code"),
        ("inn", "inn"), ("kpp", "kpp"), ("ogrn", "ogrn"),
        ("is_small_business", "is_small_business"),
        ("phones_raw", "phones_raw"), ("emails_raw", "emails_raw"),
        ("_source_dataset", "_source_dataset"), ("_source_id_file", "_source_id_file"),
        ("_release_date", "_release_date")],
    "customers": [
        ("entity_id", "customer_id"), ("mos_id", "mos_id"), ("name", "customer_name"),
        ("grbs", "grbs"), ("legal_address", "legal_address"),
        ("okopf_code", "okopf_code"), ("inn", "inn"), ("kpp", "kpp"), ("ogrn", "ogrn"),
        ("phones_raw", "phones_raw"), ("emails_raw", "emails_raw"),
        ("_source_dataset", "_source_dataset"), ("_source_id_file", "_source_id_file"),
        ("_release_date", "_release_date")],
}


def pg_dsn() -> str:
    return re.sub(r"^postgresql\+\w+://", "postgresql://", settings.postgres_dsn)


def cell(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return "t" if v else "f"
    if hasattr(v, "isoformat"):
        return v.isoformat()
    return str(v)


def load_table(conn, schema: str, table: str, parquet: Path,
               mode: str, recreate: bool, batch: int) -> int:
    mapping = MAP[table]
    src_cols = [s for s, _ in mapping]
    dst_cols = [d for _, d in mapping] + ["_ingested_at"]
    ingested = datetime.now(timezone.utc).isoformat()

    pf = pq.ParquetFile(parquet)
    total = 0
    with conn.cursor() as cur:
        if recreate:
            cur.execute(f"DROP TABLE IF EXISTS {schema}.{table} CASCADE")
        cur.execute(DDL[table].format(s=schema))
        if mode == "replace":
            cur.execute(f"TRUNCATE TABLE {schema}.{table}")

        copy_sql = (f"COPY {schema}.{table} ({', '.join(dst_cols)}) "
                    f"FROM STDIN WITH (FORMAT csv)")
        for rb in pf.iter_batches(batch_size=batch, columns=src_cols):
            buf = io.StringIO()
            w = csv.writer(buf, quoting=csv.QUOTE_MINIMAL, doublequote=True,
                           lineterminator="\n")
            for rec in rb.to_pylist():
                w.writerow([cell(rec.get(s)) for s in src_cols] + [ingested])
            buf.seek(0)
            cur.copy_expert(copy_sql, buf)
            total += rb.num_rows
            print(f"\r   {table}: {total:,} строк", end="", flush=True)
    print()
    return total


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--id-file", type=int, required=True)
    ap.add_argument("--dataset", type=int, required=True, choices=[64018, 3043, 3042])
    ap.add_argument("--mode", choices=["replace", "append"], default="replace")
    ap.add_argument("--recreate", action="store_true")
    ap.add_argument("--batch", type=int, default=20_000)
    args = ap.parse_args()

    base = settings.data_dir / "parquet" / str(args.dataset) / str(args.id_file)
    if args.dataset == 64018:
        jobs = [("contracts", base / "contracts.parquet"),
                ("contract_positions", base / "positions.parquet")]
    else:
        table = "suppliers" if args.dataset == 3043 else "customers"
        jobs = [(table, base / "dimension.parquet")]

    for _, p in jobs:
        if not p.exists():
            sys.exit(f"Нет файла: {p}")

    schema = settings.postgres_raw_schema
    conn = psycopg2.connect(pg_dsn())
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
        for table, path in jobs:
            n = load_table(conn, schema, table, path, args.mode, args.recreate, args.batch)
            print(f"✅ {schema}.{table}: {n:,}")
        conn.commit()
        print("COMMIT")

        with conn.cursor() as cur:
            for table, _ in jobs:
                cur.execute(f"SELECT count(*) FROM {schema}.{table}")
                n = cur.fetchone()[0]
                cur.execute("SELECT pg_size_pretty(pg_total_relation_size(%s))",
                            (f"{schema}.{table}",))
                size = cur.fetchone()[0]
                print(f"📋 {schema}.{table}: {n:,} строк, {size}")
    except Exception:
        conn.rollback()
        print("❌ ROLLBACK — данные не изменены")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()