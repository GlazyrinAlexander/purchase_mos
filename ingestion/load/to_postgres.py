"""Parquet-части -> PostgreSQL raw.mos_contracts через COPY."""
from __future__ import annotations

import argparse
import csv
import io
import re
import sys
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import psycopg2
import pyarrow.parquet as pq

from config.settings import settings

TABLE = "mos_contracts"
COLUMNS = ["global_id", "source_row_num", "cells", "_load_id", "_extracted_at", "_ingested_at"]

DDL = """
CREATE TABLE IF NOT EXISTS {schema}.{table} (
    global_id      bigint,
    source_row_num integer,
    cells          jsonb,
    _load_id       text,
    _extracted_at  timestamptz,
    _ingested_at   timestamptz
)
"""


def pg_dsn() -> str:
    """SQLAlchemy-DSN может содержать +psycopg2 — psycopg2 такой не принимает."""
    return re.sub(r"^postgresql\+\w+://", "postgresql://", settings.postgres_dsn)


def existing_columns(cur, schema, table) -> set[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s",
        (schema, table),
    )
    return {r[0] for r in cur.fetchall()}


def copy_batch(cur, schema, records, ingested_at):
    buf = io.StringIO()
    w = csv.writer(buf, quoting=csv.QUOTE_MINIMAL, doublequote=True, lineterminator="\n")
    for r in records:
        w.writerow([r.get("global_id"), r.get("source_row_num"), r.get("cells"),
                    r.get("_load_id"), r.get("_extracted_at"), ingested_at])
    buf.seek(0)
    cur.copy_expert(
        f"COPY {schema}.{TABLE} ({', '.join(COLUMNS)}) FROM STDIN WITH (FORMAT csv)",
        buf,
    )


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--load-id", default=None, help="по умолчанию последний завершённый")
    ap.add_argument("--mode", choices=["replace", "append"], default="replace")
    ap.add_argument("--recreate", action="store_true",
                    help="DROP таблицы при несовпадении схемы (удалит зависимые view)")
    ap.add_argument("--batch-size", type=int, default=5000)
    args = ap.parse_args()

    import json
    root = settings.raw_path / f"dataset_{settings.mos_dataset_id}"
    if args.load_id:
        load_dir = root / args.load_id
    else:
        candidates = []
        for d in sorted(root.glob("*")):
            mf = d / "manifest.json"
            if mf.exists():
                m = json.loads(mf.read_text(encoding="utf-8"))
                if m.get("status") == "complete":
                    candidates.append((d, m))
        if not candidates:
            sys.exit("Нет завершённых загрузок. Сначала запустите mos_api.py")
        load_dir, manifest = candidates[-1]

    manifest = json.loads((load_dir / "manifest.json").read_text(encoding="utf-8"))
    parts = sorted(load_dir.glob("part_*.parquet"))
    if not parts:
        sys.exit(f"Нет частей в {load_dir}")

    print(f"📁 {load_dir.name}: {len(parts)} частей, {manifest['rows_written']} строк")
    schema = settings.postgres_raw_schema
    ingested_at = datetime.now(timezone.utc).isoformat()

    conn = psycopg2.connect(pg_dsn())
    conn.autocommit = False
    total = 0
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema}")
            cols = existing_columns(cur, schema, TABLE)
            if cols and cols != set(COLUMNS):
                if not args.recreate:
                    sys.exit(
                        f"Схема таблицы не совпадает.\n"
                        f"  есть:     {sorted(cols)}\n"
                        f"  ожидается:{sorted(COLUMNS)}\n"
                        f"Пересоздать: --recreate (удалит зависимые view)"
                    )
                cur.execute(f"DROP TABLE IF EXISTS {schema}.{TABLE} CASCADE")
            cur.execute(DDL.format(schema=schema, table=TABLE))

            if args.mode == "replace":
                cur.execute(f"TRUNCATE TABLE {schema}.{TABLE}")

            for p in parts:
                pf = pq.ParquetFile(p)
                for batch in pf.iter_batches(batch_size=args.batch_size):
                    recs = batch.to_pylist()
                    copy_batch(cur, schema, recs, ingested_at)
                    total += len(recs)
                print(f"  ✓ {p.name}")

        conn.commit()
        print(f"✅ COMMIT: загружено {total} строк в {schema}.{TABLE}")

        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*), count(DISTINCT global_id) FROM {schema}.{TABLE}")
            n, uniq = cur.fetchone()
            cur.execute("SELECT pg_size_pretty(pg_total_relation_size(%s))", (f"{schema}.{TABLE}",))
            size = cur.fetchone()[0]
        print(f"📋 строк={n}, уникальных global_id={uniq}, размер={size}")
        if n != uniq:
            print("⚠ global_id не уникален — тест unique в dbt упадёт, нужна дедупликация в staging")
    except Exception:
        conn.rollback()
        print("❌ ROLLBACK — данные не изменены")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()