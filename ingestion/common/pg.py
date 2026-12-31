"""PostgreSQL: DSN, DDL из Arrow-схемы, загрузка COPY батчами."""
from __future__ import annotations

import csv
import io
import json
import re
from datetime import date, datetime, timezone
from pathlib import Path

import psycopg2
import pyarrow as pa
import pyarrow.parquet as pq

from config.settings import settings


def dsn() -> str:
    return re.sub(r"^postgresql\+\w+://", "postgresql://", settings.postgres_dsn)


def connect():
    conn = psycopg2.connect(dsn())
    conn.autocommit = False
    return conn


def pg_type(t: pa.DataType) -> str:
    if pa.types.is_boolean(t):
        return "boolean"
    if pa.types.is_int8(t) or pa.types.is_int16(t):
        return "smallint"
    if pa.types.is_int32(t):
        return "integer"
    if pa.types.is_int64(t):
        return "bigint"
    if pa.types.is_decimal(t):
        return f"numeric({t.precision},{t.scale})"
    if pa.types.is_floating(t):
        return "double precision"
    if pa.types.is_date(t):
        return "date"
    if pa.types.is_timestamp(t):
        return "timestamptz"
    if pa.types.is_string(t) or pa.types.is_large_string(t):
        return "text"
    return "jsonb"


def _cell(v):
    if v is None:
        return None
    if isinstance(v, bool):
        return "t" if v else "f"
    if isinstance(v, (date, datetime)):
        return v.isoformat()
    if isinstance(v, (list, dict)):
        return json.dumps(v, ensure_ascii=False)
    return str(v)


def existing_columns(cur, schema: str, table: str) -> set[str]:
    cur.execute(
        "SELECT column_name FROM information_schema.columns "
        "WHERE table_schema=%s AND table_name=%s", (schema, table))
    return {r[0] for r in cur.fetchall()}


def load_parquet(path: Path, table: str, mode: str = "replace",
                 recreate: bool = False, batch: int = 20_000,
                 indexes: list[str] | None = None,
                 analyze: bool = True) -> dict:
    """Parquet -> raw.<table>. Схема из Arrow. Индексы и ANALYZE после COMMIT."""
    if not path.exists():
        raise FileNotFoundError(f"Нет Parquet: {path}")

    schema_name = settings.postgres_raw_schema
    pf = pq.ParquetFile(path)
    fields = list(pf.schema_arrow)
    names = [f.name for f in fields]
    cols = names + ["_ingested_at"]
    expected = set(cols)
    ddl = ",\n    ".join(f'"{f.name}" {pg_type(f.type)}' for f in fields)
    ingested = datetime.now(timezone.utc).isoformat()

    conn = connect()
    total = 0
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
            have = existing_columns(cur, schema_name, table)
            if have and have != expected:
                if not recreate:
                    raise RuntimeError(
                        f"Схема {schema_name}.{table} не совпадает.\n"
                        f"  есть:      {sorted(have)}\n"
                        f"  ожидается: {sorted(expected)}\n"
                        f"Пересоздать: --recreate")
                cur.execute(f"DROP TABLE IF EXISTS {schema_name}.{table} CASCADE")
            cur.execute(f'CREATE TABLE IF NOT EXISTS {schema_name}.{table} '
                        f'(\n    {ddl},\n    "_ingested_at" timestamptz\n)')
            if mode == "replace":
                cur.execute(f"TRUNCATE TABLE {schema_name}.{table}")

            collist = ", ".join(f'"{c}"' for c in cols)
            copy_sql = (f"COPY {schema_name}.{table} ({collist}) "
                        f"FROM STDIN WITH (FORMAT csv)")
            for rb in pf.iter_batches(batch_size=batch):
                buf = io.StringIO()
                w = csv.writer(buf, quoting=csv.QUOTE_MINIMAL,
                               doublequote=True, lineterminator="\n")
                for rec in rb.to_pylist():
                    w.writerow([_cell(rec.get(n)) for n in names] + [ingested])
                buf.seek(0)
                cur.copy_expert(copy_sql, buf)
                total += rb.num_rows
                print(f"\r   {table}: {total:,}", end="", flush=True)
        conn.commit()
        print()

        # Индексы строим ПОСЛЕ загрузки данных — так дешевле, чем при вставке.
        # ANALYZE обязателен: без него планировщик не знает статистики.
        index_names: list[str] = []
        if indexes or analyze:
            conn.autocommit = True
            with conn.cursor() as cur:
                for ddl_stmt in (indexes or []):
                    cur.execute(ddl_stmt)
                    m = re.search(r"index\s+(?:if\s+not\s+exists\s+)?(\w+)",
                                  ddl_stmt, re.I)
                    if m:
                        index_names.append(m.group(1))
                if analyze:
                    cur.execute(f"ANALYZE {schema_name}.{table}")
            conn.autocommit = False

        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {schema_name}.{table}")
            n = cur.fetchone()[0]
            cur.execute("SELECT pg_size_pretty(pg_total_relation_size(%s))",
                        (f"{schema_name}.{table}",))
            size = cur.fetchone()[0]
        return {"table": f"{schema_name}.{table}", "copied": total,
                "rows": n, "size": size,
                "indexes": index_names, "analyzed": analyze}
    except Exception:
        conn.rollback()
        print("\n❌ ROLLBACK — данные не изменены")
        raise
    finally:
        conn.close()