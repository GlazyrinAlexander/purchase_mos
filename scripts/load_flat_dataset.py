"""Любой плоский bulk-набор: ZIP -> инспекция -> Parquet -> PostgreSQL raw."""
from __future__ import annotations

import argparse
import csv
import io
import re
import sys
import zipfile
from datetime import date, datetime, timezone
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
import pyarrow as pa
import pyarrow.parquet as pq
import requests

from config.settings import settings

EXPORT_URL = "https://data-v2.mos.ru/api/v2/odata/export/catalog"


def raise_csv_limit() -> None:
    lim = sys.maxsize
    while True:
        try:
            csv.field_size_limit(lim)
            return
        except OverflowError:
            lim //= 10


def snake(name: str) -> str:
    s = re.sub(r"[^\w]+", "_", name.strip().lower())
    return re.sub(r"_+", "_", s).strip("_")


def pg_dsn() -> str:
    return re.sub(r"^postgresql\+\w+://", "postgresql://", settings.postgres_dsn)


def download(dataset: int, id_file: int) -> Path:
    d = settings.raw_path / "bulk" / str(dataset)
    d.mkdir(parents=True, exist_ok=True)
    dest = d / f"{id_file}.zip"
    if dest.exists():
        print(f"Уже скачан: {dest.name} ({dest.stat().st_size / 1048576:.1f} МБ)")
        return dest
    print(f"Качаю idFile={id_file} …")
    with requests.get(EXPORT_URL, params={"idFile": id_file},
                      stream=True, timeout=(10, 900)) as r:
        r.raise_for_status()
        total = int(r.headers.get("Content-Length") or 0)
        got = 0
        with dest.open("wb") as f:
            for chunk in r.iter_content(1024 * 1024):
                f.write(chunk)
                got += len(chunk)
                if total:
                    print(f"\r   {got/1048576:.1f}/{total/1048576:.1f} МБ", end="", flush=True)
    print()
    return dest


def decode_head(head: bytes) -> tuple[str, str]:
    cut = head.rfind(b"\n")
    if cut > 0:
        head = head[: cut + 1]
    for enc in ("utf-8-sig", "utf-8", "cp1251"):
        try:
            return head.decode(enc), enc
        except UnicodeDecodeError:
            continue
    return head.decode("utf-8", errors="replace"), "utf-8"


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", type=int, required=True)
    ap.add_argument("--id-file", type=int, required=True)
    ap.add_argument("--table", required=True, help="имя таблицы в raw")
    ap.add_argument("--header-rows", type=int, default=2)
    ap.add_argument("--inspect-only", action="store_true")
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()

    raise_csv_limit()
    zpath = download(args.dataset, args.id_file)

    with zipfile.ZipFile(zpath) as z:
        inner = z.namelist()[0]
        m = re.search(r"(\d{2})-(\d{2})-(\d{4})", inner)
        rel = date(int(m.group(3)), int(m.group(2)), int(m.group(1))) if m else None
        print(f"\nZIP: {inner}, релиз {rel}")
        for i in z.infolist():
            print(f"   {i.filename}  uncompressed={i.file_size/1048576:.2f} МБ")

        with z.open(inner) as raw:
            head = raw.read(262_144)
        text, enc = decode_head(head)
        delim = max((";", ",", "\t"), key=text.split("\n", 1)[0].count)
        rows = list(csv.reader(io.StringIO(text), delimiter=delim))

        header = rows[0]
        print(f"\n   encoding={enc}  delimiter={delim!r}  колонок={len(header)}")
        print(f"   header: {header}")
        for i in range(1, min(args.header_rows, len(rows))):
            print(f"   строка {i+1}: {[c[:45] for c in rows[i]]}")
        if len(rows) > args.header_rows:
            print(f"   данные: {[c[:80] for c in rows[args.header_rows]]}")

        keep = [i for i, h in enumerate(header) if h.strip()]
        dropped = [i for i, h in enumerate(header) if not h.strip()]
        names = [snake(header[i]) for i in keep]
        print(f"\n   маппинг: {list(zip([header[i] for i in keep], names))}")
        if dropped:
            print(f"   отброшены пустые колонки на позициях {dropped}")

        if args.inspect_only:
            return

        out_dir = settings.data_dir / "parquet" / str(args.dataset) / str(args.id_file)
        out_dir.mkdir(parents=True, exist_ok=True)
        ppath = out_dir / "dimension.parquet"

        lineage = [("_source_dataset", pa.int32()),
                   ("_source_id_file", pa.int32()),
                   ("_release_date", pa.date32())]
        schema = pa.schema([(n, pa.string()) for n in names] + lineage)
        writer = pq.ParquetWriter(ppath, schema, compression="zstd")

        buf, total = [], 0
        with z.open(inner) as raw:
            reader = csv.reader(io.TextIOWrapper(raw, encoding=enc,
                                                 errors="replace", newline=""), delimiter=delim)
            for n, row in enumerate(reader):
                if n < args.header_rows:
                    continue
                if args.limit and total >= args.limit:
                    break
                rec = {names[j]: (row[i].strip() or None) if i < len(row) else None
                       for j, i in enumerate(keep)}
                rec.update(_source_dataset=args.dataset,
                           _source_id_file=args.id_file, _release_date=rel)
                buf.append(rec)
                total += 1
                if len(buf) >= 50_000:
                    writer.write_table(pa.Table.from_pylist(buf, schema=schema))
                    buf.clear()
        if buf:
            writer.write_table(pa.Table.from_pylist(buf, schema=schema))
        writer.close()
        print(f"\n✅ Parquet: {ppath.name} {ppath.stat().st_size/1048576:.2f} МБ, строк {total:,}")

    # ---- PostgreSQL ----
    schema_name = settings.postgres_raw_schema
    cols = names + ["_source_dataset", "_source_id_file", "_release_date", "_ingested_at"]
    ddl_cols = ",\n    ".join(
        f"{c} " + ("integer" if c in ("_source_dataset", "_source_id_file")
                   else "date" if c == "_release_date"
                   else "timestamptz" if c == "_ingested_at" else "text")
        for c in cols)
    ingested = datetime.now(timezone.utc).isoformat()

    conn = psycopg2.connect(pg_dsn())
    conn.autocommit = False
    try:
        with conn.cursor() as cur:
            cur.execute(f"CREATE SCHEMA IF NOT EXISTS {schema_name}")
            cur.execute(f"DROP TABLE IF EXISTS {schema_name}.{args.table}")
            cur.execute(f"CREATE TABLE {schema_name}.{args.table} (\n    {ddl_cols}\n)")
            pf = pq.ParquetFile(ppath)
            loaded = 0
            for rb in pf.iter_batches(batch_size=20_000):
                b = io.StringIO()
                w = csv.writer(b, quoting=csv.QUOTE_MINIMAL, doublequote=True, lineterminator="\n")
                for rec in rb.to_pylist():
                    w.writerow([rec.get(c) if not isinstance(rec.get(c), date)
                                else rec[c].isoformat() for c in names +
                                ["_source_dataset", "_source_id_file", "_release_date"]] + [ingested])
                b.seek(0)
                cur.copy_expert(
                    f"COPY {schema_name}.{args.table} ({', '.join(cols)}) FROM STDIN WITH (FORMAT csv)", b)
                loaded += rb.num_rows
        conn.commit()
        with conn.cursor() as cur:
            cur.execute(f"SELECT count(*) FROM {schema_name}.{args.table}")
            n = cur.fetchone()[0]
            cur.execute("SELECT pg_size_pretty(pg_total_relation_size(%s))",
                        (f"{schema_name}.{args.table}",))
            print(f"✅ raw.{args.table}: {n:,} строк, {cur.fetchone()[0]}")
    except Exception:
        conn.rollback()
        print("❌ ROLLBACK")
        raise
    finally:
        conn.close()


if __name__ == "__main__":
    main()