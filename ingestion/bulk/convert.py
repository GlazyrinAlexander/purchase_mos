"""CSV из bulk-ZIP -> типизированный Parquet по реестру config/datasets.py."""
from __future__ import annotations

import csv
import io
import re
import zipfile
from datetime import date, datetime
from decimal import Decimal, InvalidOperation

import pyarrow as pa
import pyarrow.parquet as pq

from config.datasets import spec
from ingestion.common.manifest import mark
from ingestion.common.paths import parquet_dir, zip_path

ARROW = {
    "text": pa.string(), "int64": pa.int64(), "int32": pa.int32(),
    "date": pa.date32(), "money": pa.decimal128(18, 2),
    "qty": pa.decimal128(18, 4), "bool_ru": pa.bool_(),
}
LINEAGE = [("_source_dataset", pa.int32()),
           ("_source_id_file", pa.int32()),
           ("_release_date", pa.date32())]

OBJ_RE = re.compile(r"\}\s*,\s*\{")


def _raise_limit() -> None:
    lim = 2 ** 63 - 1
    while True:
        try:
            csv.field_size_limit(lim)
            return
        except OverflowError:
            lim //= 10


def _conv(kind: str, raw):
    if raw is None:
        return None
    s = str(raw).strip()
    if not s:
        return None
    if kind == "text":
        return s
    if kind in ("int64", "int32"):
        try:
            return int(s)
        except ValueError:
            return None
    if kind == "date":
        try:
            return datetime.strptime(s, "%d.%m.%Y").date()
        except ValueError:
            return None
    if kind in ("money", "qty"):
        try:
            q = Decimal(1).scaleb(-2 if kind == "money" else -4)
            return Decimal(s.replace(",", ".")).quantize(q)
        except (InvalidOperation, ValueError):
            return None
    if kind == "bool_ru":
        return {"да": True, "нет": False}.get(s.lower())
    raise ValueError(f"неизвестный тип {kind}")


def _java_map(raw: str, keys: tuple[str, ...]) -> list[dict]:
    """[{K=V, K=V}, ...] -> список словарей. Резем по границам известных ключей."""
    s = (raw or "").strip()
    if not s or s in ("[]", "null", "None"):
        return []
    if s.startswith("["):
        s = s[1:]
    if s.endswith("]"):
        s = s[:-1]
    split_re = re.compile(r"(?:^|,\s*)(?=(?:" + "|".join(keys) + r")=)")
    out = []
    for chunk in OBJ_RE.split(s):
        chunk = chunk.strip().lstrip("{").rstrip("}")
        d = {}
        for piece in split_re.split(chunk):
            piece = piece.strip()
            if "=" in piece:
                k, v = piece.split("=", 1)
                d[k.strip()] = v.strip()
        if d:
            out.append(d)
    return out


def _release(inner: str) -> date | None:
    m = re.search(r"(\d{2})-(\d{2})-(\d{4})", inner)
    return date(int(m.group(3)), int(m.group(2)), int(m.group(1))) if m else None


def convert(dataset: int, id_file: int, limit: int = 0, batch: int = 100_000) -> dict:
    _raise_limit()
    s = spec(dataset)
    zp = zip_path(dataset, id_file)
    if not zp.exists():
        raise FileNotFoundError(f"Нет ZIP: {zp}. Сначала download.fetch()")

    out = parquet_dir(dataset, id_file)
    out.mkdir(parents=True, exist_ok=True)

    cols: dict = s["columns"]
    nested: dict | None = s.get("nested")

    main_schema = pa.schema(
        [(dst, ARROW[k]) for dst, k in cols.values()]
        + ([("positions_count", pa.int32()), ("positions_sum", ARROW["money"])] if nested else [])
        + LINEAGE)

    writers = {s["slug"]: pq.ParquetWriter(out / f'{s["slug"]}.parquet',
                                          main_schema, compression="zstd")}
    schemas = {s["slug"]: main_schema}
    bufs = {s["slug"]: []}
    counts = {s["slug"]: 0}

    if nested:
        nslug = nested["slug"]
        nschema = pa.schema(
            [("contract_id", pa.int64()), ("position_seq", pa.int32())]
            + [(dst, ARROW[k]) for dst, k in nested["columns"].values()]
            + [("unit_price", ARROW["qty"])] + LINEAGE)
        writers[nslug] = pq.ParquetWriter(out / f"{nslug}.parquet", nschema, compression="zstd")
        schemas[nslug] = nschema
        bufs[nslug] = []
        counts[nslug] = 0
        nkeys = tuple(nested["columns"].keys())

    def flush(force=False):
        for k, w in writers.items():
            if bufs[k] and (force or len(bufs[k]) >= batch):
                w.write_table(pa.Table.from_pylist(bufs[k], schema=schemas[k]))
                counts[k] += len(bufs[k])
                bufs[k].clear()

    with zipfile.ZipFile(zp) as z:
        inner = z.namelist()[0]
        rel = _release(inner)
        if rel is None:
            raise ValueError(f"Не разобрал дату релиза из {inner}")
        lin = {"_source_dataset": dataset, "_source_id_file": id_file, "_release_date": rel}

        with z.open(inner) as raw:
            reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8-sig",
                                                errors="replace", newline=""), delimiter=";")
            header = next(reader)
            for _ in range(s["header_rows"] - 1):
                next(reader)
            idx = {h: i for i, h in enumerate(header)}
            missing = [c for c in cols if c not in idx]
            if nested and nested["source_column"] not in idx:
                missing.append(nested["source_column"])
            if missing:
                raise ValueError(f"В CSV нет колонок: {missing}")

            def g(name):
                i = idx[name]
                return row[i] if i < len(row) else None

            stats = {"rows": 0, "positions": 0, "mismatch": 0}
            for n, row in enumerate(reader, 1):
                if limit and n > limit:
                    break
                rec = {dst: _conv(kind, g(src)) for src, (dst, kind) in cols.items()}
                rec.update(lin)

                if nested:
                    items = _java_map(g(nested["source_column"]), nkeys)
                    total = Decimal("0.00")
                    cid = rec.get("contract_id")
                    for seq, item in enumerate(items, 1):
                        pr = {dst: _conv(kind, item.get(src))
                              for src, (dst, kind) in nested["columns"].items()}
                        q, sm = pr.get("quantity"), pr.get("position_sum")
                        if sm is not None:
                            total += sm
                        pr["unit_price"] = ((sm / q).quantize(Decimal("0.0001"))
                                            if q and q > 0 and sm is not None else None)
                        bufs[nested["slug"]].append(
                            {"contract_id": cid, "position_seq": seq, **pr, **lin})
                    rec["positions_count"] = len(items)
                    rec["positions_sum"] = total if items else None
                    stats["positions"] += len(items)
                    if rec.get("cost") is not None and items and \
                       abs(rec["cost"] - total) > Decimal("0.05"):
                        stats["mismatch"] += 1

                bufs[s["slug"]].append(rec)
                stats["rows"] += 1
                if stats["rows"] % batch == 0:
                    flush()

            flush(force=True)

    for w in writers.values():
        w.close()

    result = {"dataset": dataset, "id_file": id_file, "release_date": rel.isoformat(),
              "counts": counts, "stats": stats,
              "files": {k: str(out / f"{k}.parquet") for k in writers}}
    mark(dataset, id_file, "convert", **{"counts": counts, "release_date": rel.isoformat()})
    return result