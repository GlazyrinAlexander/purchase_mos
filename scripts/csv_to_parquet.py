"""bulk-ZIP (CSV) -> типизированный Parquet. Java-map позиций разбирается один раз."""
from __future__ import annotations

import argparse
import csv
import re
import sys
import zipfile
from datetime import date, datetime
from decimal import Decimal, InvalidOperation
from pathlib import Path


def _find_root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists() or (c / "config" / "settings.py").exists():
            return c
    raise RuntimeError("Корень проекта не найден")


ROOT = _find_root(Path(__file__).resolve())
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import pyarrow as pa
import pyarrow.parquet as pq

from config.settings import settings

POS_KEYS = ("PositionId", "KPGZcode", "KPGZname", "Quantity",
            "UnitOfMeasurement", "Sum", "global_id", "is_deleted", "global_object_id")
SPLIT_RE = re.compile(r"(?:^|,\s*)(?=(?:" + "|".join(POS_KEYS) + r")=)")
OBJ_RE = re.compile(r"\}\s*,\s*\{")

MONEY = pa.decimal128(18, 2)
QTY = pa.decimal128(18, 4)

CONTRACT_SCHEMA = pa.schema([
    ("contract_id", pa.int64()),
    ("law", pa.string()),
    ("contract_number", pa.string()),
    ("conclusion_date", pa.date32()),
    ("execution_start_date", pa.date32()),
    ("execution_end_date", pa.date32()),
    ("duration_start_date", pa.date32()),
    ("duration_end_date", pa.date32()),
    ("customer_ref_raw", pa.string()),   # LinkValue@... — храним как доказательство дефекта
    ("supplier_ref_raw", pa.string()),
    ("subject", pa.string()),
    ("reg_number_eis", pa.string()),
    ("cost", MONEY),
    ("positions_count", pa.int32()),
    ("positions_sum", MONEY),            # чтобы инвариант проверялся в SQL без join
    ("source_row_num", pa.int64()),
    ("_source_dataset", pa.int32()),
    ("_source_id_file", pa.int32()),
    ("_release_date", pa.date32()),
])

POSITION_SCHEMA = pa.schema([
    ("contract_id", pa.int64()),
    ("position_seq", pa.int32()),
    ("position_id", pa.int64()),
    ("kpgz_code", pa.string()),
    ("kpgz_name", pa.string()),
    ("quantity", QTY),
    ("unit_of_measurement", pa.string()),
    ("position_sum", MONEY),
    ("unit_price", QTY),
    ("_source_dataset", pa.int32()),
    ("_source_id_file", pa.int32()),
    ("_release_date", pa.date32()),
])

DIM_SCHEMA = pa.schema([
    ("entity_id", pa.int64()),
    ("mos_id", pa.int64()),
    ("name", pa.string()),
    ("grbs", pa.string()),
    ("legal_address", pa.string()),
    ("okopf_code", pa.string()),
    ("inn", pa.string()),
    ("kpp", pa.string()),
    ("ogrn", pa.string()),
    ("is_small_business", pa.bool_()),
    ("phones_raw", pa.string()),
    ("emails_raw", pa.string()),
    ("_source_dataset", pa.int32()),
    ("_source_id_file", pa.int32()),
    ("_release_date", pa.date32()),
])

DIM_COLS = {
    3043: {"name": "Name", "grbs": None, "ogrn": "OGRN (OGRNIP)",
           "smp": "Subject of small business"},
    3042: {"name": "Customer name", "grbs": "The main disposer of budget",
           "ogrn": "OGRN", "smp": None},
}


def raise_csv_limit() -> None:
    lim = sys.maxsize
    while True:
        try:
            csv.field_size_limit(lim)
            return
        except OverflowError:
            lim //= 10


def parse_positions(raw: str) -> list[dict]:
    s = (raw or "").strip()
    if not s or s in ("[]", "null", "None"):
        return []
    if s.startswith("["):
        s = s[1:]
    if s.endswith("]"):
        s = s[:-1]
    out = []
    for chunk in OBJ_RE.split(s):
        chunk = chunk.strip().lstrip("{").rstrip("}")
        d = {}
        for piece in SPLIT_RE.split(chunk):
            piece = piece.strip()
            if "=" in piece:
                k, v = piece.split("=", 1)
                d[k.strip()] = v.strip()
        if d:
            out.append(d)
    return out


def dec(v, scale: int):
    if v is None:
        return None
    s = str(v).strip().replace(",", ".")
    if not s:
        return None
    try:
        return Decimal(s).quantize(Decimal(1).scaleb(-scale))
    except (InvalidOperation, ValueError):
        return None


def integer(v):
    s = str(v).strip() if v is not None else ""
    return int(s) if s.isdigit() else None


def d(v):
    if not v:
        return None
    try:
        return datetime.strptime(str(v).strip(), "%d.%m.%Y").date()
    except ValueError:
        return None


def txt(v):
    s = (v or "").strip()
    return s or None


def release_from_name(name: str) -> date | None:
    m = re.search(r"(\d{2})-(\d{2})-(\d{4})", name)
    return date(int(m.group(3)), int(m.group(2)), int(m.group(1))) if m else None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", type=int, required=True, choices=[64018, 3043, 3042])
    ap.add_argument("--id-file", type=int, required=True)
    ap.add_argument("--batch", type=int, default=100_000)
    ap.add_argument("--limit", type=int, default=0)
    args = ap.parse_args()

    raise_csv_limit()
    zpath = settings.raw_path / "bulk" / str(args.dataset) / f"{args.id_file}.zip"
    if not zpath.exists():
        sys.exit(f"Нет файла: {zpath}")

    out_dir = settings.data_dir / "parquet" / str(args.dataset) / str(args.id_file)
    out_dir.mkdir(parents=True, exist_ok=True)

    is_fact = args.dataset == 64018
    stats = {"rows": 0, "positions": 0, "no_positions": 0, "mismatch": 0,
             "zero_qty": 0, "no_pos_id": 0}

    with zipfile.ZipFile(zpath) as z:
        inner = z.namelist()[0]
        rel = release_from_name(inner)
        if rel is None:
            sys.exit(f"Не разобрал дату релиза из имени {inner}")
        print(f"{inner} → релиз {rel}")

        cw = pw = dw = None
        if is_fact:
            cw = pq.ParquetWriter(out_dir / "contracts.parquet", CONTRACT_SCHEMA, compression="zstd")
            pw = pq.ParquetWriter(out_dir / "positions.parquet", POSITION_SCHEMA, compression="zstd")
        else:
            dw = pq.ParquetWriter(out_dir / "dimension.parquet", DIM_SCHEMA, compression="zstd")

        cbuf, pbuf, dbuf = [], [], []

        def flush():
            if cbuf:
                cw.write_table(pa.Table.from_pylist(cbuf, schema=CONTRACT_SCHEMA))
                cbuf.clear()
            if pbuf:
                pw.write_table(pa.Table.from_pylist(pbuf, schema=POSITION_SCHEMA))
                pbuf.clear()
            if dbuf:
                dw.write_table(pa.Table.from_pylist(dbuf, schema=DIM_SCHEMA))
                dbuf.clear()

        with z.open(inner) as raw:
            import io
            reader = csv.reader(io.TextIOWrapper(raw, encoding="utf-8-sig",
                                                 errors="replace", newline=""), delimiter=";")
            header = next(reader)
            next(reader)  # строка русских подписей
            ix = {h: i for i, h in enumerate(header)}
            meta = {"_source_dataset": args.dataset, "_source_id_file": args.id_file,
                    "_release_date": rel}

            if is_fact:
                need = ["Law", "Contract/agreement number", "Conclusion date",
                        "Execution start date", "Execution end date",
                        "Duration start date", "Duration end date",
                        "Customer id", "Supplier id", "Contract/agreement subject",
                        "EIS registry number", "Contract/agreement price in rubles",
                        "Contract positions", "global_id"]
                missing = [c for c in need if c not in ix]
                if missing:
                    sys.exit(f"В CSV нет колонок: {missing}")
            else:
                cm = DIM_COLS[args.dataset]
                for key in ("name", "ogrn"):
                    if cm[key] not in ix:
                        sys.exit(f"В CSV нет колонки {cm[key]}")

            for n, row in enumerate(reader, 1):
                if args.limit and n > args.limit:
                    break
                g = lambda name: row[ix[name]] if name in ix and ix[name] < len(row) else None
                stats["rows"] += 1

                if not is_fact:
                    cm = DIM_COLS[args.dataset]
                    smp = txt(g(cm["smp"])) if cm["smp"] else None
                    dbuf.append({
                        "entity_id": integer(g("global_id")), "mos_id": integer(g("ID")),
                        "name": txt(g(cm["name"])),
                        "grbs": txt(g(cm["grbs"])) if cm["grbs"] else None,
                        "legal_address": txt(g("Address")), "okopf_code": txt(g("OKOPF code")),
                        "inn": txt(g("INN")), "kpp": txt(g("KPP")),
                        "ogrn": txt(g(cm["ogrn"])),
                        "is_small_business": {"да": True, "нет": False}.get(smp),
                        "phones_raw": txt(g("Public phone")), "emails_raw": txt(g("E-mail")),
                        **meta,
                    })
                else:
                    cid = integer(g("global_id"))
                    cost = dec(g("Contract/agreement price in rubles"), 2)
                    positions = parse_positions(g("Contract positions"))
                    psum = Decimal("0.00")
                    for seq, p in enumerate(positions, 1):
                        q = dec(p.get("Quantity"), 4)
                        s = dec(p.get("Sum"), 2)
                        pid = integer(p.get("PositionId"))
                        if pid is None:
                            stats["no_pos_id"] += 1
                        if s is not None:
                            psum += s
                        up = None
                        if q is not None and q > 0 and s is not None:
                            up = (s / q).quantize(Decimal("0.0001"))
                        else:
                            stats["zero_qty"] += 1
                        pbuf.append({
                            "contract_id": cid, "position_seq": seq, "position_id": pid,
                            "kpgz_code": txt(p.get("KPGZcode")), "kpgz_name": txt(p.get("KPGZname")),
                            "quantity": q, "unit_of_measurement": txt(p.get("UnitOfMeasurement")),
                            "position_sum": s, "unit_price": up, **meta,
                        })
                    stats["positions"] += len(positions)
                    if not positions:
                        stats["no_positions"] += 1
                    if cost is not None and positions and abs(cost - psum) > Decimal("0.05"):
                        stats["mismatch"] += 1

                    cbuf.append({
                        "contract_id": cid, "law": txt(g("Law")),
                        "contract_number": txt(g("Contract/agreement number")),
                        "conclusion_date": d(g("Conclusion date")),
                        "execution_start_date": d(g("Execution start date")),
                        "execution_end_date": d(g("Execution end date")),
                        "duration_start_date": d(g("Duration start date")),
                        "duration_end_date": d(g("Duration end date")),
                        "customer_ref_raw": txt(g("Customer id")),
                        "supplier_ref_raw": txt(g("Supplier id")),
                        "subject": txt(g("Contract/agreement subject")),
                        "reg_number_eis": txt(g("EIS registry number")),
                        "cost": cost, "positions_count": len(positions),
                        "positions_sum": psum if positions else None,
                        "source_row_num": n, **meta,
                    })

                if stats["rows"] % args.batch == 0:
                    flush()
                    print(f"  {stats['rows']:,} строк, позиций {stats['positions']:,}")

            flush()

        for w in (cw, pw, dw):
            if w:
                w.close()

    print("\n=== ИТОГ ===")
    for k, v in stats.items():
        print(f"{k}: {v:,}")
    print("\nФайлы:")
    for f in sorted(out_dir.glob("*.parquet")):
        print(f"  {f.name}  {f.stat().st_size / 1048576:.1f} МБ")


if __name__ == "__main__":
    main()