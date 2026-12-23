"""Профиль локального bulk-CSV 64018: план партиций, качество, инварианты. Без API."""
from __future__ import annotations

import argparse
import csv
import json
import math
import re
import sys
import zipfile
from collections import Counter
from datetime import datetime
from pathlib import Path


def _find_root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists() or (c / "config" / "settings.py").exists():
            return c
    raise RuntimeError("Корень проекта не найден")


ROOT = _find_root(Path(__file__).resolve())
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from config.settings import settings

POS_KEYS = (
    "PositionId", "KPGZcode", "KPGZname", "Quantity",
    "UnitOfMeasurement", "Sum", "global_id", "is_deleted", "global_object_id",
)
SPLIT_RE = re.compile(r"(?:^|,\s*)(?=(?:" + "|".join(POS_KEYS) + r")=)")
OBJ_RE = re.compile(r"\}\s*,\s*\{")

COL = {
    "law": "Law",
    "date": "Conclusion date",
    "cost": "Contract/agreement price in rubles",
    "status": "Contract/agreement status",
    "eis": "EIS registry number",
    "pos": "Contract positions",
    "gid": "global_id",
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
    """Java Map.toString() -> список словарей. Резем по границам известных ключей."""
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


def to_num(v):
    if v is None:
        return None
    v = str(v).strip().replace(",", ".")
    if not v:
        return None
    try:
        return float(v)
    except ValueError:
        return None


def to_date(v):
    if not v:
        return None
    try:
        return datetime.strptime(str(v).strip(), "%d.%m.%Y").date()
    except ValueError:
        return None


def main() -> None:
    ap = argparse.ArgumentParser()
    ap.add_argument("--dataset", type=int, default=64018)
    ap.add_argument("--id-file", type=int, default=47319347)
    ap.add_argument("--limit", type=int, default=0, help="0 = весь файл")
    ap.add_argument("--no-dupes", action="store_true", help="не проверять дубли (экономит RAM)")
    args = ap.parse_args()

    raise_csv_limit()
    zpath = settings.raw_path / "bulk" / str(args.dataset) / f"{args.id_file}.zip"
    if not zpath.exists():
        sys.exit(f"Нет файла: {zpath}")

    out_dir = ROOT / "data" / "reports"
    out_dir.mkdir(parents=True, exist_ok=True)

    per_date: Counter = Counter()
    laws: Counter = Counter()
    statuses: Counter = Counter()
    pos_hist: Counter = Counter()
    kpgz: set[str] = set()
    seen: set[int] | None = set() if not args.no_dupes else None

    rows = eis_filled = bad_date = 0
    total_positions = 0
    cost_sum = 0.0
    cost_bad = cost_neg = cost_zero = 0
    mismatch = 0
    mismatch_examples: list[dict] = []
    pos_sum_bad = 0

    with zipfile.ZipFile(zpath) as z:
        name = z.namelist()[0]
        print(f"Читаю {name} …")
        with z.open(name) as raw:
            import io
            wrapper = io.TextIOWrapper(raw, encoding="utf-8-sig", errors="replace", newline="")
            reader = csv.reader(wrapper, delimiter=";")
            header = next(reader)
            next(reader)  # строка русских подписей
            idx = {k: header.index(v) for k, v in COL.items()}

            for n, row in enumerate(reader, 1):
                if args.limit and n > args.limit:
                    break
                rows += 1

                gid = to_num(row[idx["gid"]])
                if seen is not None and gid is not None:
                    seen.add(int(gid))

                law = row[idx["law"]].strip()
                if law:
                    laws[law] += 1
                st = row[idx["status"]].strip()
                if st:
                    statuses[st] += 1
                if row[idx["eis"]].strip():
                    eis_filled += 1

                d = to_date(row[idx["date"]])
                if d is None:
                    bad_date += 1
                else:
                    per_date[d.isoformat()] += 1

                cost = to_num(row[idx["cost"]])
                if cost is None:
                    cost_bad += 1
                else:
                    cost_sum += cost
                    if cost < 0:
                        cost_neg += 1
                    elif cost == 0:
                        cost_zero += 1

                positions = parse_positions(row[idx["pos"]])
                k = len(positions)
                total_positions += k
                pos_hist[k if k <= 20 else 21] += 1

                psum = 0.0
                for p in positions:
                    code = p.get("KPGZcode")
                    if code:
                        kpgz.add(code)
                    s = to_num(p.get("Sum"))
                    if s is None:
                        pos_sum_bad += 1
                    else:
                        psum += s

                if cost is not None and k and abs(cost - psum) > 0.01:
                    mismatch += 1
                    if len(mismatch_examples) < 5:
                        mismatch_examples.append(
                            {"global_id": row[idx["gid"]], "cost": cost,
                             "positions_sum": round(psum, 2), "positions": k}
                        )

                if rows % 500_000 == 0:
                    print(f"  {rows:,} строк, позиций {total_positions:,}")

    uniq = len(seen) if seen is not None else None
    days = len(per_date)
    pages = sum(math.ceil(c / 1000) for c in per_date.values())
    dates_sorted = sorted(per_date)

    print("\n=== ОБЪЁМ ===")
    print(f"строк: {rows:,}")
    if uniq is not None:
        print(f"уникальных global_id: {uniq:,}  дублей: {rows - uniq:,}")
    print(f"позиций всего: {total_positions:,}  (в среднем {total_positions / max(rows,1):.2f} на контракт)")
    print(f"уникальных КПГЗ: {len(kpgz):,}")

    print("\n=== ДАТЫ ===")
    if dates_sorted:
        print(f"диапазон: {dates_sorted[0]} … {dates_sorted[-1]}")
        print(f"дней с данными: {days:,}")
        print(f"непарсящихся дат: {bad_date:,}")
        top = per_date.most_common(5)
        print("самые крупные дни:", ", ".join(f"{d}={c}" for d, c in top))

    print("\n=== ПЛАН ПАРТИЦИЙ ПО ДНЯМ (для догрузки ключей из API) ===")
    print(f"страниц по 1000: {pages:,}")
    for sec in (5, 10, 20):
        h = pages * sec / 3600
        print(f"  при {sec:>2} с/запрос: {h:6.1f} ч последовательно, {h/3:5.1f} ч при 3 воркерах")

    print("\n=== КАЧЕСТВО ===")
    print(f"Law: {dict(laws)}")
    print(f"Status: {dict(statuses)}")
    print(f"EIS заполнен: {eis_filled:,}/{rows:,} ({eis_filled/max(rows,1)*100:.1f}%)")
    print(f"Cost: сумма {cost_sum:,.2f}, непарсящихся {cost_bad:,}, отрицательных {cost_neg:,}, нулевых {cost_zero:,}")
    print(f"позиций с непарсящейся Sum: {pos_sum_bad:,}")
    print(f"расхождений Cost vs Σ Sum: {mismatch:,} ({mismatch/max(rows,1)*100:.2f}%)")
    for e in mismatch_examples:
        print("   пример:", e)
    print(f"распределение числа позиций (21 = >20): {dict(sorted(pos_hist.items()))}")

    plan_path = out_dir / f"partition_plan_{args.dataset}_{args.id_file}.csv"
    with plan_path.open("w", encoding="utf-8", newline="") as f:
        w = csv.writer(f, delimiter=";")
        w.writerow(["conclusion_date", "rows", "pages_1000"])
        for d in dates_sorted:
            w.writerow([d, per_date[d], math.ceil(per_date[d] / 1000)])

    report = {
        "dataset": args.dataset, "id_file": args.id_file, "rows": rows,
        "unique_global_id": uniq, "total_positions": total_positions,
        "distinct_kpgz": len(kpgz), "date_min": dates_sorted[0] if dates_sorted else None,
        "date_max": dates_sorted[-1] if dates_sorted else None,
        "days": days, "pages_1000": pages, "bad_date": bad_date,
        "law": dict(laws), "status": dict(statuses),
        "eis_filled": eis_filled, "cost_sum": round(cost_sum, 2),
        "cost_bad": cost_bad, "cost_neg": cost_neg, "cost_zero": cost_zero,
        "cost_vs_positions_mismatch": mismatch,
        "positions_count_hist": dict(sorted(pos_hist.items())),
    }
    rep_path = out_dir / f"profile_{args.dataset}_{args.id_file}.json"
    rep_path.write_text(json.dumps(report, ensure_ascii=False, indent=2), encoding="utf-8")
    print(f"\nОтчёт: {rep_path}\nПлан:  {plan_path}")


if __name__ == "__main__":
    main()