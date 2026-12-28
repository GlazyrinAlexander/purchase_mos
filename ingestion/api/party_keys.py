"""Догрузка ключей сторон из API: contract_id -> customer_id / supplier_id.

Зачем: в bulk-CSV поля Customer id / Supplier id содержат LinkValue@hash
вместо значений. В API POST-проекция срезает LINK.value, но сохраняет
global_id — а он подтверждённо джойнится с 3043.global_id и 3042.global_id.

Стратегия: фильтр по точной дате заключения держит offset мелким,
что обходит 504 на глубоких $skip.
"""
from __future__ import annotations

import csv
import json
import threading
import time
from concurrent.futures import ThreadPoolExecutor, as_completed
from datetime import datetime, timezone
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from config.settings import settings
from ingestion.common.manifest import mark
from ingestion.common.paths import DATA, PARQUET

PROJECTION = ["global_id", "CustomerId", "SupplierId"]
TOP = 1000

SCHEMA = pa.schema([
    ("contract_id", pa.int64()),
    ("customer_id", pa.int64()),
    ("supplier_id", pa.int64()),
    ("conclusion_date", pa.date32()),
    ("_api_version", pa.int32()),
    ("_api_release", pa.int32()),
    ("_extracted_at", pa.timestamp("us", tz="UTC")),
])

_local = threading.local()


def _session() -> requests.Session:
    s = getattr(_local, "s", None)
    if s is None:
        s = requests.Session()
        retry = Retry(
            total=3, backoff_factor=2,
            status_forcelist=(429, 500, 502, 503, 504),
            allowed_methods=frozenset({"GET", "POST"}),
            respect_retry_after_header=True, raise_on_status=False,
        )
        s.mount("https://", HTTPAdapter(max_retries=0, pool_maxsize=16))
        _local.s = s
    return s


def get_version(dataset: int, timeout: int = 30) -> dict:
    r = _session().get(f"{settings.mos_api_base_url}/datasets/{dataset}/version",
                       params={"api_key": settings.mos_api_key}, timeout=timeout)
    r.raise_for_status()
    v = r.json()
    return {"VersionNumber": int(v["VersionNumber"]), "ReleaseNumber": int(v["ReleaseNumber"])}


def _as_int(v) -> int | None:
    try:
        return int(v)
    except (TypeError, ValueError):
        return None


def _gid(link) -> int | None:
    """LINK-объект вида {'global_id': N} либо скалярное число."""
    if isinstance(link, dict):
        return _as_int(link.get("global_id"))
    return _as_int(link)


def _d(s):
    try:
        return datetime.strptime(str(s).strip(), "%d.%m.%Y").date()
    except (ValueError, TypeError, AttributeError):
        return None


def fetch_page(dataset: int, dstr: str, skip: int, version: dict | None,
               timeout: int = 180, attempts: int = 4) -> tuple[list, float]:
    url = f"{settings.mos_api_base_url}/datasets/{dataset}/rows"
    params = {
        "api_key": settings.mos_api_key,
        "$top": TOP, "$skip": skip,
        "$filter": f"Cells/ConclusionDate eq '{dstr}'",
    }
    if version:
        params["versionNumber"] = version["VersionNumber"]
        params["releaseNumber"] = version["ReleaseNumber"]

    last = None
    for attempt in range(1, attempts + 1):
        t0 = time.perf_counter()
        try:
            r = _session().post(url, params=params, json=PROJECTION, timeout=timeout)
            dt = time.perf_counter() - t0
            if r.status_code == 400:
                raise ValueError(f"400 — синтаксис отвергнут: {r.text[:200]}")
            if r.status_code != 200:
                raise RuntimeError(f"HTTP {r.status_code}: {r.text[:120]}")
            data = r.json()
            if not isinstance(data, list):
                raise RuntimeError(f"ожидался список, получен {type(data).__name__}")
            return data, dt
        except ValueError:
            raise                                  # 400 не ретраим — это ошибка синтаксиса
        except Exception as e:
            last = e
            if attempt == attempts:
                break
            time.sleep(min(60, 2 ** attempt))
    raise RuntimeError(f"{dstr} skip={skip}: исчерпаны попытки: {last}")


def fetch_date(dataset: int, dstr: str, version: dict | None,
               sleep_s: float = 1.0, max_pages: int = 60) -> dict:
    rows_out: list[dict] = []
    skip = pages = mismatch = 0
    now = datetime.now(timezone.utc)
    av = version["VersionNumber"] if version else None
    ar = version["ReleaseNumber"] if version else None
    lat: list[float] = []
    target = _d(dstr)                      # сравниваем распарсенные даты

    while pages < max_pages:
        rows, dt = fetch_page(dataset, dstr, skip, version)
        lat.append(dt)
        pages += 1
        print(f"  {dstr} стр.{pages} skip={skip} → {len(rows)} за {dt:.1f}s")
        if not rows:
            break
        for r in rows:
            c = r.get("Cells") or {}
            cd = _d(c.get("ConclusionDate"))
            if cd is not None and target is not None and cd != target:
                mismatch += 1

            cid = _as_int(r.get("global_id"))
            if cid is None:
                cid = _as_int(c.get("global_id"))

            rows_out.append({
                "contract_id": cid,
                "customer_id": _gid(c.get("CustomerId")),
                "supplier_id": _gid(c.get("SupplierId")),
                "conclusion_date": cd,
                "_api_version": av, "_api_release": ar, "_extracted_at": now,
            })
        skip += len(rows)
        if len(rows) < TOP:
            break
        time.sleep(sleep_s)

    return {
        "date": dstr, "rows": rows_out, "pages": pages,
        "date_mismatch": mismatch,
        "null_contract": sum(1 for r in rows_out if r["contract_id"] is None),
        "null_customer": sum(1 for r in rows_out if r["customer_id"] is None),
        "null_supplier": sum(1 for r in rows_out if r["supplier_id"] is None),
        "avg_latency": round(sum(lat) / len(lat), 2) if lat else None,
    }


def read_plan(path: str | Path) -> list[dict]:
    p = Path(path)
    if not p.exists():
        raise FileNotFoundError(f"Нет плана партиций: {p}")
    with p.open("r", encoding="utf-8-sig", newline="") as f:
        return [{"date": r["conclusion_date"],
                 "rows": int(r["rows"]),
                 "pages": int(r["pages_1000"])}
                for r in csv.DictReader(f, delimiter=";")]


def parts_dir(dataset: int, id_file: int) -> Path:
    d = DATA / "api_keys" / str(dataset) / str(id_file)
    d.mkdir(parents=True, exist_ok=True)
    return d


def smoke(dataset: int, id_file: int, plan_path: str | Path) -> dict:
    """Замер латентности минимальной проекции + проверка filter+skip+projection."""
    settings.require_api_key()
    plan = sorted(read_plan(plan_path), key=lambda r: r["rows"])
    picks = [plan[0], plan[len(plan) // 2], plan[-1]]
    version = get_version(dataset)
    out = {"version": version, "probes": []}

    for item in picks:
        d = item["date"]
        rows, dt = fetch_page(dataset, d, 0, version)
        dates = {(_d((r.get("Cells") or {}).get("ConclusionDate")) or "") for r in rows}
        rec = {"date": d, "expected_rows": item["rows"], "skip": 0,
               "got": len(rows), "latency_s": round(dt, 2),
               "filter_applied": all(str(x) == d for x in dates)}
        if len(rows) == TOP:
            rows2, dt2 = fetch_page(dataset, d, TOP, version)
            ids1 = {r.get("global_id") for r in rows}
            ids2 = {r.get("global_id") for r in rows2}
            rec.update(skip_1000_got=len(rows2), skip_1000_latency_s=round(dt2, 2),
                       skip_overlap=len(ids1 & ids2))
        out["probes"].append(rec)

    lat = [p["latency_s"] for p in out["probes"]]
    avg = sum(lat) / len(lat)
    total_pages = sum(r["pages"] for r in plan)
    out["plan_pages"] = total_pages
    out["eta_hours"] = {str(w): round(total_pages * avg / 3600 / w, 1) for w in (1, 2, 3, 4)}
    return out


def run(dataset: int, id_file: int, plan_path: str | Path,
        workers: int = 1, sleep_s: float = 1.0, limit_dates: int = 0) -> dict:
    settings.require_api_key()
    plan = read_plan(plan_path)
    if limit_dates:
        plan = plan[:limit_dates]
    version = get_version(dataset)
    out_dir = parts_dir(dataset, id_file)

    todo = [r for r in plan if not (out_dir / f'{r["date"]}.parquet').exists()]
    print(f"Дат всего {len(plan)}, к загрузке {len(todo)}, версия API {version}")

    stats = {"dates_done": 0, "rows": 0, "pages": 0, "null_contract": 0,
             "null_customer": 0, "null_supplier": 0, "date_mismatch": 0, "failures": []}
    lock = threading.Lock()

    def work(item):
        res = fetch_date(dataset, item["date"], version, sleep_s)
        table = pa.Table.from_pylist(res["rows"], schema=SCHEMA)
        pq.write_table(table, out_dir / f'{item["date"]}.parquet', compression="zstd")
        return res

    with ThreadPoolExecutor(max_workers=workers) as ex:
        futs = {ex.submit(work, it): it["date"] for it in todo}
        for fut in as_completed(futs):
            d = futs[fut]
            try:
                res = fut.result()
                with lock:
                    stats["dates_done"] += 1
                    stats["rows"] += len(res["rows"])
                    stats["pages"] += res["pages"]
                    stats["null_customer"] += res["null_customer"]
                    stats["null_supplier"] += res["null_supplier"]
                    stats["date_mismatch"] += res["date_mismatch"]
                    if stats["dates_done"] % 25 == 0:
                        print(f"  {stats['dates_done']}/{len(todo)} дат, "
                              f"{stats['rows']:,} строк")
            except Exception as e:
                with lock:
                    stats["null_contract"] += res["null_contract"]
                    stats["failures"].append({"date": d, "error": str(e)[:300]})
                print(f"  ❌ {d}: {str(e)[:160]}")

    stats["version"] = version
    (out_dir / "_run_summary.json").write_text(
        json.dumps(stats, ensure_ascii=False, indent=2), encoding="utf-8")
    mark(dataset, id_file, "party_keys", **{k: v for k, v in stats.items() if k != "failures"},
         failures=len(stats["failures"]))
    return stats


def compact(dataset: int, id_file: int) -> dict:
    src = parts_dir(dataset, id_file)
    parts = sorted(src.glob("*.parquet"))
    if not parts:
        raise FileNotFoundError(f"Нет частей в {src}")
    dest_dir = PARQUET / str(dataset) / str(id_file)
    dest_dir.mkdir(parents=True, exist_ok=True)
    dest = dest_dir / "party_keys.parquet"

    writer = pq.ParquetWriter(dest, SCHEMA, compression="zstd")
    total = 0
    for p in parts:
        t = pq.read_table(p, schema=SCHEMA)
        writer.write_table(t)
        total += t.num_rows
    writer.close()
    return {"parts": len(parts), "rows": total, "path": str(dest),
            "bytes": dest.stat().st_size}