"""data.mos.ru -> Parquet. Возобновляемая постраничная загрузка частями."""
from __future__ import annotations

import argparse
import json
import sys
import time
from datetime import datetime, timezone
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import pandas as pd
import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from tqdm import tqdm

from config.settings import settings

ROWS_URL = f"{settings.mos_api_base_url}/datasets/{settings.mos_dataset_id}/rows"


def make_session() -> requests.Session:
    s = requests.Session()
    retry = Retry(
        total=4, connect=4, read=4, status=4,
        backoff_factor=2,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=frozenset({"GET"}),
        respect_retry_after_header=True,
        raise_on_status=False,
    )
    s.mount("https://", HTTPAdapter(max_retries=retry))
    s.mount("http://", HTTPAdapter(max_retries=retry))
    return s


def fetch_page(session, offset, top, orderby, timeout, max_attempts=5) -> list:
    params = {"api_key": settings.mos_api_key, "$top": top, "$skip": offset}
    if orderby:
        params["$orderby"] = orderby
    last = None
    for attempt in range(1, max_attempts + 1):
        try:
            r = session.get(ROWS_URL, params=params, timeout=timeout)
            if r.status_code != 200:
                raise RuntimeError(f"HTTP {r.status_code}: {r.text[:200]}")
            data = r.json()
            if not isinstance(data, list):
                raise RuntimeError(f"ожидался list, получен {type(data).__name__}")
            return data
        except Exception as e:
            last = e
            if attempt == max_attempts:
                break
            wait = min(60, 2 ** attempt)
            print(f"\n  offset={offset}: попытка {attempt}/{max_attempts} failed ({e}); sleep {wait}s")
            time.sleep(wait)
    raise RuntimeError(f"offset={offset}: исчерпаны попытки, последняя ошибка: {last}")


def to_records(rows: list, load_id: str, extracted_at: str) -> list[dict]:
    """Cells сериализуем в строку ЗДЕСЬ, чтобы в Parquet не было вложенных структур."""
    out = []
    for r in rows:
        out.append({
            "global_id": r.get("global_id"),
            "source_row_num": r.get("Number"),
            "cells": json.dumps(r.get("Cells"), ensure_ascii=False, separators=(",", ":")),
            "_load_id": load_id,
            "_extracted_at": extracted_at,
        })
    return out


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--max-records", type=int, default=settings.mos_max_records)
    ap.add_argument("--page-size", type=int, default=settings.mos_page_size)
    ap.add_argument("--pages-per-part", type=int, default=20)
    ap.add_argument("--orderby", default=None, help="например global_id; включать после probe")
    ap.add_argument("--timeout", type=int, default=180)
    ap.add_argument("--load-id", default=None, help="существующий load_id для продолжения")
    args = ap.parse_args()

    settings.require_api_key()

    root = settings.raw_path / f"dataset_{settings.mos_dataset_id}"
    root.mkdir(parents=True, exist_ok=True)

    if args.load_id:
        load_id = args.load_id
        load_dir = root / load_id
        mf_path = load_dir / "manifest.json"
        if not mf_path.exists():
            sys.exit(f"manifest не найден: {mf_path}")
        manifest = json.loads(mf_path.read_text(encoding="utf-8"))
        print(f"▶ Продолжаем загрузку {load_id} с offset={manifest['next_offset']}")
    else:
        load_id = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")
        load_dir = root / load_id
        load_dir.mkdir(parents=True, exist_ok=True)
        manifest = {
            "load_id": load_id,
            "dataset_id": settings.mos_dataset_id,
            "page_size": args.page_size,
            "orderby": args.orderby,
            "max_records": args.max_records,
            "next_offset": 0,
            "rows_written": 0,
            "parts": [],
            "status": "running",
            "started_at": datetime.now(timezone.utc).isoformat(),
        }
        mf_path = load_dir / "manifest.json"

    extracted_at = manifest.get("extracted_at") or datetime.now(timezone.utc).isoformat()
    manifest["extracted_at"] = extracted_at

    if not args.orderby:
        print("⚠ $orderby не задан: порядок страниц не гарантирован, "
              "offset-пагинация может дать пропуски/дубли. Проверьте probe.")

    def save_manifest():
        manifest["updated_at"] = datetime.now(timezone.utc).isoformat()
        mf_path.write_text(json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8")

    session = make_session()
    buffer: list[dict] = []
    pages_in_buffer = 0
    offset = manifest["next_offset"]
    part_idx = len(manifest["parts"])

    def flush():
        nonlocal buffer, pages_in_buffer, part_idx
        if not buffer:
            return
        name = f"part_{part_idx:05d}.parquet"
        pd.DataFrame(buffer).to_parquet(load_dir / name, engine="pyarrow", compression="snappy", index=False)
        manifest["parts"].append({"file": name, "rows": len(buffer)})
        manifest["next_offset"] = offset
        manifest["rows_written"] = sum(p["rows"] for p in manifest["parts"])
        save_manifest()
        print(f"\n  💾 {name}: {len(buffer)} строк (всего {manifest['rows_written']})")
        buffer, pages_in_buffer = [], 0
        part_idx += 1

    save_manifest()
    try:
        with tqdm(total=args.max_records, initial=offset, desc="Загрузка", unit="зап") as pbar:
            while offset < args.max_records:
                rows = fetch_page(session, offset, args.page_size, args.orderby, args.timeout)
                if not rows:
                    print("\n⚠ Пустая страница — данные закончились.")
                    break
                buffer.extend(to_records(rows, load_id, extracted_at))
                offset += len(rows)          # ключевое исправление
                pages_in_buffer += 1
                pbar.update(len(rows))
                if pages_in_buffer >= args.pages_per_part:
                    flush()
                if len(rows) < args.page_size:
                    print("\n⚠ Неполная страница — последняя.")
                    break
                time.sleep(settings.mos_sleep_between_pages)
        flush()
        manifest["status"] = "complete"
        save_manifest()
        print(f"\n✅ load_id={load_id}, строк={manifest['rows_written']}, частей={len(manifest['parts'])}")
        print(f"   {load_dir}")
    except KeyboardInterrupt:
        flush()
        manifest["status"] = "interrupted"
        save_manifest()
        print(f"\n⏸ Прервано. Продолжить: --load-id {load_id}")
    except Exception as e:
        flush()
        manifest["status"] = "failed"
        manifest["error"] = str(e)
        save_manifest()
        print(f"\n❌ {e}\n   Продолжить: --load-id {load_id}")
        raise


if __name__ == "__main__":
    main()