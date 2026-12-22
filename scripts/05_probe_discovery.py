"""Разведка: потолок $top, альтернативные написания sort/filter, bulk-эндпоинты."""
import sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import requests
from config.settings import settings

DS = settings.mos_dataset_id
BASE = settings.mos_api_base_url
KEY = settings.mos_api_key
ROWS = f"{BASE}/datasets/{DS}/rows"


def hit(label, url, params=None, timeout=90):
    t0 = time.perf_counter()
    try:
        r = requests.get(url, params={"api_key": KEY, **(params or {})}, timeout=timeout)
        dt = time.perf_counter() - t0
        kind = "ОТКАЗ ВАЛИДАЦИИ" if (r.status_code == 400 and dt < 2) else "обработка"
        print(f"{label:42s} {r.status_code}  {dt:6.2f}s  {kind}")
        return r, dt
    except Exception as e:
        print(f"{label:42s} FAIL {type(e).__name__}")
        return None, None


print("=== A. Потолок $top (400 быстро = отвергнуто) ===")
for top in (1001, 1500, 2000, 2500, 3000):
    hit(f"$top={top}", ROWS, {"$top": top, "$skip": 0})

print("\n=== B. Написания сортировки ===")
for p in ("$orderby", "orderby", "$order", "order", "$sort", "sort"):
    hit(f"{p}=global_id", ROWS, {"$top": 1, p: "global_id"})

print("\n=== C. Написания фильтра ===")
for p in ("$filter", "filter", "$where", "where"):
    hit(f"{p}=global_id gt 2613921597", ROWS, {"$top": 1, p: "global_id gt 2613921597"})

print("\n=== D. Практический потолок offset ===")
for skip in (200_000, 300_000, 500_000):
    hit(f"$skip={skip}", ROWS, {"$top": 1000, "$skip": skip}, timeout=120)
    time.sleep(1)

print("\n=== E. Поиск bulk-выгрузки / метаданных ===")
for suffix in ("", "/structure", "/versions", "/file", "/download", "/export"):
    url = f"{BASE}/datasets/{DS}{suffix}"
    r, _ = hit(f"/datasets/{DS}{suffix}", url, timeout=60)
    if r is not None and r.status_code == 200:
        print(f"   тело (600 симв.): {r.text[:600]}\n")

print("\n=== F. Остаток ключей Positions ===")
r, _ = hit("Positions full", ROWS, {"$top": 1, "$skip": 0})
if r is not None and r.status_code == 200:
    import json
    rows = r.json()
    if rows:
        pos = rows[0].get("Cells", {}).get("Positions") or []
        if pos:
            print("   ключи:", list(pos[0].keys()))
            print(json.dumps(pos[0], ensure_ascii=False, indent=2))