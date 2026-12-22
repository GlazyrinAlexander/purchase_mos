"""Проверка возможностей API: $top, $orderby, $filter, деградация на глубоких offset."""
import sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import requests
from config.settings import settings

URL = f"{settings.mos_api_base_url}/datasets/{settings.mos_dataset_id}/rows"
KEY = settings.mos_api_key


def probe(label, params, timeout=180):
    t0 = time.perf_counter()
    try:
        r = requests.get(URL, params={"api_key": KEY, **params}, timeout=timeout)
        dt = time.perf_counter() - t0
        n = first = last = None
        try:
            j = r.json()
            if isinstance(j, list):
                n = len(j)
                if n:
                    first, last = j[0].get("global_id"), j[-1].get("global_id")
        except Exception:
            pass
        print(f"{label:34s} HTTP {r.status_code}  {dt:7.2f}s  rows={n}  first={first}  last={last}")
        return r, n
    except Exception as e:
        print(f"{label:34s} FAIL  {type(e).__name__}: {e}")
        return None, None


print("=== 1. Размер страницы ===")
for top in (1000, 5000, 10000):
    probe(f"$top={top}", {"$top": top, "$skip": 0})
    time.sleep(1)

print("\n=== 2. Поддержка $orderby ===")
r, n = probe("$orderby=global_id", {"$top": 20, "$skip": 0, "$orderby": "global_id"})
if r is not None and r.status_code == 200:
    try:
        ids = [x["global_id"] for x in r.json()]
        print(f"   отсортировано по возрастанию: {ids == sorted(ids)}")
    except Exception as e:
        print(f"   не удалось проверить порядок: {e}")
time.sleep(1)

print("\n=== 3. Поддержка $filter (keyset) ===")
probe("$filter=global_id gt 2613921597",
      {"$top": 5, "$orderby": "global_id", "$filter": "global_id gt 2613921597"})
time.sleep(1)

print("\n=== 4. Деградация на глубоких offset ===")
for skip in (0, 100_000, 1_000_000, 3_000_000):
    probe(f"$skip={skip}", {"$top": 1000, "$skip": skip})
    time.sleep(1)

print("\n=== 5. Полный элемент Positions ===")
r, _ = probe("Positions sample", {"$top": 1, "$skip": 0})
if r is not None and r.status_code == 200:
    import json
    rows = r.json()
    if rows:
        pos = rows[0].get("Cells", {}).get("Positions") or []
        print(f"   позиций в записи: {len(pos)}")
        if pos:
            print(json.dumps(pos[0], ensure_ascii=False, indent=2))