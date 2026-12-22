"""Проверка, применяются ли orderby/filter ФАКТИЧЕСКИ, а не просто возвращают 200."""
import sys, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import requests
from config.settings import settings

ROWS = f"{settings.mos_api_base_url}/datasets/{settings.mos_dataset_id}/rows"
KEY = settings.mos_api_key


def get(label, params, timeout=150):
    t0 = time.perf_counter()
    try:
        r = requests.get(ROWS, params={"api_key": KEY, **params}, timeout=timeout)
        dt = time.perf_counter() - t0
        if r.status_code != 200:
            print(f"{label:44s} HTTP {r.status_code} {dt:6.2f}s")
            return None
        j = r.json()
        if not isinstance(j, list) or not j:
            print(f"{label:44s} 200 {dt:6.2f}s пусто/не список")
            return None
        ids = [x.get("global_id") for x in j]
        mono_asc = ids == sorted(ids)
        mono_desc = ids == sorted(ids, reverse=True)
        print(f"{label:44s} 200 {dt:6.2f}s n={len(ids)} first={ids[0]} last={ids[-1]} "
              f"asc={mono_asc} desc={mono_desc}")
        return ids
    except Exception as e:
        print(f"{label:44s} FAIL {type(e).__name__}")
        return None


print("=== Базовая линия ===")
base = get("baseline $top=5", {"$top": 5, "$skip": 0})
if not base:
    sys.exit("Базовый запрос не прошёл — повторите позже")
FIRST, LAST = base[0], base[-1]
print(f"   эталон: first={FIRST} last={LAST}\n")

print("=== Тест сортировки по УБЫВАНИЮ (решающий) ===")
for p in ("orderby", "$order", "order", "$sort", "sort"):
    ids = get(f"{p}=global_id desc", {"$top": 5, "$skip": 0, p: "global_id desc"})
    if ids:
        if ids[0] == FIRST:
            print("   → ПАРАМЕТР ИГНОРИРУЕТСЯ (first совпал с baseline)")
        elif ids == sorted(ids, reverse=True) and ids[0] != FIRST:
            print("   → ✅ СОРТИРОВКА ПРИМЕНЕНА")
        else:
            print("   → неясно, нужен повтор")
    time.sleep(1)

print("\n=== Тест фильтра (решающий для keyset) ===")
for p in ("filter", "$where", "where"):
    for expr in (f"global_id gt {LAST}", f"global_id > {LAST}"):
        ids = get(f"{p}={expr[:28]}", {"$top": 5, "$skip": 0, p: expr})
        if ids:
            if ids[0] == FIRST:
                print("   → ПАРАМЕТР ИГНОРИРУЕТСЯ")
            elif all(i > LAST for i in ids):
                print("   → ✅ ФИЛЬТР ПРИМЕНЁН — keyset возможен!")
            else:
                print("   → частичное совпадение, неясно")
        time.sleep(1)

print("\n=== Полные метаданные набора ===")
try:
    r = requests.get(f"{settings.mos_api_base_url}/datasets/{settings.mos_dataset_id}",
                     params={"api_key": KEY}, timeout=60)
    import json
    print(json.dumps(r.json(), ensure_ascii=False, indent=2)[:4000])
except Exception as e:
    print(f"FAIL {e}")