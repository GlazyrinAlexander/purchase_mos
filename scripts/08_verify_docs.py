"""Проверка возможностей API по официальной документации + разведка набора 3043."""
import sys, json, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import requests
from config.settings import settings

BASE, KEY = settings.mos_api_base_url, settings.mos_api_key


def show(label, r, dt, show_body=0):
    if r is None:
        print(f"{label:52s} FAIL")
        return None
    n = None
    first = last = None
    try:
        j = r.json()
        if isinstance(j, list) and j and isinstance(j[0], dict) and "global_id" in j[0]:
            n = len(j)
            first, last = j[0]["global_id"], j[-1]["global_id"]
    except Exception:
        pass
    extra = f" n={n} first={first} last={last}" if n else ""
    print(f"{label:52s} {r.status_code} {dt:6.2f}s{extra}")
    if show_body and r.status_code == 200:
        print(r.text[:show_body])
    return r


def get(label, path, params=None, timeout=150, show_body=0):
    t0 = time.perf_counter()
    try:
        r = requests.get(BASE + path, params={"api_key": KEY, **(params or {})}, timeout=timeout)
        return show(label, r, time.perf_counter() - t0, show_body)
    except Exception as e:
        print(f"{label:52s} FAIL {type(e).__name__}")
        return None


def post_proj(label, path, fields, params=None, timeout=150):
    t0 = time.perf_counter()
    try:
        r = requests.post(BASE + path, params={"api_key": KEY, **(params or {})},
                          json=fields, timeout=timeout)
        return show(label, r, time.perf_counter() - t0)
    except Exception as e:
        print(f"{label:52s} FAIL {type(e).__name__}")
        return None


print("=== A. Набор 3043: объём, версия, структура ===")
get("3043 count", "/datasets/3043/count", show_body=200)
get("3043 version", "/datasets/3043/version", show_body=300)
r = get("3043 meta", "/datasets/3043", {"$inlinecount": "allpages"})
if r is not None and r.status_code == 200:
    m = r.json()
    m = m[0] if isinstance(m, list) else m
    print(f"   ItemsCount={m.get('ItemsCount')} Version={m.get('VersionNumber')} Date={m.get('VersionDate')}")
    def walk(cols, ind=1):
        for c in cols or []:
            print("   " * ind + f"{c.get('Name')} [{c.get('Type')}] — {c.get('Caption')}")
            walk(c.get("SubColumns"), ind + 1)
    walk(m.get("Columns"))

print("\n=== B. Правильный путь /version (не /versions) ===")
get("64018 version", "/datasets/64018/version", show_body=300)

print("\n=== C. $orderby на наборе из документации (658) ===")
get("658 $orderby=global_id", "/datasets/658/rows", {"$top": 3, "$orderby": "global_id"})
get("658 $orderby=global_id desc", "/datasets/658/rows", {"$top": 3, "$orderby": "global_id desc"})

print("\n=== D. $filter с префиксом Cells/ на 64018 ===")
for expr in (
    "Cells/global_id eq 2613921597",
    "Cells/ConclusionDate eq '28.08.2023'",
    "Cells/ConclusionDate eq '2023'",
    "Cells/ConclusionDate eq '.2023'",
    "Cells/Law eq '44'",
):
    get(f"64018 filter {expr[:34]}", "/datasets/64018/rows", {"$top": 5, "$filter": expr})
    time.sleep(1)

print("\n=== E. $orderby с префиксом Cells/ на 64018 ===")
get("64018 $orderby=Cells/global_id desc", "/datasets/64018/rows",
    {"$top": 5, "$orderby": "Cells/global_id desc"})

print("\n=== F. POST-проекция: влияет ли на латентность ===")
get("64018 GET без проекции (эталон)", "/datasets/64018/rows", {"$top": 1000, "$skip": 0})
post_proj("64018 POST проекция без Positions", "/datasets/64018/rows",
          ["global_id", "ConclusionDate", "Cost", "Law", "Status"], {"$top": 1000, "$skip": 0})

print("\n=== G. Пиннинг версии ===")
get("64018 versionNumber=3", "/datasets/64018/rows",
    {"$top": 2, "versionNumber": 3})

print("\n=== H. Поиск связанных наборов ===")
r = get("datasets list", "/datasets", {"$inlinecount": "allpages", "$top": 1000})
if r is not None and r.status_code == 200:
    j = r.json()
    items = j.get("Items", j) if isinstance(j, dict) else j
    print(f"   всего получено: {len(items)}")
    for it in items:
        cap = str(it.get("Caption", ""))
        if any(w in cap.lower() for w in ("поставщ", "закупк", "контракт", "заказчик", "грбс")):
            print(f"   ★ {it.get('Id'):6} {cap[:80]}")