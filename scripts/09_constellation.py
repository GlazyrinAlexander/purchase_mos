"""Разведка констелляции наборов + решающие тесты фильтра, проекции и join."""
import sys, json, time
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))
import requests
from config.settings import settings

BASE, KEY = settings.mos_api_base_url, settings.mos_api_key


def meta(ds):
    try:
        r = requests.get(f"{BASE}/datasets/{ds}",
                         params={"api_key": KEY, "$inlinecount": "allpages"}, timeout=45)
        if r.status_code != 200:
            print(f"  {ds}: HTTP {r.status_code}")
            return
        m = r.json()
        m = m[0] if isinstance(m, list) else m
        print(f"\n── {ds} ── {m.get('Caption')}")
        print(f"   ItemsCount={m.get('ItemsCount')}  Version={m.get('VersionNumber')}  Date={m.get('VersionDate')}")
        def walk(cols, ind=1):
            for c in cols or []:
                print("   " * ind + f"{c.get('Name')} [{c.get('Type')}] — {c.get('Caption')}")
                walk(c.get("SubColumns"), ind + 1)
        walk(m.get("Columns"))
    except Exception as e:
        print(f"  {ds}: FAIL {type(e).__name__}")


def rows(ds, label, params=None, proj=None, timeout=150, show=0):
    t0 = time.perf_counter()
    p = {"api_key": KEY, **(params or {})}
    try:
        if proj is None:
            r = requests.get(f"{BASE}/datasets/{ds}/rows", params=p, timeout=timeout)
        else:
            r = requests.post(f"{BASE}/datasets/{ds}/rows", params=p, json=proj, timeout=timeout)
        dt = time.perf_counter() - t0
        n = first = None
        try:
            j = r.json()
            if isinstance(j, list) and j:
                n, first = len(j), j[0].get("global_id")
        except Exception:
            pass
        print(f"{label:50s} {r.status_code} {dt:6.2f}s n={n} first={first}")
        if show and r.status_code == 200:
            print("   " + json.dumps(r.json()[:show], ensure_ascii=False)[:900])
        return r
    except Exception as e:
        print(f"{label:50s} FAIL {type(e).__name__}")
        return None


print("=== A. Справочники и смежные факты ===")
for ds in (3042, 1542, 1543, 3241):
    meta(ds)

print("\n=== B. Проекция на НОВЫХ offset (контроль кэша) ===")
P = ["global_id", "ConclusionDate", "Cost", "Law", "Status"]
for skip in (50_000, 120_000):
    rows(64018, f"POST proj skip={skip}", {"$top": 1000, "$skip": skip}, P)

print("\n=== C. Потолок $top при POST-проекции ===")
for top in (2000, 5000):
    rows(64018, f"POST proj $top={top}", {"$top": top, "$skip": 0}, P)

print("\n=== D. Решающий тест фильтра: дата, которой нет у первой записи ===")
r = rows(64018, "filter ConclusionDate eq '15.03.2021'",
         {"$top": 5, "$filter": "Cells/ConclusionDate eq '15.03.2021'"},
         ["global_id", "ConclusionDate"], show=5)
print("   если first != 2613921597 и все даты == 15.03.2021 → ФИЛЬТР РАБОТАЕТ")

rows(64018, "filter Law eq '223-ФЗ'",
     {"$top": 5, "$filter": "Cells/Law eq '223-ФЗ'"}, ["global_id", "Law"], show=5)

print("\n=== E. Параметр q (полнотекстовый поиск) ===")
rows(3043, "3043 q=СтомАтриум", {"$top": 5, "q": '"СтомАтриум"'},
     ["global_id", "ID", "Name", "INN", "OGRN", "SubjectOfSmallBusiness"], show=5)

print("\n=== F. Проверка join 64018.SupplierId → 3043 ===")
print("   ожидаем: ID=7102578 либо global_id=2612800801")
rows(3043, "3043 первые 3", {"$top": 3},
     ["global_id", "ID", "Name", "INN", "SubjectOfSmallBusiness"], show=3)

print("\n=== G. Глубокий offset на лёгком наборе 3043 ===")
for skip in (100_000, 400_000):
    rows(3043, f"3043 skip={skip}", {"$top": 1000, "$skip": skip},
         ["global_id", "ID", "INN", "Name"])

print("\n=== H. Проекция только Positions (оценка стоимости) ===")
rows(64018, "POST proj Positions only", {"$top": 1000, "$skip": 0},
     ["global_id", "Positions"])

print("\n=== I. Сколько всего наборов ===")
try:
    r = requests.get(f"{BASE}/datasets",
                     params={"api_key": KEY, "$inlinecount": "allpages", "$top": 1}, timeout=45)
    j = r.json()
    print("   Count =", j.get("Count") if isinstance(j, dict) else "нет в ответе")
except Exception as e:
    print("   FAIL", e)