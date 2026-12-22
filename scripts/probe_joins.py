"""Джойны 64018 -> 3043 / 3042. Полные GET: проекция срезает LINK.value."""
from __future__ import annotations

import sys
import time
from collections import Counter
from pathlib import Path


def _find_root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists() or (c / "config" / "settings.py").exists():
            return c
    raise RuntimeError("Корень проекта не найден (нет pyproject.toml / config/settings.py)")


ROOT = _find_root(Path(__file__).resolve())
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import requests
from config.settings import settings

settings.require_api_key()
KEY, BASE = settings.mos_api_key, settings.mos_api_base_url


def rows(ds: int, params: dict | None = None, proj: list | None = None, timeout: int = 200):
    url = f"{BASE}/datasets/{ds}/rows"
    p = {"api_key": KEY, **(params or {})}
    t0 = time.perf_counter()
    try:
        r = (requests.post(url, params=p, json=proj, timeout=timeout) if proj
             else requests.get(url, params=p, timeout=timeout))
        dt = time.perf_counter() - t0
        if r.status_code != 200:
            print(f"   ds={ds} HTTP {r.status_code} {dt:.1f}s :: {r.text[:150]}")
            return []
        j = r.json()
        out = j if isinstance(j, list) else []
        print(f"   ds={ds} OK {dt:.1f}s n={len(out)}")
        return out
    except Exception as e:
        print(f"   ds={ds} FAIL {type(e).__name__}")
        return []


def parts(link):
    if not isinstance(link, dict):
        return None, None
    val = link.get("value")
    code = val.split("/", 1)[0].strip() if isinstance(val, str) and "/" in val else None
    return link.get("global_id"), code


def lookup(ds: int, gid, code, label: str) -> None:
    if code and str(code).isdigit():
        for field in ("ID", "global_id"):
            got = rows(ds, {"$top": 3, "$filter": f"Cells/{field} eq {code}"})
            if got:
                print(f"   ✅ {label}: найден по Cells/{field}={code}")
                print(f"      {got[0].get('Cells')}")
                return
            time.sleep(1)
    if gid:
        got = rows(ds, {"$top": 3, "$filter": f"Cells/global_id eq {gid}"})
        if got:
            print(f"   ✅ {label}: найден по global_id={gid}")
            print(f"      {got[0].get('Cells')}")
            return
    print(f"   ❌ {label}: НЕ найден (gid={gid}, code={code})")


def check_block(title: str, params: dict) -> None:
    print(f"\n=== {title} ===")
    for rec in rows(64018, params):
        c = rec.get("Cells", {})
        s_gid, s_code = parts(c.get("SupplierId"))
        c_gid, c_code = parts(c.get("CustomerId"))
        print(f"\ncontract {rec.get('global_id')} Law={c.get('Law')}")
        print(f"   supplier gid={s_gid} code={s_code} | customer gid={c_gid} code={c_code}")
        lookup(3043, s_gid, s_code, "поставщик→3043")
        lookup(3042, c_gid, c_code, "заказчик→3042")
        time.sleep(1)


check_block("A. Джойн на 44-ФЗ (полный GET)", {"$top": 3})
check_block("B. Покрытие 223-ФЗ справочниками",
            {"$top": 3, "$filter": "Cells/Law eq '223-ФЗ'"})

print("\n=== C. Профиль 3043 ===")
sup = rows(3043, {"$top": 1000},
           proj=["global_id", "ID", "INN", "OKOPF_Code",
                 "SubjectOfSmallBusiness", "LegalAddress"])
if sup:
    cells = [r.get("Cells", {}) for r in sup]
    print(f"   СМП: {dict(Counter(x.get('SubjectOfSmallBusiness') for x in cells))}")
    print(f"   ОКОПФ топ-5: {Counter(x.get('OKOPF_Code') for x in cells).most_common(5)}")
    filled = sum(1 for x in cells if (x.get('LegalAddress') or '').strip())
    print(f"   LegalAddress заполнен: {filled}/{len(cells)}")
    print(f"   длина ИНН: {dict(Counter(len(str(x.get('INN') or '')) for x in cells))}")

print("\n=== D. Профиль 3042: ГРБС ===")
cus = rows(3042, {"$top": 1000},
           proj=["global_id", "ID", "INN", "MainDisposerOfBudget", "OKOPF_Code"])
if cus:
    cells = [r.get("Cells", {}) for r in cus]
    grbs = Counter(str(x.get("MainDisposerOfBudget"))[:60] for x in cells)
    print(f"   уникальных ГРБС: {len(grbs)}")
    for k, v in grbs.most_common(5):
        print(f"      {v:5d}  {k}")