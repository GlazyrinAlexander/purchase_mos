"""Разведка bulk-выгрузки из паспортов. Не скачивает файлы целиком."""
from __future__ import annotations

import sys
from pathlib import Path
from urllib.parse import quote

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))

import requests
from config.settings import settings

EXPORTS = {
    64018: [47319347, 47304446, 47282108],
    3043:  [47316010, 47302623],
    3042:  [47316020, 47303132, 47254914],
}

STRUCTURES = {
    64018: "https://data-v2.mos.ru/api/v2/odata/64018/7710878000-ContractsAndAgreements/structure-21.12.2026 21:00:24(v3).json",
    3043:  "https://data-v2.mos.ru/api/v2/odata/3043/7710878000-MoscowStateNeeds/structure-21.12.2026 21:00:42(v2).json",
    3042:  "https://data-v2.mos.ru/api/v2/odata/3042/7710878000-MoscowGovernmentCustomers/structure-21.12.2026 21:00:43(v2).json",
}


def probe(url: str, label: str, with_key: bool = False) -> None:
    if with_key:
        url += ("&" if "?" in url else "?") + f"api_key={settings.mos_api_key}"
    try:
        r = requests.get(url, stream=True, timeout=(10, 90), allow_redirects=True)
    except Exception as e:
        print(f"{label:38s} FAIL {type(e).__name__}")
        return

    cl = r.headers.get("Content-Length")
    size = f"{int(cl)/1048576:.1f} MB" if cl and cl.isdigit() else cl
    print(f"{label:38s} {r.status_code}  size={size}  type={r.headers.get('Content-Type')}")
    cd = r.headers.get("Content-Disposition")
    if cd:
        print(f"   disposition: {cd}")
    if r.status_code == 200:
        chunk = next(r.iter_content(600), b"")
        print(f"   first bytes: {chunk[:300]!r}")
    r.close()


print("=== A. Выгрузка без ключа ===")
for ds, ids in EXPORTS.items():
    for fid in ids:
        probe(f"https://data-v2.mos.ru/api/v2/odata/export/catalog?idFile={fid}",
              f"{ds} idFile={fid}")

print("\n=== B. Выгрузка с api_key ===")
for ds, ids in EXPORTS.items():
    probe(f"https://data-v2.mos.ru/api/v2/odata/export/catalog?idFile={ids[0]}",
          f"{ds} + key", with_key=True)

print("\n=== C. Структурные файлы v2 ===")
for ds, url in STRUCTURES.items():
    base, fname = url.rsplit("/", 1)
    probe(f"{base}/{quote(fname)}", f"{ds} structure v2")

print("\n=== D. Разведка v2 OData ===")
for path in (
    "https://data-v2.mos.ru/api/v2/odata/$metadata",
    "https://data-v2.mos.ru/api/v2/odata/64018",
    "https://data-v2.mos.ru/api/v2/odata/64018/7710878000-ContractsAndAgreements",
    "https://data-v2.mos.ru/api/v2/version",
):
    probe(path, path.replace("https://data-v2.mos.ru", ""))