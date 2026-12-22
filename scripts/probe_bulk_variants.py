"""Дешёвая проверка нескольких idFile: есть ли в CSV нормальные ссылки вместо LinkValue@."""
from __future__ import annotations

import csv
import io
import struct
import sys
import zlib
from pathlib import Path


def _find_root(start: Path) -> Path:
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists() or (c / "config" / "settings.py").exists():
            return c
    raise RuntimeError("Корень проекта не найден")


ROOT = _find_root(Path(__file__).resolve())
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

import requests

EXPORT_URL = "https://data-v2.mos.ru/api/v2/odata/export/catalog"

CANDIDATES = [
    ("64018 rel 20261221", 47319347),
    ("64018 rel 20261221", 47304446),
    ("64018 rel 20261221", 47282108),
    ("64018 rel 20261221", 47279560),
    ("64018 rel 20261221", 47276275),
    ("64018 rel 20261221", 47272924),
    ("64018 rel 20261221", 47255397),
    ("64018 rel 20261220", 47218591),
    ("64018 rel 20261220", 47203698),
    ("64018 rel 20260529", 15438786),
]


def peek(id_file: int, extra: dict | None = None, nbytes: int = 300_000):
    params = {"idFile": id_file, **(extra or {})}
    buf = b""
    try:
        with requests.get(EXPORT_URL, params=params, stream=True, timeout=(10, 120)) as r:
            if r.status_code != 200:
                return None, f"HTTP {r.status_code}", None
            cl = r.headers.get("Content-Length")
            for chunk in r.iter_content(65536):
                buf += chunk
                if len(buf) >= nbytes:
                    break
    except Exception as e:
        return None, f"FAIL {type(e).__name__}", None

    if buf[:4] != b"PK\x03\x04":
        return None, f"не ZIP, начало={buf[:60]!r}", cl

    method = struct.unpack_from("<H", buf, 8)[0]
    nlen = struct.unpack_from("<H", buf, 26)[0]
    xlen = struct.unpack_from("<H", buf, 28)[0]
    name = buf[30:30 + nlen].decode("utf-8", "replace")
    start = 30 + nlen + xlen

    if method != 8:
        return name, f"метод сжатия {method} не deflate", cl

    d = zlib.decompressobj(-15)
    try:
        raw = d.decompress(buf[start:], 3_000_000)
    except Exception as e:
        return name, f"inflate fail {e}", cl
    return name, raw.decode("utf-8-sig", "replace"), cl


def report(label: str, id_file: int, extra: dict | None = None) -> None:
    name, text, cl = peek(id_file, extra)
    size = f"{int(cl) / 1048576:.1f} MB" if cl and cl.isdigit() else "?"
    tag = f"{label} idFile={id_file}" + (f" {extra}" if extra else "")
    print(f"\n── {tag}  size={size}  inner={name}")

    if not text or text.startswith(("HTTP", "FAIL", "не ZIP", "метод", "inflate")):
        print(f"   {text}")
        return

    rows = []
    try:
        for i, row in enumerate(csv.reader(io.StringIO(text), delimiter=";")):
            rows.append(row)
            if i >= 3:
                break
    except Exception as e:
        print(f"   csv parse fail: {e}")
        print(f"   начало: {text[:300]!r}")
        return

    if not rows:
        print("   пусто")
        return

    header = rows[0]
    print(f"   колонок={len(header)}")
    print(f"   header={header}")

    link_cols = [i for i, h in enumerate(header)
                 if "customer" in h.lower() or "supplier" in h.lower()]
    data = rows[2] if len(rows) > 2 else (rows[1] if len(rows) > 1 else None)
    if data is None:
        print("   данных не видно в первых байтах")
        return

    for i in link_cols:
        val = data[i] if i < len(data) else "<нет>"
        bad = "LinkValue@" in str(val)
        print(f"   {header[i]!r} = {str(val)[:90]!r}  {'❌ БАТО' if bad else '✅ значение'}")

    if not link_cols:
        print(f"   первая данные: {[c[:70] for c in data]}")


print("=== A. Все файлы релизов 64018 ===")
for label, fid in CANDIDATES:
    report(label, fid)

print("\n=== B. Спекулятивно: параметры формата (могут игнорироваться) ===")
for extra in ({"format": "json"}, {"type": "json"}, {"exportFormat": "json"}):
    report("64018 формат?", 47319347, extra)