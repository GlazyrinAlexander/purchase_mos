"""Каталог релизов из паспорта набора: какой файл брать для загрузки.

Паспорт — единственный известный источник ссылок на bulk-выгрузку.
API /datasets/{id} их не отдаёт. Поэтому паспорт должен лежать на диске.
"""
from __future__ import annotations

import csv
import re
from collections import defaultdict
from pathlib import Path

import requests

from ingestion.common.paths import ROOT

EXPORT_URL = "https://data-v2.mos.ru/api/v2/odata/export/catalog"
PASSPORT_DIR = ROOT / "data_passport"

_ROW = re.compile(r"^data-(\d{8})-release-(\d{8})$")
_ID = re.compile(r"idFile=(\d+)")

def _resolve_path(path: str | Path) -> Path:
    p = Path(path)
    if p.is_absolute() and p.exists():
        return p
    for cand in (PASSPORT_DIR / p, ROOT / p, Path.cwd() / p):
        if cand.exists():
            return cand
    raise FileNotFoundError(
        f"Паспорт не найден: {path}. Ожидаю в {PASSPORT_DIR} или по полному пути."
    )

def choose_for(dataset: int, release_date: str | None = None, probe: bool = True) -> dict:
    """Выбор файла по имени паспорта из реестра — для оркестратора."""
    from config.datasets import DATASETS
    name = DATASETS.get(dataset, {}).get("passport")
    if not name:
        raise KeyError(f"Для набора {dataset} не задан passport в config/datasets.py")
    return choose(name, release_date, probe)

def passport_meta(path: str | Path) -> dict:
    """identifier / title / modified — чтобы убедиться, что паспорт от нужного набора."""
    p = _resolve_path(path)
    meta: dict = {}
    with p.open("r", encoding="utf-8-sig", newline="") as f:
        for rec in csv.reader(f, delimiter=";"):
            if len(rec) >= 2 and rec[0].strip() in {
                "identifier", "title", "modified", "created", "format", "valid"
            }:
                meta[rec[0].strip()] = rec[1].strip()
    return meta


def read_passport(path: str | Path) -> list[dict]:
    p = _resolve_path(path)
    rows: list[dict] = []
    with p.open("r", encoding="utf-8-sig", newline="") as f:
        for rec in csv.reader(f, delimiter=";"):
            if len(rec) < 2:
                continue
            m = _ROW.match(rec[0].strip())
            idm = _ID.search(rec[1])
            if m and idm:
                rows.append({
                    "structure_date": m.group(1),
                    "release_date": m.group(2),
                    "id_file": int(idm.group(1)),
                    "url": rec[1].strip(),
                })
    if not rows:
        raise ValueError(f"В паспорте {p} нет строк data-*-release-*")
    return rows


def releases(rows: list[dict]) -> dict[str, list[int]]:
    out: dict[str, list[int]] = defaultdict(list)
    for r in rows:
        out[r["release_date"]].append(r["id_file"])
    return dict(out)


def probe_size(id_file: int, timeout: tuple[int, int] = (10, 30)) -> int | None:
    """Только заголовки. Тело не читаем — файл может быть 700 МБ."""
    try:
        with requests.get(EXPORT_URL, params={"idFile": id_file},
                          stream=True, timeout=timeout) as r:
            if r.status_code != 200:
                return None
            cl = r.headers.get("Content-Length")
            return int(cl) if cl and cl.isdigit() else None
    except requests.RequestException:
        return None


def choose(path: str | Path, release_date: str | None = None,
           probe: bool = True) -> dict:
    """Крупнейший файл за дату релиза. Мелкие и нулевые — незавершённые сборки."""
    rows = read_passport(path)
    rel = releases(rows)
    date = release_date or max(rel)
    if date not in rel:
        raise KeyError(f"Релиза {date} нет в паспорте. Доступно: {len(rel)} дат")

    candidates = [{"id_file": fid, "bytes": probe_size(fid) if probe else None}
                  for fid in rel[date]]
    known = [c for c in candidates if c["bytes"]]
    chosen = max(known, key=lambda c: c["bytes"]) if known else None

    return {
        "release_date": date,
        "release_iso": f"{date[:4]}-{date[4:6]}-{date[6:]}",
        "candidates": candidates,
        "chosen": chosen,
        "meta": passport_meta(path),
    }


def available_dates(path: str | Path, limit: int | None = None) -> list[str]:
    dates = sorted(releases(read_passport(path)), reverse=True)
    return dates[:limit] if limit else dates