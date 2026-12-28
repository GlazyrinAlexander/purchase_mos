"""Скачивание bulk-ZIP + инспекция CSV. Без ключа API."""
from __future__ import annotations

import csv
import io
import zipfile
from pathlib import Path

import requests

from ingestion.common.manifest import mark
from ingestion.common.paths import zip_path

EXPORT_URL = "https://data-v2.mos.ru/api/v2/odata/export/catalog"


def _decode(head: bytes) -> tuple[str, str]:
    cut = head.rfind(b"\n")
    if cut > 0:
        head = head[: cut + 1]
    for enc in ("utf-8-sig", "utf-8", "cp1251"):
        try:
            return head.decode(enc), enc
        except UnicodeDecodeError:
            continue
    return head.decode("utf-8", errors="replace"), "utf-8"


def fetch(dataset: int, id_file: int, force: bool = False) -> Path:
    dest = zip_path(dataset, id_file)
    dest.parent.mkdir(parents=True, exist_ok=True)
    if dest.exists() and not force:
        return dest
    tmp = dest.with_suffix(".part")
    with requests.get(EXPORT_URL, params={"idFile": id_file},
                      stream=True, timeout=(10, 1800)) as r:
        r.raise_for_status()
        with tmp.open("wb") as f:
            for chunk in r.iter_content(1024 * 1024):
                f.write(chunk)
    tmp.replace(dest)          # атомарно: недокачанный файл не выдаётся за готовый
    mark(dataset, id_file, "download", bytes=dest.stat().st_size)
    return dest


def inspect(dataset: int, id_file: int, header_rows: int = 2) -> dict:
    """Показывает фактический заголовок и первую строку ДАННЫХ (не подписи)."""
    p = zip_path(dataset, id_file)
    with zipfile.ZipFile(p) as z:
        members = z.infolist()
        name = z.namelist()[0]
        with z.open(name) as raw:
            head = raw.read(262_144)
    text, enc = _decode(head)
    delim = max((";", ",", "\t"), key=text.split("\n", 1)[0].count)
    rows = list(csv.reader(io.StringIO(text), delimiter=delim))
    header = rows[0] if rows else []
    data = rows[header_rows] if len(rows) > header_rows else None
    return {
        "inner": name,
        "members": [(i.filename, i.file_size) for i in members],
        "encoding": enc, "delimiter": delim,
        "header": header,
        "captions": rows[1] if len(rows) > 1 else None,
        "first_data_row": data,          # None ⇒ данных не видно, verdict не выносим
    }