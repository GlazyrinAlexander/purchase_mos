"""Состояние прогонов: что уже сделано по (dataset, id_file). Основа идемпотентности."""
from __future__ import annotations

import json
from datetime import datetime, timezone

from ingestion.common.paths import MANIFESTS


def _path(dataset: int, id_file: int):
    MANIFESTS.mkdir(parents=True, exist_ok=True)
    return MANIFESTS / f"{dataset}_{id_file}.json"


def read(dataset: int, id_file: int) -> dict:
    p = _path(dataset, id_file)
    if p.exists():
        return json.loads(p.read_text(encoding="utf-8"))
    return {"dataset": dataset, "id_file": id_file, "steps": {}}


def mark(dataset: int, id_file: int, step: str, **info) -> dict:
    m = read(dataset, id_file)
    m["steps"][step] = {"at": datetime.now(timezone.utc).isoformat(), **info}
    _path(dataset, id_file).write_text(
        json.dumps(m, ensure_ascii=False, indent=2), encoding="utf-8")
    return m


def done(dataset: int, id_file: int, step: str) -> bool:
    return step in read(dataset, id_file).get("steps", {})