"""Пути проекта. Поиск корня по маркерам, а не по глубине вложенности."""
from __future__ import annotations

from pathlib import Path


def find_root(start: Path | None = None) -> Path:
    start = (start or Path(__file__)).resolve()
    for c in [start, *start.parents]:
        if (c / "pyproject.toml").exists():
            return c
    raise RuntimeError("Корень проекта не найден (нет pyproject.toml выше по дереву)")


ROOT = find_root()
DATA = ROOT / "data"
BULK = DATA / "raw" / "bulk"
PARQUET = DATA / "parquet"
MANIFESTS = DATA / "manifests"


def zip_path(dataset: int, id_file: int) -> Path:
    return BULK / str(dataset) / f"{id_file}.zip"


def parquet_dir(dataset: int, id_file: int) -> Path:
    return PARQUET / str(dataset) / str(id_file)