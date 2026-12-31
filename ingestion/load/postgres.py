"""Загрузка набора из Parquet в raw. Оркестрация поверх ingestion.common.pg."""
from __future__ import annotations

from config.datasets import spec
from ingestion.common.manifest import mark
from ingestion.common.paths import parquet_dir
from ingestion.common.pg import load_parquet


def load_dataset(dataset: int, id_file: int, mode: str = "replace",
                 recreate: bool = False, batch: int = 20_000) -> list[dict]:
    """Грузит основную таблицу набора и, если есть, вложенную (позиции)."""
    s = spec(dataset)
    d = parquet_dir(dataset, id_file)

    targets = [(s["slug"], s["table"])]
    nested = s.get("nested")
    if nested:
        targets.append((nested["slug"], nested["table"]))

    idx_map = s.get("indexes", {})

    results = []
    for slug, table in targets:
        results.append(
            load_parquet(d / f"{slug}.parquet", table,
                         mode=mode, recreate=recreate, batch=batch,
                         indexes=idx_map.get(slug))
        )

    mark(dataset, id_file, "load",
         tables=[r["table"] for r in results],
         rows={r["table"]: r["rows"] for r in results})
    return results