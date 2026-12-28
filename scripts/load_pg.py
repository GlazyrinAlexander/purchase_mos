"""Parquet -> PostgreSQL raw."""
import argparse
import json
from pathlib import Path

from config.datasets import spec
from ingestion.common.manifest import mark
from ingestion.common.paths import parquet_dir
from ingestion.common.pg import load_parquet

ap = argparse.ArgumentParser()
ap.add_argument("--dataset", type=int, required=True)
ap.add_argument("--id-file", type=int, required=True)
ap.add_argument("--mode", choices=["replace", "append"], default="replace")
ap.add_argument("--recreate", action="store_true")
a = ap.parse_args()

s = spec(a.dataset)
d = parquet_dir(a.dataset, a.id_file)
targets = [(s["slug"], s["table"])]
if s.get("nested"):
    targets.append((s["nested"]["slug"], s["nested"]["table"]))

out = []
for slug, table in targets:
    r = load_parquet(d / f"{slug}.parquet", table, mode=a.mode, recreate=a.recreate)
    out.append(r)
    print(json.dumps(r, ensure_ascii=False))
mark(a.dataset, a.id_file, "load", tables=[r["table"] for r in out])