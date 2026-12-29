"""CLI: Parquet -> PostgreSQL raw."""
import argparse
import json

from ingestion.load.postgres import load_dataset

ap = argparse.ArgumentParser()
ap.add_argument("--dataset", type=int, required=True)
ap.add_argument("--id-file", type=int, required=True)
ap.add_argument("--mode", choices=["replace", "append"], default="replace")
ap.add_argument("--recreate", action="store_true")
a = ap.parse_args()

for r in load_dataset(a.dataset, a.id_file, mode=a.mode, recreate=a.recreate):
    print(json.dumps(r, ensure_ascii=False))