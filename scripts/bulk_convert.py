"""CSV из bulk-ZIP -> Parquet по реестру config/datasets.py."""
import argparse
import json

from ingestion.bulk.convert import convert

ap = argparse.ArgumentParser()
ap.add_argument("--dataset", type=int, required=True)
ap.add_argument("--id-file", type=int, required=True)
ap.add_argument("--limit", type=int, default=0)
a = ap.parse_args()

print(json.dumps(convert(a.dataset, a.id_file, limit=a.limit),
                 ensure_ascii=False, indent=2))