"""Скачать bulk-ZIP и/или показать структуру CSV."""
import argparse
import json

from ingestion.bulk import download

ap = argparse.ArgumentParser()
ap.add_argument("--dataset", type=int, required=True)
ap.add_argument("--id-file", type=int, required=True)
ap.add_argument("--inspect-only", action="store_true")
ap.add_argument("--force", action="store_true")
a = ap.parse_args()

if not a.inspect_only:
    p = download.fetch(a.dataset, a.id_file, force=a.force)
    print(f"ZIP: {p} ({p.stat().st_size / 1048576:.1f} МБ)")
print(json.dumps(download.inspect(a.dataset, a.id_file), ensure_ascii=False, indent=2, default=str))