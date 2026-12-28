"""Показать релизы паспорта и выбрать файл для загрузки."""
import argparse
import json

from ingestion.bulk import catalog

ap = argparse.ArgumentParser()
ap.add_argument("--passport", required=True)
ap.add_argument("--release-date", default=None, help="YYYYMMDD; по умолчанию последний")
ap.add_argument("--dates", type=int, default=0, help="показать N последних дат и выйти")
ap.add_argument("--no-probe", action="store_true", help="не запрашивать размеры")
a = ap.parse_args()

if a.dates:
    for d in catalog.available_dates(a.passport, a.dates):
        print(d)
else:
    print(json.dumps(catalog.choose(a.passport, a.release_date, probe=not a.no_probe),
                     ensure_ascii=False, indent=2))