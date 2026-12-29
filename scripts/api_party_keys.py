"""Ключи сторон из API: smoke / run / compact / load."""
import argparse
import json

from ingestion.api import party_keys
from ingestion.common.paths import ROOT

ap = argparse.ArgumentParser()
ap.add_argument("--recreate", action="store_true")
ap.add_argument("--dataset", type=int, default=64018)
ap.add_argument("--id-file", type=int, required=True)
ap.add_argument("--plan", default=None)
ap.add_argument("--smoke", action="store_true")
ap.add_argument("--compact", action="store_true")
ap.add_argument("--load", action="store_true")
ap.add_argument("--workers", type=int, default=1)
ap.add_argument("--sleep", type=float, default=1.0)
ap.add_argument("--limit-dates", type=int, default=0)
a = ap.parse_args()

plan = a.plan or str(ROOT / "data" / "reports" /
                     f"partition_plan_{a.dataset}_{a.id_file}.csv")

if a.smoke:
    print(json.dumps(party_keys.smoke(a.dataset, a.id_file, plan),
                     ensure_ascii=False, indent=2))
elif a.compact:
    print(json.dumps(party_keys.compact(a.dataset, a.id_file),
                     ensure_ascii=False, indent=2))
elif a.load:
    from ingestion.common.pg import load_parquet
    from ingestion.common.paths import PARQUET
    p = PARQUET / str(a.dataset) / str(a.id_file) / "party_keys.parquet"
    print(json.dumps(load_parquet(p, "contract_party_keys", recreate=a.recreate),
                     ensure_ascii=False))
else:
    print(json.dumps(party_keys.run(a.dataset, a.id_file, plan,
                                    workers=a.workers, sleep_s=a.sleep,
                                    limit_dates=a.limit_dates),
                     ensure_ascii=False, indent=2))