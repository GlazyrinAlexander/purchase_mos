"""Реестр наборов: состав колонок, типы, целевые таблицы. Источник истины для конвертации."""
from __future__ import annotations

# Типы: text | int64 | int32 | date | money | qty | bool_ru
DATASETS: dict[int, dict] = {
    64018: {
        "passport": "meta_64018 контракты.csv",
        "slug": "contracts",
        "indexes": {
            "contracts": [
                "create unique index if not exists ix_raw_contracts_id "
                "on raw.contracts (contract_id)",
                "create index if not exists ix_raw_contracts_date "
                "on raw.contracts (conclusion_date)",
            ],
            "contract_positions": [
                "create index if not exists ix_raw_pos_contract "
                "on raw.contract_positions (contract_id)",
                "create index if not exists ix_raw_pos_kpgz "
                "on raw.contract_positions (kpgz_code)",
            ],
        },
        "kind": "fact_nested",
        "header_rows": 2,
        "table": "contracts",
        "columns": {
            "global_id":                            ("contract_id", "int64"),
            "Law":                                  ("law", "text"),
            "Contract/agreement number":            ("contract_number", "text"),
            "Conclusion date":                      ("conclusion_date", "date"),
            "Execution start date":                 ("execution_start_date", "date"),
            "Execution end date":                   ("execution_end_date", "date"),
            "Duration start date":                  ("duration_start_date", "date"),
            "Duration end date":                    ("duration_end_date", "date"),
            "Customer id":                          ("customer_ref_raw", "text"),
            "Supplier id":                          ("supplier_ref_raw", "text"),
            "Contract/agreement subject":           ("subject", "text"),
            "EIS registry number":                  ("reg_number_eis", "text"),
            "Contract/agreement price in rubles":   ("cost", "money"),
            "Contract/agreement status":            ("status", "text"),   # ← ИСПРАВЛЕНО: было потеряно
            "indexes": [
            "create unique index if not exists ux_contracts_id "
            "on raw.contracts (contract_id)",
            "create index if not exists ix_contracts_conclusion_date "
            "on raw.contracts (conclusion_date)",
            ],
        },
        "nested": {
            "source_column": "Contract positions",
            "table": "contract_positions",
            "slug": "contract_positions",
            "columns": {
                "PositionId":        ("position_id", "int64"),
                "KPGZcode":          ("kpgz_code", "text"),
                "KPGZname":          ("kpgz_name", "text"),
                "Quantity":          ("quantity", "qty"),
                "UnitOfMeasurement": ("unit_of_measurement", "text"),
                "Sum":               ("position_sum", "money"),
            },
        },
    },
    3043: {
        "passport": "meta_3043 поставщики.csv",
        "slug": "suppliers",
        "indexes": {"suppliers": [
            "create unique index if not exists ix_raw_suppliers_id "
            "on raw.suppliers (supplier_id)",
            "create index if not exists ix_raw_suppliers_inn "
            "on raw.suppliers (inn)",
        ]},
        "kind": "dimension",
        "header_rows": 2,
        "table": "suppliers",
        "columns": {
            "global_id":                 ("supplier_id", "int64"),
            "ID":                        ("mos_id", "int64"),
            "Name":                      ("supplier_name", "text"),
            "Address":                   ("legal_address", "text"),
            "OKOPF code":                ("okopf_code", "text"),
            "INN":                       ("inn", "text"),
            "KPP":                       ("kpp", "text"),
            "OGRN (OGRNIP)":             ("ogrn", "text"),
            "Subject of small business": ("is_small_business", "bool_ru"),
            "Public phone":              ("phones_raw", "text"),
            "E-mail":                    ("emails_raw", "text"),
        },
    },
    3042: {
        "passport": "meta_3042 заказчики.csv",
        "slug": "customers",
        "indexes": {"customers": [
            "create unique index if not exists ix_raw_customers_id "
            "on raw.customers (customer_id)",
        ]},
        "kind": "dimension",
        "header_rows": 2,
        "table": "customers",
        "columns": {
            "global_id":                   ("customer_id", "int64"),
            "ID":                          ("mos_id", "int64"),
            "Customer name":               ("customer_name", "text"),
            "The main disposer of budget": ("grbs", "text"),
            "Address":                     ("legal_address", "text"),
            "OKOPF code":                  ("okopf_code", "text"),
            "INN":                         ("inn", "text"),
            "KPP":                         ("kpp", "text"),
            "OGRN":                        ("ogrn", "text"),
            "Public phone":                ("phones_raw", "text"),
            "E-mail":                      ("emails_raw", "text"),
        },
    },
    2586: {
        "passport": "meta_2586 КГПЗ Классификатор предметов государственного заказа.csv",
        "slug": "kpgz",
        "indexes": {"kpgz": [
            "create unique index if not exists ix_raw_kpgz_code "
            "on raw.kpgz (kpgzcode)",
        ]},
        "kind": "dimension",
        "header_rows": 2,
        "table": "kpgz",
        # ВНИМАНИЕ: состав колонок неизвестен. Заполнить после инспекции:
        #   uv run python scripts/bulk_fetch.py --dataset 2586 --id-file 47424523 --inspect-only
        "columns": None,
    },
}


def spec(dataset: int) -> dict:
    if dataset not in DATASETS:
        raise KeyError(f"Набор {dataset} не описан в config/datasets.py")
    s = DATASETS[dataset]
    if not s.get("columns"):
        raise ValueError(
            f"Для набора {dataset} не заполнены columns. "
            f"Сначала выполните инспекцию CSV и внесите маппинг в config/datasets.py."
        )
    return s