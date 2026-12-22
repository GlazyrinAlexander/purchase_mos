#!/usr/bin/env python3
# -*- coding: utf-8 -*-

"""
check_64018_fixed.py

Исправленная версия проверок по датасету контрактов 64018.

Что исправлено:
1. Даты парсятся в date, а не сравниваются как строки.
2. В проверке размера партиции явно передаётся фильтр по дате.
3. Добавлена проверка джойнов:
   - 64018.SupplierId.global_id -> 3043
   - 64018.CustomerId.global_id -> 3042
4. Добавлена проверка Positions, включая попытку $expand=Positions.
5. Добавлена обработка nextLink, если API её поддерживает.
6. Добавлены таймауты и ретраи.

ВАЖНО:
- Замените BASE_URL на реальный базовый URL вашего API.
- Если у вас датасеты вызываются не как {BASE_URL}/64018,
  поправьте функцию dataset_url().
"""

from __future__ import annotations

import json
import os
import sys
import time
from collections import Counter
from datetime import datetime
from typing import Any, Dict, List, Optional, Tuple

import requests
from config.settings import settings
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry


# ============================================================
# НАСТРОЙКИ
# ============================================================
BASE, KEY = settings.mos_api_base_url, settings.mos_api_key
BASE_URL = os.getenv(
    BASE,
    )

HEADERS = {
    "Accept": "application/json",
}

DATASETS = {
    "contracts": "64018",
    "suppliers": "3043",
    "customers": "3042",
}

TIMEOUT = (10, 180)

# Если хотите пробовать получать точное количество через $count,
# запустите с переменной окружения TRY_ODATA_COUNT=1.
TRY_ODATA_COUNT = os.getenv("TRY_ODATA_COUNT", "0") == "1"


# ============================================================
# HTTP
# ============================================================

def build_session() -> requests.Session:
    session = requests.Session()

    retry = Retry(
        total=3,
        backoff_factor=2,
        status_forcelist=[429, 500, 502, 503, 504],
    )

    adapter = HTTPAdapter(max_retries=retry)
    session.mount("http://", adapter)
    session.mount("https://", adapter)

    return session


def dataset_url(dataset_key: str) -> str:
    """
    Если ваш API использует другой путь к датасету,
    поправьте эту функцию.
    """
    return f"{BASE_URL.rstrip('/')}/{DATASETS[dataset_key]}"


def api_get(
    session: requests.Session,
    url: str,
    params: Optional[Dict[str, Any]] = None,
) -> Tuple[requests.Response, float]:
    started = time.monotonic()
    resp = session.get(
        url,
        params=params,
        headers=HEADERS,
        timeout=TIMEOUT,
    )
    elapsed = time.monotonic() - started
    return resp, elapsed


def safe_json(resp: requests.Response) -> Any:
    try:
        return resp.json()
    except Exception:
        return {}


# ============================================================
# Разбор ответа
# ============================================================

def extract_records(payload: Any) -> List[Dict[str, Any]]:
    """
    Достаёт список записей из ответа.

    Поддерживает варианты:
    - [ {...}, {...} ]
    - {"value": [...]}
    - {"Value": [...]}
    - {"results": [...]}
    - одиночный объект
    """

    if payload is None:
        return []

    if isinstance(payload, list):
        return payload

    if isinstance(payload, dict):
        for key in ("value", "Value", "results", "Results"):
            value = payload.get(key)
            if isinstance(value, list):
                return value

        # Одиночная запись, например lookup по ключу.
        if any(k in payload for k in ("global_id", "Cells", "cells", "Id", "ID")):
            return [payload]

    return []


def get_next_link(payload: Any) -> Optional[str]:
    if not isinstance(payload, dict):
        return None

    for key in (
        "@odata.nextLink",
        "odata.nextLink",
        "nextLink",
        "NextLink",
    ):
        value = payload.get(key)
        if value:
            return str(value)

    return None


def get_cell(record: Dict[str, Any], field: str) -> Any:
    """
    Достаёт поле либо из Cells, либо из корня записи.
    """
    if not isinstance(record, dict):
        return None

    cells = record.get("Cells") or record.get("cells") or {}

    if isinstance(cells, dict) and field in cells:
        return cells[field]

    return record.get(field)


def get_global_id_from_ref(value: Any) -> Optional[Any]:
    """
    Достаёт id из ссылки вида:
    {"global_id": 2612800801}
    """
    if value is None:
        return None

    if isinstance(value, dict):
        for key in ("global_id", "Id", "ID", "id"):
            if key in value:
                return value[key]
        return None

    return value


def parse_date_ru(value: Any):
    """
    Парсит дату вида 31.12.2023.
    """
    if not value or not isinstance(value, str):
        return None

    try:
        return datetime.strptime(value.strip(), "%d.%m.%Y").date()
    except ValueError:
        return None


def is_filled(value: Any) -> bool:
    return value not in (None, "", [], {})


def truncate(text: Any, limit: int = 900) -> str:
    s = text if isinstance(text, str) else json.dumps(text, ensure_ascii=False, default=str)
    if len(s) <= limit:
        return s
    return s[:limit] + " ..."


# ============================================================
# Универсальная выборка
# ============================================================

def fetch_records(
    session: requests.Session,
    dataset_key: str,
    params: Optional[Dict[str, Any]] = None,
    max_pages: int = 1,
) -> Tuple[List[Dict[str, Any]], Optional[requests.Response], float, Any]:
    url = dataset_url(dataset_key)
    req_params = dict(params or {})

    records: List[Dict[str, Any]] = []
    last_resp = None
    last_elapsed = 0.0
    last_payload = None

    for _ in range(max_pages):
        resp, elapsed = api_get(session, url, req_params)
        last_resp = resp
        last_elapsed = elapsed

        if resp.status_code != 200:
            print(f"   HTTP {resp.status_code}, {elapsed:.2f}s")
            print(f"   URL: {resp.url}")
            print(f"   Body: {truncate(resp.text)}")
            break

        payload = safe_json(resp)
        last_payload = payload

        batch = extract_records(payload)
        records.extend(batch)

        next_link = get_next_link(payload)
        if not next_link:
            break

        if next_link.startswith("http"):
            url = next_link
        else:
            url = f"{BASE_URL.rstrip('/')}/{next_link.lstrip('/')}"

        req_params = None
        time.sleep(0.5)

    return records, last_resp, last_elapsed, last_payload


# ============================================================
# Попытка получить точное количество записей, если API умеет
# ============================================================

def try_get_total_count(
    session: requests.Session,
    date_str: str,
) -> Tuple[Optional[int], Optional[str]]:
    """
    Пытается получить точное количество записей через $count / $inlinecount.

    Это необязательная проверка. Если API не поддерживает count,
    функция вернёт None.
    """

    url = dataset_url("contracts")
    base_filter = f"ConclusionDate eq '{date_str}'"

    attempts = [
        {
            "$filter": base_filter,
            "$top": 1,
            "$count": "true",
        },
        {
            "$filter": base_filter,
            "$top": 1,
            "$inlinecount": "allpages",
        },
    ]

    for params in attempts:
        resp, _ = api_get(session, url, params)

        if resp.status_code != 200:
            continue

        payload = safe_json(resp)

        if not isinstance(payload, dict):
            continue

        for key in (
            "@odata.count",
            "odata.count",
            "count",
            "Count",
            "total",
            "Total",
        ):
            if key in payload:
                try:
                    return int(payload[key]), key
                except Exception:
                    pass

    return None, None


# ============================================================
# A. Проверка фильтра по дате
# ============================================================

def check_date_filter(
    session: requests.Session,
    date_str: str,
    top: int = 10,
) -> None:
    params = {
        "$filter": f"ConclusionDate eq '{date_str}'",
        "$top": top,
    }

    records, resp, elapsed, _ = fetch_records(
        session,
        "contracts",
        params=params,
        max_pages=1,
    )

    status = resp.status_code if resp is not None else "ERR"
    first_id = get_cell(records[0], "global_id") if records else None

    unique_dates = {
        get_cell(r, "ConclusionDate")
        for r in records
        if get_cell(r, "ConclusionDate")
    }

    filter_ok = bool(records) and unique_dates.issubset({date_str})

    print(f"ConclusionDate eq '{date_str}' top={top}")
    print(f"   HTTP={status}, {elapsed:.2f}s, rows={len(records)}, first={first_id}")
    print(f"   уникальные даты в ответе: {sorted(unique_dates)}")

    if filter_ok:
        print("   ✅ ФИЛЬТР РАБОТАЕТ")
    else:
        print("   ❌ ФИЛЬТР НЕ ПОДТВЕРЖДЁН")

    print()


# ============================================================
# B. Проверка джойнов
# ============================================================

def find_entity_by_id(
    session: requests.Session,
    dataset_key: str,
    entity_id: Any,
) -> Tuple[Optional[Dict[str, Any]], List[Dict[str, Any]]]:
    """
    Пытается найти запись в справочнике по ID.

    Пробует:
    1. key lookup: {dataset}(id)
    2. $filter=global_id eq id
    3. $filter=Id eq id
    4. $filter=ID eq id
    """

    attempts: List[Dict[str, Any]] = []

    if entity_id is None:
        return None, attempts

    # 1. Key lookup
    key_url = f"{dataset_url(dataset_key)}({entity_id})"
    resp, elapsed = api_get(session, key_url)

    attempts.append({
        "method": "key",
        "url": key_url,
        "status": resp.status_code,
        "elapsed": round(elapsed, 2),
    })

    if resp.status_code == 200:
        records = extract_records(safe_json(resp))
        if records:
            return {
                "method": "key",
                "url": key_url,
                "record": records[0],
            }, attempts

    # 2. Filter lookup
    for field in ("global_id", "Id", "ID"):
        params = {
            "$filter": f"{field} eq {entity_id}",
            "$top": 1,
        }

        resp, elapsed = api_get(session, dataset_url(dataset_key), params)

        attempts.append({
            "method": "filter",
            "filter": params["$filter"],
            "status": resp.status_code,
            "elapsed": round(elapsed, 2),
        })

        if resp.status_code == 200:
            records = extract_records(safe_json(resp))
            if records:
                return {
                    "method": "filter",
                    "filter": params["$filter"],
                    "record": records[0],
                }, attempts

        time.sleep(0.3)

    return None, attempts


def check_joins(session: requests.Session, top: int = 3) -> None:
    print("=" * 70)
    print("B. КРИТИЧНО: join 64018.SupplierId -> 3043, CustomerId -> 3042")
    print("=" * 70)

    params = {"$top": top}

    records, resp, elapsed, _ = fetch_records(
        session,
        "contracts",
        params=params,
        max_pages=1,
    )

    if resp is not None:
        print(f"Получено контрактов: {len(records)}, HTTP={resp.status_code}, {elapsed:.2f}s")
    else:
        print("Не удалось получить контракты.")
        print()
        return

    if not records:
        print("Нет записей для проверки джойнов.")
        print()
        return

    for rec in records[:top]:
        contract_id = get_cell(rec, "global_id")
        supplier_id = get_global_id_from_ref(get_cell(rec, "SupplierId"))
        customer_id = get_global_id_from_ref(get_cell(rec, "CustomerId"))

        print()
        print(f"contract global_id={contract_id}")
        print(f"   supplier_id={supplier_id}")
        print(f"   customer_id={customer_id}")

        supplier_found, supplier_attempts = find_entity_by_id(
            session,
            "suppliers",
            supplier_id,
        )

        customer_found, customer_attempts = find_entity_by_id(
            session,
            "customers",
            customer_id,
        )

        if supplier_found:
            print(f"   ✅ Поставщик найден: {supplier_found['method']}")
            print(f"   supplier record: {truncate(supplier_found['record'])}")
        else:
            print("   ❌ Поставщик не найден.")
            for attempt in supplier_attempts:
                print(f"      attempt: {attempt}")

        if customer_found:
            print(f"   ✅ Заказчик найден: {customer_found['method']}")
            print(f"   customer record: {truncate(customer_found['record'])}")
        else:
            print("   ❌ Заказчик не найден.")
            for attempt in customer_attempts:
                print(f"      attempt: {attempt}")

        time.sleep(0.5)

    print()


# ============================================================
# C. Профиль контрактов
# ============================================================

def profile_contracts(session: requests.Session, top: int = 1000) -> None:
    print("=" * 70)
    print("C. Профиль: Law, Status, диапазон дат, заполненность полей")
    print("=" * 70)

    params = {"$top": top}

    records, resp, elapsed, _ = fetch_records(
        session,
        "contracts",
        params=params,
        max_pages=1,
    )

    if resp is not None:
        print(f"проекция {top} записей: HTTP={resp.status_code}, {elapsed:.2f}s, rows={len(records)}")
    else:
        print("Не удалось получить данные для профиля.")
        print()
        return

    if not records:
        print("Нет записей для профилирования.")
        print()
        return

    law_counter = Counter()
    status_counter = Counter()
    conclusion_dates = []

    fields_to_check = [
        "RegNumberEIS",
        "ExecutionStartDate",
        "ExecutionEndDate",
        "DurationStartDate",
        "DurationEndDate",
        "Cost",
    ]

    fill_counter = Counter()

    for rec in records:
        law = get_cell(rec, "Law")
        status = get_cell(rec, "Status")
        conclusion_date_raw = get_cell(rec, "ConclusionDate")

        if law:
            law_counter[str(law)] += 1

        if status:
            status_counter[str(status)] += 1

        conclusion_date = parse_date_ru(conclusion_date_raw)
        if conclusion_date:
            conclusion_dates.append(conclusion_date)

        for field in fields_to_check:
            if is_filled(get_cell(rec, field)):
                fill_counter[field] += 1

    print()
    print(f"   Law: {dict(law_counter)}")
    print(f"   Status: {dict(status_counter)}")

    if conclusion_dates:
        print(
            "   ConclusionDate: "
            f"min={min(conclusion_dates).strftime('%d.%m.%Y')} "
            f"max={max(conclusion_dates).strftime('%d.%m.%Y')} "
            f"(как date, не как строки)"
        )
    else:
        print("   ConclusionDate: нет распарсенных дат")

    print()

    for field in fields_to_check:
        print(f"   {field:<25} заполнено {fill_counter[field]}/{len(records)}")

    print()


# ============================================================
# D. Positions
# ============================================================

def check_positions(session: requests.Session) -> None:
    print("=" * 70)
    print("D. Проверка Positions")
    print("=" * 70)

    # Без expand
    params = {"$top": 2}

    records, resp, elapsed, _ = fetch_records(
        session,
        "contracts",
        params=params,
        max_pages=1,
    )

    print("Без $expand=Positions")
    if resp is not None:
        print(f"   HTTP={resp.status_code}, {elapsed:.2f}s, rows={len(records)}")
        print(f"   sample: {truncate(records[:2])}")
    else:
        print("   запрос не выполнен")

    print()

    # С expand
    params_expand = {
        "$top": 2,
        "$expand": "Positions",
    }

    records_expand, resp_expand, elapsed_expand, _ = fetch_records(
        session,
        "contracts",
        params=params_expand,
        max_pages=1,
    )

    print("С $expand=Positions")
    if resp_expand is not None:
        print(f"   HTTP={resp_expand.status_code}, {elapsed_expand:.2f}s, rows={len(records_expand)}")

        if resp_expand.status_code == 200:
            print(f"   sample: {truncate(records_expand[:2])}")
        else:
            print("   Возможно, $expand=Positions не поддерживается или требует другого синтаксиса.")
    else:
        print("   запрос не выполнен")

    print()


# ============================================================
# E. Оценка размера партиции за день
# ============================================================

def check_partition_size(
    session: requests.Session,
    date_str: str,
    top: int = 1000,
) -> None:
    params = {
        "$filter": f"ConclusionDate eq '{date_str}'",
        "$top": top,
    }

    records, resp, elapsed, payload = fetch_records(
        session,
        "contracts",
        params=params,
        max_pages=1,
    )

    status = resp.status_code if resp is not None else "ERR"

    print(f"$top={top} за '{date_str}'")
    print(f"   HTTP={status}, {elapsed:.2f}s, получено={len(records)}")

    if TRY_ODATA_COUNT:
        total_count, count_field = try_get_total_count(session, date_str)
        if total_count is not None:
            print(f"   точное количество через {count_field}: {total_count}")
        else:
            print("   точное количество через $count получить не удалось")

    if len(records) == top:
        print("   ⚠️ получено ровно запрошенный топ. Возможны страницы дальше.")
        print("   Нужно проверить $skip / nextLink или точный count.")
    elif len(records) < top:
        print("   ✅ получено меньше топа. Скорее всего, день влезает в одну страницу.")
    else:
        print("   ⚠️ нестандартный случай: получено больше запрошенного топа.")

    next_link = get_next_link(payload)
    if next_link:
        print(f"   есть nextLink: {next_link}")
    else:
        print("   nextLink не найден")

    print()


# ============================================================
# MAIN
# ============================================================

def main() -> None:
    if BASE_URL == "REPLACE_ME":
        print("Укажите BASE_URL через переменную окружения MOS_ODATA_BASE_URL")
        print("или прямо в скрипте.")
        sys.exit(1)

    session = build_session()

    print("=" * 70)
    print("A. КРИТИЧНО: фильтр по точной дате")
    print("=" * 70)

    for date_str in (
        "15.03.2021",
        "01.06.2022",
        "28.08.2023",
    ):
        check_date_filter(session, date_str, top=10)
        time.sleep(1)

    check_joins(session, top=3)

    profile_contracts(session, top=1000)

    check_positions(session)

    print("=" * 70)
    print("E. Сколько записей на один день")
    print("=" * 70)

    for date_str in (
        "15.03.2021",
        "28.08.2023",
    ):
        check_partition_size(session, date_str, top=1000)
        time.sleep(1)


if __name__ == "__main__":
    main()