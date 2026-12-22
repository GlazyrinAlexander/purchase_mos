"""Проверка пагинации API: работает ли $skip?"""
import sys
from pathlib import Path

# Добавляем корень проекта в путь поиска модулей
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import requests
from config.settings import settings

settings.require_api_key()

url = f"{settings.mos_api_base_url}/datasets/{settings.mos_dataset_id}/rows"

print("Загружаем страницу 1 (skip=0, top=10)...")
p1 = requests.get(url, params={
    "api_key": settings.mos_api_key,
    "$top": 10,
    "$skip": 0
}).json()

print("Загружаем страницу 2 (skip=10, top=10)...")
p2 = requests.get(url, params={
    "api_key": settings.mos_api_key,
    "$top": 10,
    "$skip": 10
}).json()

ids1 = {r.get("global_id") for r in p1}
ids2 = {r.get("global_id") for r in p2}

print(f"\nРезультат:")
print(f"  Уникальных ID в p1: {len(ids1)}")
print(f"  Уникальных ID в p2: {len(ids2)}")
print(f"  Пересечение ID: {len(ids1 & ids2)}")

if len(ids1 & ids2) == 0:
    print("\n✅ Пагинация работает! Можно грузить постранично.")
else:
    print("\n❌ Пагинация НЕ работает: $skip игнорируется.")
    print("   Нужен другой механизм загрузки.")