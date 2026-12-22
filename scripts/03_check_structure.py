"""Получение структуры полей Cells с диагностикой ответа."""
import sys
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import requests
import json
from config.settings import settings

settings.require_api_key()

url = f"{settings.mos_api_base_url}/datasets/{settings.mos_dataset_id}/rows"
print(f"Запрос: {url}")
print(f"Параметры: api_key=***, $top=1")

response = requests.get(url, params={
    "api_key": settings.mos_api_key,
    "$top": 1
})

print(f"\nСтатус ответа: {response.status_code}")
print(f"Content-Type: {response.headers.get('Content-Type')}")
print(f"Длина ответа: {len(response.content)} байт")

# Показываем первые 500 символов тела ответа
body_preview = response.text[:500]
print(f"\nТело ответа (первые 500 символов):\n{body_preview}")

# Пытаемся распарсить
if response.status_code != 200:
    print(f"\n❌ API вернул код {response.status_code}")
    sys.exit(1)

try:
    records = response.json()
except Exception as e:
    print(f"\n❌ Не удалось распарсить JSON: {e}")
    sys.exit(1)

if not records:
    print("\n❌ Пустой список записей")
    sys.exit(1)

# Выводим структуру
cells = records[0].get("Cells", {})
print("\nПоля внутри Cells:\n")
for key, value in cells.items():
    value_preview = json.dumps(value, ensure_ascii=False)[:120]
    print(f"  - {key}: {type(value).__name__} = {value_preview}")

print(f"\nВсего полей: {len(cells)}")