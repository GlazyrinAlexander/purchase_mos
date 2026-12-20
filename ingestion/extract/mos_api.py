"""Загрузка контрактов с data.mos.ru в Parquet с защитой от сбоев."""
import sys
from pathlib import Path
sys.path.insert(0, str(Path(__file__).resolve().parents[2]))

import requests
import pandas as pd
import time
from datetime import datetime
from tqdm import tqdm
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry
from config.settings import settings

settings.require_api_key()

def get_robust_session():
    """Создаёт сессию с автоматическими повторными попытками при сбоях."""
    session = requests.Session()
    retry_strategy = Retry(
        total=3,  # 3 попытки
        backoff_factor=2,  # пауза между попытками: 2с, 4с, 8с
        status_forcelist=[429, 500, 502, 503, 504],  # коды ошибок, при которых нужно повторять
    )
    adapter = HTTPAdapter(max_retries=retry_strategy)
    session.mount("https://", adapter)
    session.mount("http://", adapter)
    return session

def load_all_contracts():
    url = f"{settings.mos_api_base_url}/datasets/{settings.mos_dataset_id}/rows"
    all_records = []
    offset = 0
    page_size = settings.mos_page_size
    max_records = settings.mos_max_records
    
    session = get_robust_session()
    print(f"🚀 Начинаем загрузку до {max_records} записей...")
    
    with tqdm(total=max_records, desc="Загрузка", unit="записей") as pbar:
        while offset < max_records:
            try:
                # Увеличили таймаут до 60 секунд
                response = session.get(url, params={
                    "api_key": settings.mos_api_key,
                    "$top": page_size,
                    "$skip": offset
                }, timeout=60)
                
                response.raise_for_status() # Вызовет ошибку, если статус не 2xx
                
                page_data = response.json()
                if not page_data:
                    print("\n⚠️ Пустая страница, завершаем загрузку.")
                    break
                    
                all_records.extend(page_data)
                offset += page_size
                pbar.update(len(page_data))
                
                # Вежливая пауза, чтобы API не блокировал нас (берём из .env, по умолчанию 1.0 сек)
                time.sleep(settings.mos_sleep_between_pages)
                
            except requests.exceptions.RequestException as e:
                print(f"\n❌ Ошибка при offset={offset}: {e}")
                print("Ждём 5 секунд и пробуем эту же страницу снова...")
                time.sleep(5)
                # Мы НЕ увеличиваем offset, чтобы при следующей итерации запросить ту же страницу
                
    print(f"\n✅ Загружено всего записей: {len(all_records)}")
    return pd.DataFrame(all_records)

def save_to_parquet(df: pd.DataFrame):
    settings.raw_path.mkdir(parents=True, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    filepath = settings.raw_path / f"mos_contracts_{timestamp}.parquet"
    
    print(f"💾 Сохраняем в {filepath}...")
    df.to_parquet(filepath, engine="pyarrow", compression="snappy")
    
    size_mb = filepath.stat().st_size / (1024 * 1024)
    print(f"✅ Готово! Размер: {size_mb:.2f} МБ, строк: {len(df)}, колонок: {len(df.columns)}")
    return filepath

if __name__ == "__main__":
    df = load_all_contracts()
    if not df.empty:
        save_to_parquet(df)