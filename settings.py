"""Единая конфигурация проекта. Все секреты — из .env в корне."""
from __future__ import annotations

from pathlib import Path
from urllib.parse import quote_plus

from pydantic import Field, computed_field
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # ── API открытых данных Москвы ──
    mos_api_key: str = ""
    mos_api_base_url: str = "https://apidata.mos.ru/v1"
    mos_dataset_id: int = 64018
    mos_page_size: int = 1000          # жёсткий потолок API, проверено
    mos_max_records: int = 10_000
    mos_sleep_between_pages: float = 1.0
    mos_request_timeout: int = 150

    # ── PostgreSQL ──
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "purchase_mos"
    postgres_user: str = "postgres"
    postgres_password: str = ""
    postgres_raw_schema: str = "raw"

    # ── Пути ──
    data_dir: Path = PROJECT_ROOT / "data"

    @computed_field
    @property
    def raw_path(self) -> Path:
        return self.data_dir / "raw"

    @computed_field
    @property
    def postgres_dsn(self) -> str:
        """DSN с URL-экранированием пароля (спецсимволы иначе ломают подключение)."""
        pwd = quote_plus(self.postgres_password)
        usr = quote_plus(self.postgres_user)
        return (
            f"postgresql://{usr}:{pwd}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    def rows_url(self, dataset_id: int | None = None) -> str:
        ds = dataset_id or self.mos_dataset_id
        return f"{self.mos_api_base_url}/datasets/{ds}/rows"

    def meta_url(self, dataset_id: int | None = None) -> str:
        ds = dataset_id or self.mos_dataset_id
        return f"{self.mos_api_base_url}/datasets/{ds}"

    def require_api_key(self) -> None:
        if not self.mos_api_key or self.mos_api_key in {"change_me", "your_key"}:
            raise ValueError(
                "MOS_API_KEY не задан. Укажите ключ в .env в корне проекта."
            )


settings = Settings()