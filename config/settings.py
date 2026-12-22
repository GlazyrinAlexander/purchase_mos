"""Единая точка доступа к конфигурации. Читает .env из корня проекта."""
from pathlib import Path
from pydantic_settings import BaseSettings, SettingsConfigDict

PROJECT_ROOT = Path(__file__).resolve().parents[1]


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=PROJECT_ROOT / ".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    # API
    mos_api_key: str = ""
    mos_api_base_url: str = "https://apidata.mos.ru/v1"
    mos_dataset_id: int = 64018
    mos_page_size: int = 1000
    mos_max_records: int = 10000
    mos_request_timeout: int = 60
    mos_sleep_between_pages: float = 1.0

    # PostgreSQL
    postgres_host: str = "localhost"
    postgres_port: int = 5432
    postgres_db: str = "purchase_mos"
    postgres_user: str = "postgres"
    postgres_password: str = ""
    postgres_raw_schema: str = "raw"
    postgres_analytics_schema: str = "analytics"

    # ClickHouse
    clickhouse_host: str = "localhost"
    clickhouse_http_port: int = 8123
    clickhouse_tcp_port: int = 9000
    clickhouse_db: str = "purchase_mos"
    clickhouse_user: str = "default"
    clickhouse_password: str = ""
    clickhouse_secure: bool = False

    # MinIO
    minio_endpoint: str = "localhost:9000"
    minio_access_key: str = ""
    minio_secret_key: str = ""
    minio_bucket_raw: str = "raw"
    minio_secure: bool = False

    # ML / прочее
    embedding_model: str = "intfloat/multilingual-e5-base"
    embedding_batch_size: int = 64
    hf_home: str = "./data/hf_cache"
    env: str = "dev"
    log_level: str = "INFO"
    data_dir: Path = PROJECT_ROOT / "data"

    @property
    def data_path(self) -> Path:
        p = Path(self.data_dir)
        return p if p.is_absolute() else PROJECT_ROOT / p

    @property
    def raw_path(self) -> Path:
        return self.data_path / "raw"

    @property
    def postgres_dsn(self) -> str:
        return (
            f"postgresql+psycopg2://{self.postgres_user}:{self.postgres_password}"
            f"@{self.postgres_host}:{self.postgres_port}/{self.postgres_db}"
        )

    def require_api_key(self) -> None:
        if not self.mos_api_key or self.mos_api_key == "your_api_key_here":
            raise RuntimeError(
                "MOS_API_KEY не задан. Заполните .env (см. .env.example)."
            )


settings = Settings()