from __future__ import annotations

from datetime import datetime

from pydantic import Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    gql_url: str = Field(default="https://ows.goszakup.gov.kz/v3/graphql", alias="GQL_URL")
    gql_token: str = Field(alias="GOSZAKUP_TOKEN")
    pg_dsn: str = Field(alias="PG_DSN")
    log_level: str = Field(default="INFO", alias="LOG_LEVEL")

    http_max_connections: int = Field(default=256, alias="HTTP_MAX_CONNECTIONS")
    http_max_keepalive_connections: int = Field(default=128, alias="HTTP_MAX_KEEPALIVE_CONNECTIONS")
    http2: bool = Field(default=True, alias="HTTP2")
    http_timeout: float | None = Field(default=None, alias="HTTP_TIMEOUT")

    discovery_workers: int = Field(default=8, alias="DISCOVERY_WORKERS")
    refresh_workers: int = Field(default=24, alias="REFRESH_WORKERS")
    retry_count: int = Field(default=8, alias="RETRY_COUNT")
    
    # GraphQL Concurrency (Adaptive)
    gql_min_concurrency: int = Field(default=2, alias="GQL_MIN_CONCURRENCY")
    gql_max_concurrency: int = Field(default=64, alias="GQL_MAX_CONCURRENCY")
    gql_initial_concurrency: int = Field(default=16, alias="GQL_INITIAL_CONCURRENCY")
    gql_heavy_initial_concurrency: int = Field(default=4, alias="GQL_HEAVY_INITIAL_CONCURRENCY")
    gql_backoff_factor: float = Field(default=0.5, alias="GQL_BACKOFF_FACTOR")

    buy_update_overlap_days: int = Field(default=60, alias="BUY_UPDATE_OVERLAP_DAYS")
    lots_update_overlap_days: int = Field(default=60, alias="LOTS_UPDATE_OVERLAP_DAYS")
    plans_update_overlap_days: int = Field(default=60, alias="PLANS_UPDATE_OVERLAP_DAYS")

    bootstrap_from: datetime = Field(default="2016-01-01T00:00:00+00:00", alias="BOOTSTRAP_FROM")
    bootstrap_slice_days: int = Field(default=7, alias="BOOTSTRAP_SLICE_DAYS")

    @field_validator("gql_url")
    @classmethod
    def normalize_gql_url(cls, v: str) -> str:
        return v.rstrip("/")

    @field_validator("bootstrap_slice_days")
    @classmethod
    def validate_bootstrap_slice_days(cls, v: int) -> int:
        if v < 1:
            raise ValueError("BOOTSTRAP_SLICE_DAYS must be >= 1")
        if v > 31:
            raise ValueError("BOOTSTRAP_SLICE_DAYS must be <= 31")
        return v


settings = Settings()