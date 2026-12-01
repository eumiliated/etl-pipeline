"""Configuration management for Wikimedia ETL pipeline."""
from __future__ import annotations

import os
from pathlib import Path
from typing import Any

import yaml
from pydantic import BaseModel, Field, field_validator
from pydantic_settings import BaseSettings, SettingsConfigDict


class WikimediaEndpointConfig(BaseModel):
    """Configuration for a single Wikimedia API endpoint."""
    enabled: bool = True
    projects: list[str] = Field(default_factory=list)
    articles: list[str] = Field(default_factory=list)
    lookback_days: int = 7


class WikimediaConfig(BaseModel):
    """Wikimedia API configuration."""
    base_url: str = "https://wikimedia.org/api/rest_v1"
    user_agent: str = "wikimedia-etl/0.1.0"
    rate_limit_per_sec: int = 100
    timeout_sec: int = 30
    max_retries: int = 3
    backoff_factor: float = 1.5
    endpoints: dict[str, WikimediaEndpointConfig] = Field(default_factory=dict)


class BigQueryTableSchema(BaseModel):
    """BigQuery table schema field."""
    name: str
    type: str
    mode: str = "NULLABLE"
    description: str | None = None


class BigQueryTableConfig(BaseModel):
    """BigQuery table configuration."""
    table_id: str
    partition_field: str | None = None
    cluster_fields: list[str] = Field(default_factory=list)
    description: str = ""
    schema: list[BigQueryTableSchema] = Field(default_factory=list)


class BigQueryConfig(BaseModel):
    """BigQuery configuration."""
    project_id: str
    dataset_id: str
    location: str = "US"
    tables: dict[str, BigQueryTableConfig] = Field(default_factory=dict)


class PipelineConfig(BaseModel):
    """Pipeline orchestration configuration."""
    schedule: str = "0 6 * * *"
    catchup: bool = False
    max_active_runs: int = 1
    default_args: dict[str, Any] = Field(default_factory=dict)


class LoggingConfig(BaseModel):
    """Logging configuration."""
    level: str = "INFO"
    format: str = "json"
    add_timestamp: bool = True
    add_log_level: bool = True


class Config(BaseModel):
    """Root configuration."""
    wikimedia: WikimediaConfig = Field(default_factory=WikimediaConfig)
    bigquery: BigQueryConfig | None = None
    pipeline: PipelineConfig = Field(default_factory=PipelineConfig)
    logging: LoggingConfig = Field(default_factory=LoggingConfig)


class Settings(BaseSettings):
    """Environment-specific settings (secrets, overrides)."""
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
        env_nested_delimiter="__",
    )

    # BigQuery credentials (can also use ADC)
    gcp_project_id: str | None = None
    gcp_credentials_path: str | None = None
    bigquery_dataset_id: str | None = None

    # Wikimedia API (optional: registered app credentials for higher limits)
    wikimedia_app_name: str | None = None
    wikimedia_app_email: str | None = None

    # Logging
    log_level: str = "INFO"


def load_config(config_path: str | Path | None = None) -> Config:
    """Load configuration from YAML file with environment overrides."""
    settings = Settings()

    # Default config path
    if config_path is None:
        config_path = Path(__file__).parents[2] / "config.yaml"

    with open(config_path) as f:
        raw_config = yaml.safe_load(f)

    # Apply environment overrides
    if settings.gcp_project_id and raw_config.get("bigquery"):
        raw_config["bigquery"]["project_id"] = settings.gcp_project_id
    if settings.bigquery_dataset_id and raw_config.get("bigquery"):
        raw_config["bigquery"]["dataset_id"] = settings.bigquery_dataset_id
    if settings.wikimedia_app_name and settings.wikimedia_app_email:
        raw_config.setdefault("wikimedia", {})["user_agent"] = (
            f"{settings.wikimedia_app_name}/0.1.0 ({settings.wikimedia_app_email})"
        )
    if settings.log_level:
        raw_config.setdefault("logging", {})["level"] = settings.log_level

    return Config(**raw_config)


# Global config instance (lazy-loaded)
_config: Config | None = None


def get_config() -> Config:
    """Get global configuration instance."""
    global _config
    if _config is None:
        _config = load_config()
    return _config