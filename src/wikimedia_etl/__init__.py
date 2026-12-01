"""Wikimedia ETL Pipeline: Extract Wikimedia analytics → BigQuery."""
from __future__ import annotations

__version__ = "0.1.0"

from .cli import app as cli_app
from .config import Config, Settings, get_config, load_config
from .extract import WikimediaExtractor
from .load import BigQueryLoader, load_all
from .transform import (
    aggregate_daily_totals,
    clean_pageviews,
    clean_pageviews_per_article,
    transform_all,
    validate_pageviews,
    validate_pageviews_per_article,
)

__all__ = [
    "cli_app",
    "Config",
    "Settings",
    "get_config",
    "load_config",
    "WikimediaExtractor",
    "BigQueryLoader",
    "load_all",
    "transform_all",
    "clean_pageviews",
    "clean_pageviews_per_article",
    "aggregate_daily_totals",
    "validate_pageviews",
    "validate_pageviews_per_article",
]