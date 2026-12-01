"""Transform and validate extracted data."""
from __future__ import annotations

import pandas as pd
import pandera as pa
from pandera.typing import DataFrame, Series

from .config import get_config
from .logging import get_logger

logger = get_logger(__name__)


class PageviewSchema(pa.DataFrameModel):
    """Schema for pageviews data."""
    date: Series[pa.Date] = pa.Field(nullable=False)
    project: Series[str] = pa.Field(nullable=False, str_length={"min_value": 1})
    article: Series[str] = pa.Field(nullable=False, str_length={"min_value": 1})
    access_method: Series[str] = pa.Field(nullable=False, isin=[
        "all-access", "desktop", "mobile-web", "mobile-app"
    ])
    agent_type: Series[str] = pa.Field(nullable=False, isin=["user", "spider", "bot"])
    views: Series[int] = pa.Field(nullable=False, ge=0)
    rank: Series[int] = pa.Field(nullable=True, ge=1)
    extracted_at: Series[pa.Timestamp] = pa.Field(nullable=False)

    class Config:
        coerce = True
        strict = "filter"  # Drop extra columns


class PageviewPerArticleSchema(pa.DataFrameModel):
    """Schema for per-article pageviews data."""
    date: Series[pa.Date] = pa.Field(nullable=False)
    project: Series[str] = pa.Field(nullable=False, str_length={"min_value": 1})
    article: Series[str] = pa.Field(nullable=False, str_length={"min_value": 1})
    access_method: Series[str] = pa.Field(nullable=False, isin=[
        "all-access", "desktop", "mobile-web", "mobile-app"
    ])
    agent_type: Series[str] = pa.Field(nullable=False, isin=["user", "spider", "bot"])
    views: Series[int] = pa.Field(nullable=False, ge=0)
    extracted_at: Series[pa.Timestamp] = pa.Field(nullable=False)

    class Config:
        coerce = True
        strict = "filter"


def validate_pageviews(df: pd.DataFrame) -> DataFrame[PageviewSchema]:
    """Validate pageviews DataFrame against schema."""
    logger.debug("validating pageviews", rows=len(df))
    return PageviewSchema.validate(df, lazy=True)


def validate_pageviews_per_article(df: pd.DataFrame) -> DataFrame[PageviewPerArticleSchema]:
    """Validate per-article pageviews DataFrame against schema."""
    logger.debug("validating pageviews_per_article", rows=len(df))
    return PageviewPerArticleSchema.validate(df, lazy=True)


def clean_pageviews(df: pd.DataFrame) -> pd.DataFrame:
    """Clean and normalize pageviews data."""
    if df.empty:
        return df

    df = df.copy()

    # Normalize article titles (Wikimedia uses underscores)
    df["article"] = df["article"].str.replace("_", " ", regex=False)

    # Ensure date is date type
    df["date"] = pd.to_datetime(df["date"]).dt.date

    # Deduplicate: keep latest extracted_at for same date/project/article/access/agent
    dedup_keys = ["date", "project", "article", "access_method", "agent_type"]
    df = df.sort_values("extracted_at").drop_duplicates(subset=dedup_keys, keep="last")

    # Sort for consistent output
    df = df.sort_values(["date", "project", "article", "access_method", "agent_type"]).reset_index(drop=True)

    logger.info("cleaned pageviews", rows=len(df))
    return df


def clean_pageviews_per_article(df: pd.DataFrame) -> pd.DataFrame:
    """Clean and normalize per-article pageviews data."""
    if df.empty:
        return df

    df = df.copy()

    df["article"] = df["article"].str.replace("_", " ", regex=False)
    df["date"] = pd.to_datetime(df["date"]).dt.date

    dedup_keys = ["date", "project", "article", "access_method", "agent_type"]
    df = df.sort_values("extracted_at").drop_duplicates(subset=dedup_keys, keep="last")

    df = df.sort_values(["date", "project", "article", "access_method", "agent_type"]).reset_index(drop=True)

    logger.info("cleaned pageviews_per_article", rows=len(df))
    return df


def aggregate_daily_totals(df: pd.DataFrame) -> pd.DataFrame:
    """Aggregate pageviews to daily totals per project (all articles combined)."""
    if df.empty:
        return pd.DataFrame()

    # Only count human traffic (agent_type == "user") for totals
    human = df[df["agent_type"] == "user"].copy()

    agg = human.groupby(["date", "project"], as_index=False).agg(
        total_views=("views", "sum"),
        unique_articles=("article", "nunique"),
        top_article=("article", lambda x: x.iloc[x.idxmax()] if len(x) > 0 else None),
        top_article_views=("views", "max"),
    )

    agg["extracted_at"] = pd.Timestamp.utcnow()
    logger.info("aggregated daily totals", rows=len(agg))
    return agg


def transform_all(
    pageviews_df: pd.DataFrame,
    per_article_df: pd.DataFrame,
) -> dict[str, pd.DataFrame]:
    """Run all transformations and return dict of clean DataFrames."""
    results = {}

    # Clean and validate main pageviews
    if not pageviews_df.empty:
        pageviews_clean = clean_pageviews(pageviews_df)
        pageviews_valid = validate_pageviews(pageviews_clean)
        results["pageviews"] = pageviews_valid

        # Daily totals
        results["daily_totals"] = aggregate_daily_totals(pageviews_valid)

    # Clean and validate per-article
    if not per_article_df.empty:
        per_article_clean = clean_pageviews_per_article(per_article_df)
        per_article_valid = validate_pageviews_per_article(per_article_clean)
        results["pageviews_per_article"] = per_article_valid

    return results