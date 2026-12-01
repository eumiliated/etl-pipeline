"""Tests for transform module."""
from __future__ import annotations

import pandas as pd
import pytest

from wikimedia_etl.transform import (
    PageviewPerArticleSchema,
    PageviewSchema,
    aggregate_daily_totals,
    clean_pageviews,
    clean_pageviews_per_article,
    transform_all,
    validate_pageviews,
    validate_pageviews_per_article,
)


class TestCleanPageviews:
    """Tests for clean_pageviews function."""

    def test_empty_dataframe(self):
        """Empty DataFrame returns empty."""
        df = pd.DataFrame()
        result = clean_pageviews(df)
        assert result.empty

    def test_normalize_article_titles(self):
        """Underscores in article titles become spaces."""
        df = pd.DataFrame([{
            "date": "2024-01-15",
            "project": "en.wikipedia",
            "article": "Python_(programming_language)",
            "access_method": "all-access",
            "agent_type": "user",
            "views": 1000,
            "rank": 1,
            "extracted_at": pd.Timestamp("2024-01-16T00:00:00Z"),
        }])
        result = clean_pageviews(df)
        assert result.iloc[0]["article"] == "Python (programming language)"

    def test_deduplication_keeps_latest(self):
        """Duplicate records keep the latest extracted_at."""
        base = {
            "date": "2024-01-15",
            "project": "en.wikipedia",
            "article": "Test",
            "access_method": "all-access",
            "agent_type": "user",
            "views": 100,
        }
        df = pd.DataFrame([
            {**base, "rank": 1, "extracted_at": pd.Timestamp("2024-01-16T00:00:00Z")},
            {**base, "rank": 2, "extracted_at": pd.Timestamp("2024-01-16T01:00:00Z")},  # Later
        ])
        result = clean_pageviews(df)
        assert len(result) == 1
        assert result.iloc[0]["rank"] == 2  # Kept latest

    def test_sort_order(self):
        """Results sorted by date, project, article, access, agent."""
        df = pd.DataFrame([
            {"date": "2024-01-16", "project": "en.wikipedia", "article": "B", "access_method": "all-access", "agent_type": "user", "views": 10, "extracted_at": pd.Timestamp("2024-01-17")},
            {"date": "2024-01-15", "project": "en.wikipedia", "article": "A", "access_method": "all-access", "agent_type": "user", "views": 10, "extracted_at": pd.Timestamp("2024-01-17")},
            {"date": "2024-01-15", "project": "en.wikipedia", "article": "A", "access_method": "desktop", "agent_type": "user", "views": 10, "extracted_at": pd.Timestamp("2024-01-17")},
        ])
        result = clean_pageviews(df)
        assert result.iloc[0]["date"] == pd.Timestamp("2024-01-15").date()
        assert result.iloc[0]["article"] == "A"
        assert result.iloc[0]["access_method"] == "all-access"


class TestValidatePageviews:
    """Tests for schema validation."""

    def test_valid_dataframe_passes(self):
        """Valid data passes validation."""
        df = pd.DataFrame([{
            "date": pd.Timestamp("2024-01-15").date(),
            "project": "en.wikipedia",
            "article": "Test",
            "access_method": "all-access",
            "agent_type": "user",
            "views": 100,
            "rank": 1,
            "extracted_at": pd.Timestamp("2024-01-16T00:00:00Z"),
        }])
        result = validate_pageviews(df)
        assert len(result) == 1

    def test_invalid_access_method_fails(self):
        """Invalid access_method raises error."""
        df = pd.DataFrame([{
            "date": pd.Timestamp("2024-01-15").date(),
            "project": "en.wikipedia",
            "article": "Test",
            "access_method": "invalid-method",
            "agent_type": "user",
            "views": 100,
            "extracted_at": pd.Timestamp("2024-01-16T00:00:00Z"),
        }])
        with pytest.raises(Exception):  # pandera.SchemaError
            validate_pageviews(df)

    def test_negative_views_fails(self):
        """Negative views raises error."""
        df = pd.DataFrame([{
            "date": pd.Timestamp("2024-01-15").date(),
            "project": "en.wikipedia",
            "article": "Test",
            "access_method": "all-access",
            "agent_type": "user",
            "views": -1,
            "extracted_at": pd.Timestamp("2024-01-16T00:00:00Z"),
        }])
        with pytest.raises(Exception):
            validate_pageviews(df)

    def test_extra_columns_dropped(self):
        """Extra columns are dropped (strict='filter')."""
        df = pd.DataFrame([{
            "date": pd.Timestamp("2024-01-15").date(),
            "project": "en.wikipedia",
            "article": "Test",
            "access_method": "all-access",
            "agent_type": "user",
            "views": 100,
            "extracted_at": pd.Timestamp("2024-01-16T00:00:00Z"),
            "extra_column": "should be dropped",
        }])
        result = validate_pageviews(df)
        assert "extra_column" not in result.columns


class TestAggregateDailyTotals:
    """Tests for aggregate_daily_totals."""

    def test_empty_returns_empty(self):
        """Empty input returns empty."""
        df = pd.DataFrame()
        result = aggregate_daily_totals(df)
        assert result.empty

    def test_only_human_traffic_counted(self):
        """Only agent_type='user' counted in totals."""
        df = pd.DataFrame([
            {"date": "2024-01-15", "project": "en.wikipedia", "article": "A", "access_method": "all-access", "agent_type": "user", "views": 100, "extracted_at": pd.Timestamp("2024-01-16")},
            {"date": "2024-01-15", "project": "en.wikipedia", "article": "A", "access_method": "all-access", "agent_type": "bot", "views": 50, "extracted_at": pd.Timestamp("2024-01-16")},
            {"date": "2024-01-15", "project": "en.wikipedia", "article": "B", "access_method": "all-access", "agent_type": "user", "views": 200, "extracted_at": pd.Timestamp("2024-01-16")},
        ])
        result = aggregate_daily_totals(df)
        assert len(result) == 1
        assert result.iloc[0]["total_views"] == 300  # 100 + 200 (bot excluded)
        assert result.iloc[0]["unique_articles"] == 2
        assert result.iloc[0]["top_article"] == "B"
        assert result.iloc[0]["top_article_views"] == 200


class TestTransformAll:
    """Tests for the main transform_all function."""

    def test_full_pipeline(self):
        """End-to-end transform produces expected tables."""
        pageviews = pd.DataFrame([{
            "date": "2024-01-15",
            "project": "en.wikipedia",
            "article": "Test",
            "access_method": "all-access",
            "agent_type": "user",
            "views": 100,
            "rank": 1,
            "extracted_at": pd.Timestamp("2024-01-16T00:00:00Z"),
        }])
        per_article = pd.DataFrame([{
            "date": "2024-01-15",
            "project": "en.wikipedia",
            "article": "Test",
            "access_method": "all-access",
            "agent_type": "user",
            "views": 100,
            "extracted_at": pd.Timestamp("2024-01-16T00:00:00Z"),
        }])

        result = transform_all(pageviews, per_article)

        assert "pageviews" in result
        assert "pageviews_per_article" in result
        assert "daily_totals" in result
        assert len(result["pageviews"]) == 1
        assert len(result["daily_totals"]) == 1