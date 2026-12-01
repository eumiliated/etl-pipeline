"""Tests for load module."""
from __future__ import annotations

from unittest.mock import MagicMock, patch

import pandas as pd
import pytest
from google.cloud import bigquery

from wikimedia_etl.config import BigQueryConfig, BigQueryTableConfig, BigQueryTableSchema
from wikimedia_etl.load import BigQueryLoader


class TestBigQueryLoader:
    """Tests for BigQueryLoader."""

    @pytest.fixture
    def config(self):
        return BigQueryConfig(
            project_id="test-project",
            dataset_id="test_dataset",
            location="US",
            tables={
                "pageviews": BigQueryTableConfig(
                    table_id="pageviews_daily",
                    partition_field="date",
                    cluster_fields=["project", "access_method"],
                    description="Test table",
                    schema=[
                        BigQueryTableSchema(name="date", type="DATE", mode="REQUIRED"),
                        BigQueryTableSchema(name="project", type="STRING", mode="REQUIRED"),
                        BigQueryTableSchema(name="views", type="INT64", mode="REQUIRED"),
                    ],
                ),
            },
        )

    @pytest.fixture
    def loader(self, config):
        with patch("wikimedia_etl.load.bigquery.Client") as mock_client_class:
            mock_client = MagicMock()
            mock_client_class.return_value = mock_client
            loader = BigQueryLoader(config)
            loader.client = mock_client
            yield loader, mock_client

    def test_build_schema(self, loader):
        """Schema conversion works."""
        loader_obj, _ = loader
        table_config = loader_obj._get_table_config("pageviews")
        schema = loader_obj._build_schema(table_config)

        assert len(schema) == 3
        assert schema[0].name == "date"
        assert schema[0].field_type == "DATE"
        assert schema[0].mode == "REQUIRED"
        assert schema[1].name == "project"
        assert schema[2].name == "views"

    def test_ensure_dataset_creates_if_not_exists(self, loader):
        """Dataset creation when not exists."""
        loader_obj, mock_client = loader
        mock_client.get_dataset.side_effect = Exception("Not found")

        loader_obj.ensure_dataset()

        mock_client.create_dataset.assert_called_once()

    def test_ensure_dataset_skips_if_exists(self, loader):
        """Dataset creation skipped when exists."""
        loader_obj, mock_client = loader
        mock_client.get_dataset.return_value = MagicMock()

        loader_obj.ensure_dataset()

        mock_client.create_dataset.assert_not_called()

    def test_ensure_table_creates_with_partition_and_cluster(self, loader):
        """Table created with partition and clustering."""
        loader_obj, mock_client = loader
        mock_client.get_table.side_effect = Exception("Not found")

        table = loader_obj.ensure_table("pageviews")

        mock_client.create_table.assert_called_once()
        created_table = mock_client.create_table.call_args[0][0]
        assert created_table.time_partitioning.field == "date"
        assert created_table.clustering_fields == ["project", "access_method"]

    def test_load_dataframe_empty_skips(self, loader):
        """Empty DataFrame skips load."""
        loader_obj, mock_client = loader
        df = pd.DataFrame()

        job = loader_obj.load_dataframe(df, "pageviews")

        assert job is None
        mock_client.load_table_from_dataframe.assert_not_called()

    @patch("wikimedia_etl.load.BigQueryLoader.ensure_table")
    def test_load_dataframe_calls_load_job(self, mock_ensure_table, loader):
        """Load job called with correct parameters."""
        loader_obj, mock_client = loader
        df = pd.DataFrame({
            "date": ["2024-01-15"],
            "project": ["en.wikipedia"],
            "views": [100],
        })

        mock_job = MagicMock()
        mock_job.output_rows = 1
        mock_client.load_table_from_dataframe.return_value = mock_job

        job = loader_obj.load_dataframe(df, "pageviews")

        mock_client.load_table_from_dataframe.assert_called_once()
        assert job == mock_job


class TestLoadAll:
    """Tests for load_all function."""

    @patch("wikimedia_etl.load.BigQueryLoader")
    def test_load_all_calls_each_table(self, mock_loader_class):
        """Each table loaded in order."""
        from wikimedia_etl.load import load_all

        mock_loader = MagicMock()
        mock_loader_class.return_value.__enter__.return_value = mock_loader

        mock_job = MagicMock()
        mock_job.output_rows = 10
        mock_loader.load_dataframe.return_value = mock_job

        transformed = {
            "pageviews": pd.DataFrame({"date": ["2024-01-15"], "views": [100]}),
            "pageviews_per_article": pd.DataFrame({"date": ["2024-01-15"], "views": [50]}),
            "daily_totals": pd.DataFrame({"date": ["2024-01-15"], "total_views": [150]}),
        }

        jobs = load_all(transformed)

        assert mock_loader.load_dataframe.call_count == 3
        assert len(jobs) == 3