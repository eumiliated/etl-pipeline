"""Load data into BigQuery."""
from __future__ import annotations

import logging
from typing import Any

import pandas as pd
import pandas_gbq
from google.cloud import bigquery
from google.cloud.exceptions import NotFound

from .config import BigQueryConfig, BigQueryTableConfig, get_config
from .logging import get_logger

logger = get_logger(__name__)

# Suppress pandas-gbq verbose logging
logging.getLogger("pandas_gbq").setLevel(logging.WARNING)


class BigQueryLoader:
    """Load DataFrames into BigQuery with partitioning and clustering."""

    def __init__(self, config: BigQueryConfig | None = None):
        self.config = config or get_config().bigquery
        if self.config is None:
            raise ValueError("BigQuery configuration not found. Set bigquery in config.yaml or env vars.")

        self.client = bigquery.Client(project=self.config.project_id, location=self.config.location)
        self.dataset_ref = self.client.dataset(self.config.dataset_id)

    def _get_table_config(self, table_key: str) -> BigQueryTableConfig:
        """Get table configuration by key."""
        if table_key not in self.config.tables:
            raise ValueError(f"Table config '{table_key}' not found in config")
        return self.config.tables[table_key]

    def _build_schema(self, table_config: BigQueryTableConfig) -> list[bigquery.SchemaField]:
        """Convert Pydantic schema to BigQuery schema fields."""
        fields = []
        for field in table_config.schema:
            bq_field = bigquery.SchemaField(
                name=field.name,
                field_type=field.type,
                mode=field.mode,
                description=field.description,
            )
            fields.append(bq_field)
        return fields

    def ensure_dataset(self) -> None:
        """Create dataset if it doesn't exist."""
        try:
            self.client.get_dataset(self.dataset_ref)
            logger.debug("dataset exists", dataset=self.config.dataset_id)
        except NotFound:
            dataset = bigquery.Dataset(self.dataset_ref)
            dataset.location = self.config.location
            dataset.description = "Wikimedia analytics data"
            self.client.create_dataset(dataset, exists_ok=True)
            logger.info("created dataset", dataset=self.config.dataset_id)

    def ensure_table(self, table_key: str) -> bigquery.Table:
        """Create table with partitioning/clustering if it doesn't exist."""
        table_config = self._get_table_config(table_key)
        table_ref = self.dataset_ref.table(table_config.table_id)

        try:
            table = self.client.get_table(table_ref)
            logger.debug("table exists", table=table_config.table_id)
            return table
        except NotFound:
            schema = self._build_schema(table_config)
            table = bigquery.Table(table_ref, schema=schema)

            if table_config.partition_field:
                table.time_partitioning = bigquery.TimePartitioning(
                    type_=bigquery.TimePartitioningType.DAY,
                    field=table_config.partition_field,
                )

            if table_config.cluster_fields:
                table.clustering_fields = table_config.cluster_fields

            table.description = table_config.description

            self.client.create_table(table, exists_ok=True)
            logger.info("created table", table=table_config.table_id,
                       partition=table_config.partition_field,
                       cluster=table_config.cluster_fields)
            return table

    def load_dataframe(
        self,
        df: pd.DataFrame,
        table_key: str,
        write_disposition: str = "WRITE_APPEND",
    ) -> bigquery.LoadJob:
        """Load DataFrame into BigQuery table."""
        if df.empty:
            logger.warning("empty dataframe, skipping load", table=table_key)
            return None

        table_config = self._get_table_config(table_key)
        table_id = f"{self.config.project_id}.{self.config.dataset_id}.{table_config.table_id}"

        # Ensure table exists with correct schema
        self.ensure_table(table_key)

        # Convert date columns to string for pandas-gbq (it handles DATE type)
        df = df.copy()
        for col in df.columns:
            if pd.api.types.is_datetime64_any_dtype(df[col]):
                df[col] = df[col].dt.strftime("%Y-%m-%d")
            elif pd.api.types.is_datetime64tz_dtype(df[col]):
                df[col] = df[col].dt.strftime("%Y-%m-%d %H:%M:%S UTC")

        job_config = bigquery.LoadJobConfig(
            write_disposition=write_disposition,
            create_disposition=bigquery.CreateDisposition.CREATE_NEVER,
        )

        logger.info("loading to BigQuery", table=table_id, rows=len(df), disposition=write_disposition)

        job = self.client.load_table_from_dataframe(df, table_id, job_config=job_config)
        job.result()  # Wait for completion

        logger.info("load completed", table=table_id, rows=job.output_rows)
        return job

    def load_dataframe_streaming(
        self,
        df: pd.DataFrame,
        table_key: str,
    ) -> list[dict[str, Any]]:
        """Load DataFrame using streaming inserts (for real-time/low-latency)."""
        if df.empty:
            return []

        table_config = self._get_table_config(table_key)
        table_ref = self.dataset_ref.table(table_config.table_id)

        self.ensure_table(table_key)

        # Convert to list of dicts for streaming
        rows = df.to_dict(orient="records")

        # Convert date/timestamp to strings
        for row in rows:
            for key, value in row.items():
                if hasattr(value, "isoformat"):
                    row[key] = value.isoformat()

        errors = self.client.insert_rows_json(table_ref, rows)
        if errors:
            logger.error("streaming insert errors", errors=errors, table=table_config.table_id)
            raise RuntimeError(f"Streaming insert failed: {errors}")

        logger.info("streaming load completed", table=table_config.table_id, rows=len(rows))
        return errors

    def run_query(self, query: str) -> pd.DataFrame:
        """Execute a query and return results as DataFrame."""
        logger.debug("running query", query=query[:200])
        return self.client.query(query).to_dataframe()

    def close(self) -> None:
        """Close the BigQuery client."""
        self.client.close()

    def __enter__(self) -> BigQueryLoader:
        return self

    def __exit__(self, exc_type, exc_val, exc_tb) -> None:
        self.close()


def load_all(transformed: dict[str, pd.DataFrame]) -> dict[str, bigquery.LoadJob]:
    """Load all transformed DataFrames to BigQuery."""
    loader = BigQueryLoader()
    jobs = {}

    try:
        # Load in order: pageviews first, then aggregates
        table_order = ["pageviews", "pageviews_per_article", "daily_totals"]

        for table_key in table_order:
            if table_key in transformed:
                job = loader.load_dataframe(transformed[table_key], table_key)
                if job:
                    jobs[table_key] = job

        return jobs
    finally:
        loader.close()