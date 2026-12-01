"""Airflow DAG for Wikimedia ETL Pipeline."""
from __future__ import annotations

import os
from datetime import datetime, timedelta

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.providers.google.cloud.operators.bigquery import BigQueryCreateEmptyDatasetOperator
from airflow.utils.task_group import TaskGroup

# Default arguments for all tasks
DEFAULT_ARGS = {
    "owner": "data-engineering",
    "depends_on_past": False,
    "email_on_failure": True,
    "email_on_retry": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=10),
    "execution_timeout": timedelta(hours=2),
    "sla": timedelta(hours=3),
}

# DAG definition
with DAG(
    dag_id="wikimedia_etl",
    description="Extract Wikimedia pageview analytics → BigQuery",
    schedule="0 6 * * *",  # Daily at 6 AM UTC
    start_date=datetime(2024, 1, 1),
    catchup=False,
    max_active_runs=1,
    default_args=DEFAULT_ARGS,
    tags=["wikimedia", "analytics", "bigquery", "etl"],
    doc_md=__doc__,
) as dag:

    # Task: Create BigQuery dataset if not exists
    create_dataset = BigQueryCreateEmptyDatasetOperator(
        task_id="create_bigquery_dataset",
        project_id=os.getenv("GCP_PROJECT_ID", "your-gcp-project"),
        dataset_id="wikimedia_analytics",
        location="US",
        if_exists="ignore",
        gcp_conn_id="google_cloud_default",
    )

    def extract_pageviews(**context) -> dict:
        """Extract pageviews from Wikimedia API."""
        from wikimedia_etl.config import load_config
        from wikimedia_etl.extract import WikimediaExtractor
        from wikimedia_etl.logging import get_logger, setup_logging

        setup_logging(level="INFO", format="json")
        logger = get_logger(__name__)

        config = load_config()
        logger.info("starting pageviews extraction", dag_run=context["dag_run"].run_id)

        with WikimediaExtractor(config.wikimedia) as extractor:
            df = extractor.extract_all_pageviews()

        # Push to XCom (for small data) or save to GCS (for large data)
        # For now, return summary stats; actual data passed via file/GCS in production
        result = {
            "rows": len(df),
            "date_min": df["date"].min().isoformat() if not df.empty else None,
            "date_max": df["date"].max().isoformat() if not df.empty else None,
            "projects": df["project"].unique().tolist() if not df.empty else [],
        }
        logger.info("extraction complete", **result)
        return result

    def extract_pageviews_per_article(**context) -> dict:
        """Extract per-article pageviews from Wikimedia API."""
        from wikimedia_etl.config import load_config
        from wikimedia_etl.extract import WikimediaExtractor
        from wikimedia_etl.logging import get_logger, setup_logging

        setup_logging(level="INFO", format="json")
        logger = get_logger(__name__)

        config = load_config()
        logger.info("starting per-article extraction", dag_run=context["dag_run"].run_id)

        with WikimediaExtractor(config.wikimedia) as extractor:
            df = extractor.extract_all_pageviews_per_article()

        result = {
            "rows": len(df),
            "date_min": df["date"].min().isoformat() if not df.empty else None,
            "date_max": df["date"].max().isoformat() if not df.empty else None,
            "articles": df["article"].unique().tolist() if not df.empty else [],
        }
        logger.info("per-article extraction complete", **result)
        return result

    def transform_data(**context) -> dict:
        """Transform and validate extracted data."""
        import pandas as pd
        from wikimedia_etl.config import load_config
        from wikimedia_etl.logging import get_logger, setup_logging
        from wikimedia_etl.transform import transform_all

        setup_logging(level="INFO", format="json")
        logger = get_logger(__name__)

        # In production, read from GCS/parquet files written by extract tasks
        # For this example, we re-extract (not ideal for production)
        config = load_config()
        logger.info("starting transform", dag_run=context["dag_run"].run_id)

        from wikimedia_etl.extract import WikimediaExtractor
        with WikimediaExtractor(config.wikimedia) as extractor:
            pageviews = extractor.extract_all_pageviews()
            per_article = extractor.extract_all_pageviews_per_article()

        transformed = transform_all(pageviews, per_article)

        result = {name: len(df) for name, df in transformed.items()}
        logger.info("transform complete", tables=result)
        return result

    def load_to_bigquery(**context) -> dict:
        """Load transformed data to BigQuery."""
        from wikimedia_etl.config import load_config
        from wikimedia_etl.logging import get_logger, setup_logging
        from wikimedia_etl.load import BigQueryLoader, load_all
        from wikimedia_etl.extract import WikimediaExtractor
        from wikimedia_etl.transform import transform_all

        setup_logging(level="INFO", format="json")
        logger = get_logger(__name__)

        config = load_config()
        if config.bigquery is None:
            raise ValueError("BigQuery not configured")

        logger.info("starting BigQuery load", dag_run=context["dag_run"].run_id)

        # Re-extract and transform (in production, read from staging)
        with WikimediaExtractor(config.wikimedia) as extractor:
            pageviews = extractor.extract_all_pageviews()
            per_article = extractor.extract_all_pageviews_per_article()

        transformed = transform_all(pageviews, per_article)

        with BigQueryLoader(config.bigquery) as loader:
            loader.ensure_dataset()
            jobs = load_all(transformed)

        result = {table: job.output_rows for table, job in jobs.items()}
        logger.info("BigQuery load complete", rows=result)
        return result

    def validate_data(**context) -> dict:
        """Run data quality checks on loaded data."""
        from wikimedia_etl.config import load_config
        from wikimedia_etl.logging import get_logger, setup_logging
        from wikimedia_etl.load import BigQueryLoader

        setup_logging(level="INFO", format="json")
        logger = get_logger(__name__)

        config = load_config()
        if config.bigquery is None:
            raise ValueError("BigQuery not configured")

        logger.info("starting data validation", dag_run=context["dag_run"].run_id)

        with BigQueryLoader(config.bigquery) as loader:
            # Check row counts
            checks = {}

            # Pageviews table
            query = f"""
                SELECT
                    COUNT(*) as row_count,
                    COUNT(DISTINCT date) as date_count,
                    COUNT(DISTINCT project) as project_count,
                    MIN(date) as min_date,
                    MAX(date) as max_date,
                    SUM(views) as total_views
                FROM `{config.bigquery.project_id}.{config.bigquery.dataset_id}.pageviews_daily`
                WHERE date >= DATE_SUB(CURRENT_DATE(), INTERVAL 8 DAY)
            """
            result = loader.run_query(query).iloc[0].to_dict()
            checks["pageviews"] = result

            # Per-article table
            query = f"""
                SELECT
                    COUNT(*) as row_count,
                    COUNT(DISTINCT article) as article_count,
                    MIN(date) as min_date,
                    MAX(date) as max_date
                FROM `{config.bigquery.project_id}.{config.bigquery.dataset_id}.pageviews_per_article`
                WHERE date >= DATE_SUB(CURRENT_DATE(), INTERVAL 31 DAY)
            """
            result = loader.run_query(query).iloc[0].to_dict()
            checks["pageviews_per_article"] = result

        # Validate expectations
        for table, stats in checks.items():
            if stats["row_count"] == 0:
                raise ValueError(f"Data quality check failed: {table} has 0 rows")

        logger.info("data validation passed", checks=checks)
        return checks

    # Define tasks
    extract_pv = PythonOperator(
        task_id="extract_pageviews",
        python_callable=extract_pageviews,
        provide_context=True,
    )

    extract_pa = PythonOperator(
        task_id="extract_pageviews_per_article",
        python_callable=extract_pageviews_per_article,
        provide_context=True,
    )

    transform = PythonOperator(
        task_id="transform_data",
        python_callable=transform_data,
        provide_context=True,
    )

    load = PythonOperator(
        task_id="load_to_bigquery",
        python_callable=load_to_bigquery,
        provide_context=True,
    )

    validate = PythonOperator(
        task_id="validate_data",
        python_callable=validate_data,
        provide_context=True,
    )

    # Task dependencies
    create_dataset >> [extract_pv, extract_pa] >> transform >> load >> validate

    # Task group for documentation
    with TaskGroup("extraction", tooltip="Extract from Wikimedia API") as extraction_group:
        extract_pv
        extract_pa