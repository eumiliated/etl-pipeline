"""CLI entry point for the ETL pipeline."""
from __future__ import annotations

import sys
from datetime import date
from typing import Annotated

import typer
from rich.console import Console
from rich.table import Table

from .config import load_config, Settings
from .extract import WikimediaExtractor
from .load import BigQueryLoader, load_all
from .logging import get_logger, setup_logging
from .transform import transform_all

app = typer.Typer(
    name="wikimedia-etl",
    help="Wikimedia → BigQuery ETL Pipeline",
    add_completion=False,
)
console = Console()
logger = get_logger(__name__)


def _setup(log_level: str = "INFO", log_format: str = "json") -> None:
    """Initialize logging and config."""
    setup_logging(level=log_level, format=log_format)
    # Load config to validate early
    load_config()


@app.command()
def extract(
    log_level: Annotated[str, typer.Option("--log-level", "-l", help="Log level")] = "INFO",
    log_format: Annotated[str, typer.Option("--log-format", help="Log format (json/console)")] = "console",
) -> None:
    """Extract data from Wikimedia API and print summary."""
    _setup(log_level, log_format)

    config = load_config()
    logger.info("starting extraction")

    with WikimediaExtractor(config.wikimedia) as extractor:
        pageviews = extractor.extract_all_pageviews()
        per_article = extractor.extract_all_pageviews_per_article()

    _print_summary(pageviews, "Pageviews")
    _print_summary(per_article, "Pageviews per Article")

    logger.info("extraction complete")


@app.command()
def transform(
    log_level: Annotated[str, typer.Option("--log-level", "-l", help="Log level")] = "INFO",
    log_format: Annotated[str, typer.Option("--log-format", help="Log format (json/console)")] = "console",
) -> None:
    """Extract, transform, and print summary."""
    _setup(log_level, log_format)

    config = load_config()
    logger.info("starting extract + transform")

    with WikimediaExtractor(config.wikimedia) as extractor:
        pageviews = extractor.extract_all_pageviews()
        per_article = extractor.extract_all_pageviews_per_article()

    transformed = transform_all(pageviews, per_article)

    for name, df in transformed.items():
        _print_summary(df, name)

    logger.info("transform complete")


@app.command()
def load(
    log_level: Annotated[str, typer.Option("--log-level", "-l", help="Log level")] = "INFO",
    log_format: Annototed[str, typer.Option("--log-format", help="Log format (json/console)")] = "console",
    dry_run: Annotated[bool, typer.Option("--dry-run", help="Validate but don't load")] = False,
) -> None:
    """Run full ETL: extract → transform → load to BigQuery."""
    _setup(log_level, log_format)

    config = load_config()
    logger.info("starting full ETL pipeline")

    if config.bigquery is None:
        logger.error("BigQuery not configured")
        raise typer.Exit(1)

    # Extract
    with WikimediaExtractor(config.wikimedia) as extractor:
        pageviews = extractor.extract_all_pageviews()
        per_article = extractor.extract_all_pageviews_per_article()

    # Transform
    transformed = transform_all(pageviews, per_article)

    # Load
    if not dry_run:
        with BigQueryLoader(config.bigquery) as loader:
            loader.ensure_dataset()
            jobs = load_all(transformed)
            for table, job in jobs.items():
                logger.info("load job completed", table=table, rows=job.output_rows)
    else:
        logger.info("dry run - skipping BigQuery load")
        for name, df in transformed.items():
            logger.info("would load", table=name, rows=len(df))

    logger.info("ETL pipeline complete")


@app.command()
def test_bigquery(
    log_level: Annotated[str, typer.Option("--log-level", "-l", help="Log level")] = "INFO",
    log_format: Annotated[str, typer.Option("--log-format", help="Log format (json/console)")] = "console",
) -> None:
    """Test BigQuery connection and table creation."""
    _setup(log_level, log_format)

    config = load_config()
    if config.bigquery is None:
        logger.error("BigQuery not configured")
        raise typer.Exit(1)

    with BigQueryLoader(config.bigquery) as loader:
        loader.ensure_dataset()
        for table_key in config.bigquery.tables:
            loader.ensure_table(table_key)

    logger.info("BigQuery test passed")


@app.command()
def backfill(
    start_date: Annotated[str, typer.Argument(help="Start date (YYYY-MM-DD)")],
    end_date: Annotated[str, typer.Argument(help="End date (YYYY-MM-DD)")],
    log_level: Annotated[str, typer.Option("--log-level", "-l", help="Log level")] = "INFO",
    log_format: Annotated[str, typer.Option("--log-format", help="Log format (json/console)")] = "json",
) -> None:
    """Backfill historical data for a date range."""
    _setup(log_level, log_format)

    config = load_config()
    if config.bigquery is None:
        logger.error("BigQuery not configured")
        raise typer.Exit(1)

    start = date.fromisoformat(start_date)
    end = date.fromisoformat(end_date)

    logger.info("starting backfill", start=start.isoformat(), end=end.isoformat())

    # TODO: Implement backfill logic with date range parameters
    # This would require modifying extractor to accept custom date ranges
    logger.warning("backfill not yet implemented")
    raise typer.Exit(1)


def _print_summary(df: pd.DataFrame, name: str) -> None:
    """Print a summary table for a DataFrame."""
    if df.empty:
        console.print(f"[yellow]{name}: empty[/yellow]")
        return

    table = Table(title=name)
    table.add_column("Metric", style="cyan")
    table.add_column("Value", style="green")

    table.add_row("Rows", str(len(df)))
    table.add_row("Columns", str(len(df.columns)))
    table.add_row("Date range", f"{df['date'].min()} → {df['date'].max()}" if "date" in df.columns else "N/A")

    if "project" in df.columns:
        table.add_row("Projects", ", ".join(sorted(df["project"].unique())))

    if "views" in df.columns:
        table.add_row("Total views", f"{df['views'].sum():,}")

    console.print(table)


if __name__ == "__main__":
    app()