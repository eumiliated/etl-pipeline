# Wikimedia ETL Pipeline

Production-ready ETL pipeline extracting pageview analytics from Wikimedia REST API into BigQuery.

## Architecture

```
┌─────────────────┐     ┌──────────────────┐     ┌─────────────────┐
│  Wikimedia API  │────▶│  Python ETL      │────▶│    BigQuery     │
│  (REST)         │     │  (pandas +       │     │  (Partitioned,  │
│  Pageviews,     │     │   pandera,       │     │   Clustered)    │
│  Edits, etc.    │     │   tenacity)      │     │                 │
└─────────────────┘     └──────────────────┘     └─────────────────┘
                              │
                              ▼
                        ┌──────────────────┐
                        │  Orchestration   │
                        │  Airflow / Prefect│
                        └──────────────────┘
```

## Features

- **Extract**: Wikimedia REST API (pageviews, per-article, edits)
- **Transform**: Pandera schema validation, deduplication, normalization
- **Load**: BigQuery with time partitioning & clustering for query performance
- **Orchestration**: Airflow DAG with data quality checks
- **Observability**: Structured JSON logging (structlog)
- **Configuration**: YAML + environment variables (Pydantic Settings)
- **CLI**: Typer-based commands for local development

## Quick Start

### 1. Install Dependencies

```bash
# Using pip
pip install -e ".[dev]"

# Or using uv (faster)
uv pip install -e ".[dev]"
```

### 2. Configure

```bash
cp .env.example .env
# Edit .env with your GCP project ID

cp config.yaml config.local.yaml
# Edit config.local.yaml (gitignored) for local overrides
```

### 3. Authenticate with GCP

```bash
# Option A: Application Default Credentials (recommended)
gcloud auth application-default login

# Option B: Service account key
export GOOGLE_APPLICATION_CREDENTIALS=/path/to/key.json
```

### 4. Run Locally

```bash
# Test extraction only
wikimedia-etl extract

# Test full pipeline (dry run)
wikimedia-etl load --dry-run

# Run full ETL
wikimedia-etl load

# Test BigQuery connection
wikimedia-etl test-bigquery
```

## Project Structure

```
etl-pipeline/
├── config.yaml              # Main configuration (version controlled)
├── config.local.yaml        # Local overrides (gitignored)
├── .env.example             # Environment variable template
├── pyproject.toml           # Package config, dependencies
├── dags/
│   └── wikimedia_etl_dag.py # Airflow DAG
├── src/
│   └── wikimedia_etl/
│       ├── __init__.py
│       ├── cli.py           # Typer CLI entry point
│       ├── config.py        # Pydantic config models
│       ├── extract.py       # Wikimedia API client
│       ├── transform.py     # Pandera validation + cleaning
│       ├── load.py          # BigQuery loader
│       └── logging.py       # Structlog setup
└── tests/
    ├── test_extract.py
    ├── test_transform.py
    └── test_load.py
```

## Configuration

### `config.yaml` - Main Settings

```yaml
wikimedia:
  rate_limit_per_sec: 100      # Be respectful to the API
  endpoints:
    pageviews:
      enabled: true
      projects: ["en.wikipedia", "commons.wikimedia"]
      lookback_days: 7
    pageviews_per_article:
      enabled: true
      articles: ["Main_Page", "Python_(programming_language)"]
      lookback_days: 30

bigquery:
  project_id: "your-project"
  dataset_id: "wikimedia_analytics"
  tables:
    pageviews:
      table_id: "pageviews_daily"
      partition_field: "date"
      cluster_fields: ["project", "access_method", "agent_type"]
```

### Environment Variables (`.env`)

```bash
GCP_PROJECT_ID=your-gcp-project
BIGQUERY_DATASET_ID=wikimedia_analytics
LOG_LEVEL=INFO
```

## Data Model

### `pageviews_daily` (Partitioned by `date`, Clustered by `project`, `access_method`, `agent_type`)

| Column | Type | Description |
|--------|------|-------------|
| date | DATE | Pageview date |
| project | STRING | Wikimedia project (e.g., `en.wikipedia`) |
| article | STRING | Page title |
| access_method | STRING | `all-access`, `desktop`, `mobile-web`, `mobile-app` |
| agent_type | STRING | `user`, `spider`, `bot` |
| views | INT64 | Pageview count |
| rank | INT64 | Rank within project/access/agent (nullable) |
| extracted_at | TIMESTAMP | Pipeline extraction timestamp |

### `pageviews_per_article` (Partitioned by `date`, Clustered by `project`, `article`)

Same schema as above, but for specific tracked articles over longer time ranges.

## Airflow Deployment

### 1. Add to Airflow DAGs Folder

```bash
# Symlink or copy the DAG
ln -s /path/to/etl-pipeline/dags/wikimedia_etl_dag.py $AIRFLOW_HOME/dags/
```

### 2. Create Airflow Connections

- **Google Cloud**: `google_cloud_default` (via GCP service account or ADC)
- **Variables**: Set `GCP_PROJECT_ID` in Airflow Variables

### 3. Trigger

The DAG runs daily at 6 AM UTC. Manually trigger via UI or CLI:

```bash
airflow dags trigger wikimedia_etl
```

## Development

### Run Tests

```bash
pytest -v
```

### Lint & Type Check

```bash
ruff check .
ruff format .
mypy src/
```

### Pre-commit Hooks

```bash
pre-commit install
pre-commit run --all-files
```

## Wikimedia API Notes

- **Rate Limits**: 200 req/sec (anonymous), higher with registered app
- **User-Agent**: Required! Set descriptive UA with contact info
- **Data Freshness**: Pageviews available for previous day (~6 AM UTC)
- **Top Pages**: Returns top 1000 per project/access/agent/day
- **Per Article**: Unlimited articles, but one request per article/access/agent combo

## Extending

### Add New Endpoint

1. Add config in `config.yaml` under `wikimedia.endpoints`
2. Add extract method in `extract.py`
3. Add schema in `transform.py`
4. Add table config in `config.yaml` under `bigquery.tables`
5. Update DAG to call new extract/transform/load

### Change Warehouse

Swap `load.py` implementation for:
- **Snowflake**: `snowflake-connector-python` + `pandas`
- **Redshift**: `redshift-connector` + `pandas`
- **PostgreSQL**: `psycopg2` + `pandas` (use `to_sql` with `method=multi`)
- **Files**: Write Parquet to GCS/S3 (`df.to_parquet()`)

## License

MIT