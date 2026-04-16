# Portfolio Brief (Hiring Manager View)

## One-line summary
Built a production-style public health intelligence platform that ingests external epidemiological signals, models composite risk, and serves low-latency nowcast data via API.

## Business value
- Unifies fragmented signals into one decision-oriented index
- Improves early visibility into respiratory burden trends
- Reduces manual data wrangling for analysts and operations teams

## What I owned
- Source integration from CDC NWSS, HHS facility reporting, and Google Trends
- ETL reliability and schema adaptation as public APIs evolved
- Warehouse modeling in dbt to create standardized z-score features
- Serving layer in FastAPI for downstream reporting and apps
- Local orchestration and runbook for reproducibility

## Technical scope
- Python: ingestion, API, orchestration helpers
- PostgreSQL: raw/staging/mart schemas
- dbt: model dependency graph and mart materialization
- Airflow DAG definitions + standalone local runner

## Signals of senior-level execution
- Balanced business framing with engineering pragmatism
- Handled upstream schema drift without breaking downstream model contract
- Produced run evidence and reproducible setup documentation
- Designed for extensibility (multi-county, alerting, CI)

## Execution evidence (latest run)
- CDC rows loaded: 2673
- HHS rows loaded: 477
- Trends rows loaded: 273
- dbt run: PASS=4, ERROR=0
- `mart.f_nowcast` materialized rows: 652

## Interview talking points
- How you designed normalization and composite scoring
- Trade-offs between Airflow-first and standalone-runner execution paths
- How to productionize this with CI/CD, observability, and SLAs
- How to scale from county-level to national footprint

