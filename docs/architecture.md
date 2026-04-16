# Architecture and Design Decisions

## System flow

1. Ingestion layer pulls source data from CDC, HHS, and Google Trends
2. Data lands in `raw.*` PostgreSQL tables
3. dbt staging models compute normalized z-scores per signal
4. dbt mart model builds `mart.f_nowcast` composite score
5. FastAPI serves `/nowcast` and `/health`

## Key modules

- `ingest.py`
  - `fetch_cdc()`
  - `fetch_hhs()`
  - `fetch_trends()`
- `dbt/models/staging/`
  - `stg_cdc_nwss.sql`
  - `stg_hhs_facility.sql`
  - `stg_google_trends.sql`
- `dbt/models/mart/f_nowcast.sql`
- `api/main.py`

## Data modeling approach

- Raw ingestion prioritizes fidelity and minimal transformation
- Staging models compute feature-level standardization (z-scores)
- Mart model computes an equal-weight composite over available signals

This pattern supports clear lineage and easier feature experimentation.

## Engineering trade-offs

- Airflow DAGs + standalone runner:
  - DAGs are useful for schedule-driven operations
  - Standalone runner improves local reproducibility and interview demos
- Minimal upstream assumptions:
  - Public datasets can change field names and freshness windows
  - Ingestion layer includes schema adaptation and fallback filtering
- Simplicity over over-engineering:
  - Focused on one county to validate pipeline quality first
  - Clear path to scale by parameterizing geography

## Reliability considerations

- Explicit row-count logging per source
- dbt model graph enforces transformation order
- API health endpoint verifies serving-path DB connectivity
- Evidence logs retained in repo (`ingest_log.txt`, `dbt_log.txt`)

## Production hardening roadmap

- Add tests for ingestion contracts and dbt data quality
- Add CI pipeline for lint, tests, and dbt build checks
- Add alerting for stale source data and load failures
- Introduce partitioning and retention strategy for larger scale

