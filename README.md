# Respiratory Nowcast Platform

Production-style data platform that combines wastewater, hospital utilization, and search behavior into a daily respiratory risk signal for local decision-making.

This repository is designed to showcase my data engineering and applied analytics skills: API ingestion reliability, warehouse modeling, orchestration, and service delivery.

## Why this project matters

Public health response is often delayed because key indicators live in separate systems. This platform unifies three leading indicators into one nowcast feed that can support:

- Health system staffing and surge planning
- Local public health monitoring
- Executive trend reporting and alerting

## Employer-focused highlights

- End-to-end ownership: ingestion → transformation → serving layer
- Multi-source integration across CDC, HHS, and Google Trends
- dbt modeling with standardized z-score features and composite index
- API delivery layer for downstream applications
- Repeatable local run path with verifiable execution evidence

## Architecture

```text
CDC NWSS API  ----\
                    \ 
HHS Hospital API -----> Ingestion (Airflow DAGs + standalone runner) ---> PostgreSQL raw.* ---> dbt staging/mart ---> FastAPI /nowcast
                    /
Google Trends API --/
```

Core components:

- `ingest.py` - standalone ingestion functions (`fetch_cdc`, `fetch_hhs`, `fetch_trends`)
- `airflow_dags/` - scheduled DAG equivalents for orchestration
- `dbt/models/` - staging features + `mart.f_nowcast`
- `api/main.py` - serving layer (`/health`, `/nowcast`)
- `run_pipeline.py` - local all-in-one runner

## Verified execution snapshot

Based on the latest local run logs in `ingest_log.txt` and `dbt_log.txt`:

- CDC NWSS loaded: 2673 rows
- HHS facility loaded: 477 rows
- Google Trends loaded: 273 rows
- dbt models: PASS=4, ERROR=0
- `mart.f_nowcast` rows materialized: 652

See full evidence in `artifacts/run-evidence.md`.

## Quick start (local)

```powershell
pip install -r requirements.txt
python _run_ingest.py
dbt run --profiles-dir dbt --project-dir dbt
$env:DATABASE_URL="postgresql://nowcast:nowcast@localhost:5432/nowcast"
python -m uvicorn main:app --host 0.0.0.0 --port 8000 --app-dir api
```

## API

- `GET /health` - database connectivity check
- `GET /nowcast?days=30` - recent nowcast rows
- `GET /docs` - interactive API docs

## Project documentation for hiring teams

- `docs/portfolio-brief.md` - concise business + technical summary
- `docs/architecture.md` - design decisions and trade-offs
- `docs/project-scorecard.md` - senior competency scorecard
- `artifacts/run-evidence.md` - reproducible run outputs and metrics
- `artifacts/README.md` - suggested screenshots and demo assets

## Next high-impact extensions

- Add automated tests and CI gates for ingestion + dbt + API
- Add data quality checks (freshness, null thresholds, schema drift)
- Add anomaly detection and alert routing
- Expand from one county to a multi-county rollout
