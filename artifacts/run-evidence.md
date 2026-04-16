# Run Evidence

This document captures verifiable outputs from the latest local execution.

## Source logs

- `ingest_log.txt`
- `dbt_log.txt`

## Ingestion outcomes

From `ingest_log.txt`:

- CDC NWSS loaded: 2673 rows
- HHS Facility loaded: 477 rows
- Google Trends loaded: 273 rows

## Transformation outcomes

From `dbt_log.txt`:

- dbt version: 1.11.8
- Models discovered: 4
- Run result: PASS=4, WARN=0, ERROR=0
- `mart.f_nowcast` materialization: `SELECT 652`

## API smoke checks

Observed successful API responses during run validation:

- `GET /health` returned `200` with `{"status":"ok"}`
- `GET /nowcast?days=5` returned JSON payload with recent rows

## Re-run commands

```powershell
python _run_ingest.py
dbt run --profiles-dir dbt --project-dir dbt
$env:DATABASE_URL="postgresql://nowcast:nowcast@localhost:5432/nowcast"
python -m uvicorn main:app --host 0.0.0.0 --port 8000 --app-dir api
```

