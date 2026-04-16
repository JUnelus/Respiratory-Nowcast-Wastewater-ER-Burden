"""
run_pipeline.py
---------------
Standalone runner for the Respiratory Nowcast pipeline.
Executes all three ingestion tasks directly (no Airflow required),
then runs the dbt transformations, and starts the FastAPI server.

Usage:
    python run_pipeline.py [--skip-ingest] [--skip-dbt] [--api-only]
"""
from __future__ import annotations

import argparse
import logging
import os
import subprocess
import sys
from pathlib import Path

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-8s  %(message)s",
    datefmt="%H:%M:%S",
)
log = logging.getLogger("pipeline")

# ── Project root (directory of this script) ──────────────────────────────────
ROOT = Path(__file__).parent
DBT_DIR = ROOT / "dbt"

# ── Env defaults (mirror docker-compose settings) ────────────────────────────
os.environ.setdefault("POSTGRES_USER",     "nowcast")
os.environ.setdefault("POSTGRES_PASSWORD", "nowcast")
os.environ.setdefault("POSTGRES_DB",       "nowcast")
os.environ.setdefault("POSTGRES_HOST",     "localhost")
os.environ.setdefault("POSTGRES_PORT",     "5432")
os.environ.setdefault("STATE_ABBR",        "NY")
os.environ.setdefault("COUNTY_FIPS",       "36047")
os.environ.setdefault("COUNTY_NAME",       "Kings")
os.environ.setdefault("TRENDS_GEO",        "US-NY")
os.environ.setdefault("TRENDS_KEYWORDS",   "fever,cough,flu symptoms")


# ── Step 1: CDC NWSS ingest ───────────────────────────────────────────────────
def run_cdc():
    log.info("=== CDC NWSS ingest ===")
    from ingest import fetch_cdc
    fetch_cdc()
    log.info("CDC NWSS ingest OK")


# ── Step 2: HHS Hospital ingest ──────────────────────────────────────────────
def run_hhs():
    log.info("=== HHS Hospital/ED ingest ===")
    from ingest import fetch_hhs
    fetch_hhs()
    log.info("HHS Hospital ingest OK")


# ── Step 3: Google Trends ingest ─────────────────────────────────────────────
def run_trends():
    log.info("=== Google Trends ingest ===")
    from ingest import fetch_trends
    fetch_trends()
    log.info("Google Trends ingest OK")


# ── Step 4: dbt run ──────────────────────────────────────────────────────────
def run_dbt():
    log.info("=== dbt run ===")
    env = {**os.environ, "DBT_PROFILES_DIR": str(DBT_DIR)}
    result = subprocess.run(
        ["dbt", "run", "--profiles-dir", str(DBT_DIR), "--project-dir", str(DBT_DIR)],
        cwd=str(DBT_DIR),
        env=env,
        capture_output=False,
    )
    if result.returncode != 0:
        log.error("dbt run FAILED (exit %d)", result.returncode)
        raise SystemExit(result.returncode)
    log.info("dbt run OK")


# ── Step 5: Start FastAPI ─────────────────────────────────────────────────────
def run_api():
    log.info("=== Starting FastAPI on http://localhost:8000 ===")
    log.info("  /health  → DB liveness")
    log.info("  /nowcast → latest composite scores")
    log.info("  /docs    → Swagger UI")
    db_url = (
        f"postgresql://{os.environ['POSTGRES_USER']}:{os.environ['POSTGRES_PASSWORD']}"
        f"@{os.environ['POSTGRES_HOST']}:{os.environ['POSTGRES_PORT']}/{os.environ['POSTGRES_DB']}"
    )
    env = {**os.environ, "DATABASE_URL": db_url}
    subprocess.run(
        [
            sys.executable, "-m", "uvicorn", "main:app",
            "--host", "0.0.0.0",
            "--port", "8000",
            "--reload",
        ],
        cwd=str(ROOT / "api"),
        env=env,
    )


# ── CLI entry point ───────────────────────────────────────────────────────────
def main():
    parser = argparse.ArgumentParser(description="Respiratory Nowcast pipeline runner")
    parser.add_argument("--skip-ingest", action="store_true", help="Skip data ingestion (use existing DB data)")
    parser.add_argument("--skip-dbt",   action="store_true", help="Skip dbt transformation step")
    parser.add_argument("--api-only",   action="store_true", help="Only start the API server")
    args = parser.parse_args()

    if not args.api_only and not args.skip_ingest:
        errors = []
        for fn, name in [(run_cdc, "CDC"), (run_hhs, "HHS"), (run_trends, "Trends")]:
            try:
                fn()
            except Exception as exc:
                log.warning("Skipping %s due to error: %s", name, exc)
                errors.append(name)
        if errors:
            log.warning("Ingestion completed with errors in: %s", ", ".join(errors))

    if not args.api_only and not args.skip_dbt:
        try:
            run_dbt()
        except SystemExit:
            log.warning("dbt failed — API may return 404 until dbt models are built.")

    run_api()


if __name__ == "__main__":
    main()


