from __future__ import annotations
import os, math, time, logging
from datetime import datetime, timedelta

import pandas as pd
import requests
import psycopg2
import psycopg2.extras
from airflow import DAG
try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator

CDC_DATASET = "2ew6-ywp6"  # NWSS Public SARS-CoV-2 Wastewater Metric Data
CDC_BASE = "https://data.cdc.gov/resource"
STATE = os.getenv("STATE_ABBR", "NY")
COUNTY_FIPS = os.getenv("COUNTY_FIPS", "36047")  # Kings

SOCRATA_TOKEN = os.getenv("SOCRATA_APP_TOKEN")

PG_USER = os.getenv("POSTGRES_USER", "nowcast")
PG_PWD = os.getenv("POSTGRES_PASSWORD", "nowcast")
PG_DB = os.getenv("POSTGRES_DB", "nowcast")
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))

def upsert_dataframe(df: pd.DataFrame, table: str):
    conn = psycopg2.connect(dbname=PG_DB, user=PG_USER, password=PG_PWD, host=PG_HOST, port=PG_PORT)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    # Create table
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            site_id TEXT,
            sample_collect_date DATE,
            county_fips TEXT,
            state TEXT,
            percentile_7d NUMERIC,
            flow_rate_mgd NUMERIC,
            population_served INTEGER,
            created_at TIMESTAMP DEFAULT NOW()
        );""")
    # Simple approach: truncate + insert
    cur.execute(f"TRUNCATE {table};")
    rows = []
    for _, r in df.iterrows():
        rows.append((r.get('site_id'), r.get('sample_collect_date'),
                     r.get('county_fips'), r.get('state'),
                     r.get('percentile_7_day'), r.get('flow_rate_mgd'),
                     r.get('population_served')))
    psycopg2.extras.execute_batch(cur, f"""
        INSERT INTO {table} (site_id, sample_collect_date, county_fips, state, percentile_7d, flow_rate_mgd, population_served)
        VALUES (%s,%s,%s,%s,%s,%s,%s);
    """, rows)
    cur.close(); conn.close()

def fetch_cdc(**context):
    headers = {"Accept": "application/json"}
    if SOCRATA_TOKEN:
        headers["X-App-Token"] = SOCRATA_TOKEN

    # Pull last 90 days for Kings (FIPS 36047), NY
    params = {
        "$limit": 50000,
        "$where": f"state='{STATE}' AND county_fips='{COUNTY_FIPS}' AND sample_collect_date >= date '{{}}'".format((datetime.utcnow() - timedelta(days=90)).strftime('%Y-%m-%d'))
    }
    url = f"{CDC_BASE}/{CDC_DATASET}.json"
    r = requests.get(url, headers=headers, params=params, timeout=60)
    r.raise_for_status()
    data = r.json()
    if not data:
        logging.warning("No CDC NWSS rows returned.")
        return
    df = pd.DataFrame(data)
    # Normalize columns we use
    keep = ['site_id','sample_collect_date','county_fips','state','percentile_7_day','flow_rate_mgd','population_served']
    for k in keep:
        if k not in df.columns: df[k] = None
    # Cast date
    if not df.empty:
        df['sample_collect_date'] = pd.to_datetime(df['sample_collect_date']).dt.date
        df['percentile_7_day'] = pd.to_numeric(df['percentile_7_day'], errors='coerce')
        df['flow_rate_mgd'] = pd.to_numeric(df['flow_rate_mgd'], errors='coerce')
        df['population_served'] = pd.to_numeric(df['population_served'], errors='coerce')
    upsert_dataframe(df[keep], "raw.cdc_nwss")

with DAG(
    dag_id="cdc_nwss_kings",
    description="Pull CDC NWSS wastewater metrics for Kings County, NY",
    start_date=datetime(2025, 1, 1),
    schedule="0 11 * * *",  # 7am ET
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["cdc","nwss","nowcast"],
) as dag:
    t = PythonOperator(task_id="fetch_cdc_nwss", python_callable=fetch_cdc)
