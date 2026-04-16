from __future__ import annotations
import os
from datetime import datetime, timedelta
import requests, pandas as pd, psycopg2
import psycopg2.extras
from airflow import DAG
try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator

HHS_DATASET = "anag-cw7u"  # Facility-level
BASE = "https://healthdata.gov/resource"
STATE = os.getenv("STATE_ABBR", "NY")
COUNTY = os.getenv("COUNTY_NAME", "Kings").upper()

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
    cur.execute(f"""
        CREATE TABLE IF NOT EXISTS {table} (
            hospital_pk TEXT,
            hospital_name TEXT,
            state TEXT,
            county TEXT,
            collection_date DATE,
            staffed_beds NUMERIC,
            er_visits NUMERIC,
            inpatient_beds_used_covid NUMERIC,
            created_at TIMESTAMP DEFAULT NOW()
        );""")
    cur.execute(f"TRUNCATE {table};")
    rows = list(df.itertuples(index=False, name=None))
    psycopg2.extras.execute_batch(cur, f"""
        INSERT INTO {table} (hospital_pk,hospital_name,state,county,collection_date,staffed_beds,er_visits,inpatient_beds_used_covid)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s);
    """, rows)
    cur.close(); conn.close()

def fetch_hhs(**_):
    headers = {"Accept": "application/json"}
    if SOCRATA_TOKEN:
        headers["X-App-Token"] = SOCRATA_TOKEN
    start = (datetime.utcnow() - timedelta(days=90)).strftime("%Y-%m-%d")
    params = {
        "$limit": 50000,
        "$select": ",".join([
            "hospital_pk", "hospital_name", "state", "county",
            "date as collection_date",
            "staffed_beds", "emergency_dept_left_without_being_seen_7_day_sum as er_visits",
            "inpatient_beds_used_covid"
        ]),
        "$where": f"upper(state)='{STATE}' AND upper(county)='{COUNTY}' AND date >= date '{start}'"
    }
    url = f"{BASE}/{HHS_DATASET}.json"
    r = requests.get(url, headers=headers, params=params, timeout=60)
    r.raise_for_status()
    data = r.json()
    if not data:
        return
    df = pd.DataFrame(data)
    # Cast types
    df['collection_date'] = pd.to_datetime(df['collection_date']).dt.date
    for col in ['staffed_beds','er_visits','inpatient_beds_used_covid']:
        df[col] = pd.to_numeric(df[col], errors='coerce')
    keep = ['hospital_pk','hospital_name','state','county','collection_date','staffed_beds','er_visits','inpatient_beds_used_covid']
    upsert_dataframe(df[keep], "raw.hhs_facility")

with DAG(
    dag_id="hhs_facility_kings",
    description="Pull HHS facility hospital/ED metrics for Kings County, NY",
    start_date=datetime(2025,1,1),
    schedule="15 11 * * *",
    catchup=False,
    default_args={"retries": 1, "retry_delay": timedelta(minutes=5)},
    tags=["hhs","hospital","nowcast"],
) as dag:
    t = PythonOperator(task_id="fetch_hhs_facility", python_callable=fetch_hhs)
