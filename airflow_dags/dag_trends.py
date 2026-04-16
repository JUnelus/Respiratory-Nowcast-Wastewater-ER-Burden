from __future__ import annotations
import os
from datetime import datetime, timedelta
import pandas as pd, psycopg2
from airflow import DAG
try:
    from airflow.providers.standard.operators.python import PythonOperator
except ImportError:
    from airflow.operators.python import PythonOperator
from pytrends.request import TrendReq

PG_USER = os.getenv("POSTGRES_USER", "nowcast")
PG_PWD = os.getenv("POSTGRES_PASSWORD", "nowcast")
PG_DB = os.getenv("POSTGRES_DB", "nowcast")
PG_HOST = os.getenv("POSTGRES_HOST", "postgres")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))

KEYWORDS = [k.strip() for k in os.getenv("TRENDS_KEYWORDS", "fever,cough,flu symptoms").split(",")]
GEO = os.getenv("TRENDS_GEO", "US-NY")  # state-level

def store(df: pd.DataFrame):
    import psycopg2.extras
    conn = psycopg2.connect(dbname=PG_DB, user=PG_USER, password=PG_PWD, host=PG_HOST, port=PG_PORT)
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS raw.google_trends (
            date DATE,
            keyword TEXT,
            interest INTEGER
        );
    """)
    cur.execute("TRUNCATE raw.google_trends;")
    rows = list(df.itertuples(index=False, name=None))
    psycopg2.extras.execute_batch(cur, "INSERT INTO raw.google_trends (date, keyword, interest) VALUES (%s,%s,%s);", rows)
    cur.close(); conn.close()

def fetch_trends(**_):
    pytrends = TrendReq(hl='en-US', tz=0)  # anonymous
    df_all = []
    for kw in KEYWORDS:
        pytrends.build_payload([kw], timeframe='today 3-m', geo=GEO, gprop='')
        data = pytrends.interest_over_time()
        if data.empty:
            continue
        data = data.reset_index()[['date', kw]].rename(columns={kw: 'interest'})
        data['keyword'] = kw
        df_all.append(data[['date','keyword','interest']])
    if not df_all:
        return
    df = pd.concat(df_all, ignore_index=True)
    store(df)

with DAG(
    dag_id="trends_state",
    description="State-level Google Trends for respiratory symptoms",
    start_date=datetime(2025,1,1),
    schedule="30 11 * * *",
    catchup=False,
    tags=["trends","nowcast"],
) as dag:
    t = PythonOperator(task_id="fetch_trends", python_callable=fetch_trends)
