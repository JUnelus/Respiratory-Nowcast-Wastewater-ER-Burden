import os
import pandas as pd
import psycopg2
from datetime import datetime, timedelta

PG_USER = os.getenv("POSTGRES_USER", "nowcast")
PG_PWD = os.getenv("POSTGRES_PASSWORD", "nowcast")
PG_DB = os.getenv("POSTGRES_DB", "nowcast")
PG_HOST = os.getenv("POSTGRES_HOST", "localhost")
PG_PORT = int(os.getenv("POSTGRES_PORT", "5432"))

def main():
    conn = psycopg2.connect(dbname=PG_DB, user=PG_USER, password=PG_PWD, host=PG_HOST, port=PG_PORT)
    cur = conn.cursor()
    cur.execute("select max(sample_collect_date) from raw.cdc_nwss;")
    max_date = cur.fetchone()[0]
    assert max_date is not None, "No CDC data loaded"
    assert max_date >= (datetime.utcnow().date() - timedelta(days=7)), f"CDC data stale: {max_date}"
    print("✅ Recency check passed: CDC data fresh through", max_date)
    cur.close(); conn.close()

if __name__ == "__main__":
    main()
