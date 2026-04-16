import os
from fastapi import FastAPI, HTTPException
from pydantic import BaseModel
import pandas as pd
from sqlalchemy import create_engine, text

DATABASE_URL = os.getenv("DATABASE_URL", "postgresql://nowcast:nowcast@localhost:5432/nowcast")
engine = create_engine(DATABASE_URL, future=True)

STATE = os.getenv("STATE_ABBR", "NY")
COUNTY = os.getenv("COUNTY_NAME", "Kings")

app = FastAPI(title="Respiratory Nowcast API", version="0.1.0")

class Nowcast(BaseModel):
    date: str
    county_fips: str
    ww_z: float | None
    ed_z: float | None
    trends_z: float | None
    composite_score: float | None

@app.get("/health")
def health():
    with engine.connect() as conn:
        conn.execute(text("SELECT 1"))
    return {"status": "ok"}

@app.get("/nowcast", response_model=list[Nowcast])
def get_nowcast(county: str = COUNTY, days: int = 30):
    """Return most recent nowcast rows for a county (default Kings)."""
    query = text(f"""
        SELECT to_char(date, 'YYYY-MM-DD') as date,
               county_fips,
               ww_z, ed_z, trends_z, composite_score
        FROM mart.f_nowcast
        WHERE county_fips = '36047' OR lower(county_name) = lower(:county)
        ORDER BY date DESC
        LIMIT :limit
    """)
    with engine.connect() as conn:
        df = pd.read_sql(query, conn, params={"county": county, "limit": days})
    if df.empty:
        raise HTTPException(status_code=404, detail="No nowcast rows found (run dbt first).")
    return df.to_dict(orient="records")
