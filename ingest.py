"""
ingest.py
---------
Pure ingestion functions extracted from the Airflow DAG files.
No Airflow imports — safe to run standalone.
"""
from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta

import pandas as pd
import psycopg2
import psycopg2.extras
import requests

log = logging.getLogger(__name__)

# ── DB helpers ────────────────────────────────────────────────────────────────
def _pg():
    return psycopg2.connect(
        dbname=os.environ.get("POSTGRES_DB", "nowcast"),
        user=os.environ.get("POSTGRES_USER", "nowcast"),
        password=os.environ.get("POSTGRES_PASSWORD", "nowcast"),
        host=os.environ.get("POSTGRES_HOST", "localhost"),
        port=int(os.environ.get("POSTGRES_PORT", "5432")),
    )


# ── CDC NWSS ──────────────────────────────────────────────────────────────────
def fetch_cdc():
    """Pull CDC NWSS wastewater percentile data and load to raw.cdc_nwss.

    Real column names (dataset 2ew6-ywp6, probed 2026-04-15):
      wwtp_jurisdiction, wwtp_id, county_fips, population_served,
      date_start, date_end, percentile
    """
    CDC_DATASET  = "2ew6-ywp6"
    CDC_BASE     = "https://data.cdc.gov/resource"
    JURISDICTION = os.environ.get("CDC_JURISDICTION", "New York")
    COUNTY_FIPS  = os.environ.get("COUNTY_FIPS", "36047")
    TOKEN        = os.environ.get("SOCRATA_APP_TOKEN")

    headers = {"Accept": "application/json"}
    if TOKEN:
        headers["X-App-Token"] = TOKEN

    since = (datetime.utcnow() - timedelta(days=730)).strftime("%Y-%m-%dT00:00:00")  # 2 years
    params = {
        "$limit": 50000,
        "$where": (
            f"county_fips='{COUNTY_FIPS}'"
            f" AND date_end >= '{since}'"
        ),
    }
    url = f"{CDC_BASE}/{CDC_DATASET}.json"
    log.info("GET %s", url)
    r = requests.get(url, headers=headers, params=params, timeout=60)
    r.raise_for_status()
    data = r.json()
    if not data:
        log.warning("No CDC NWSS rows returned for county_fips=%s — trying jurisdiction-only.", COUNTY_FIPS)
        params["$where"] = (
            f"wwtp_jurisdiction='{JURISDICTION}'"
            f" AND date_end >= '{since}'"
        )
        r = requests.get(url, headers=headers, params=params, timeout=60)
        r.raise_for_status()
        data = r.json()
    if not data:
        log.warning("Still no CDC NWSS rows returned.")
        return

    df = pd.DataFrame(data)
    # Map actual API fields → our schema
    df["site_id"]             = df.get("wwtp_id",          pd.Series(dtype=str))
    df["sample_collect_date"] = pd.to_datetime(df.get("date_end", df.get("date_start")), errors="coerce").dt.date
    df["state"]               = df.get("wwtp_jurisdiction", pd.Series(dtype=str))
    df["percentile_7d"] = pd.to_numeric(df.get("percentile", None), errors="coerce")
    df.loc[df["percentile_7d"] >= 999, "percentile_7d"] = None  # drop sentinel values
    df["flow_rate_mgd"]       = None
    df["population_served"]   = pd.to_numeric(df.get("population_served", None), errors="coerce")
    if "county_fips" not in df.columns:
        df["county_fips"] = COUNTY_FIPS

    keep = ["site_id", "sample_collect_date", "county_fips", "state",
            "percentile_7d", "flow_rate_mgd", "population_served"]

    conn = _pg()
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS raw.cdc_nwss (
            site_id TEXT,
            sample_collect_date DATE,
            county_fips TEXT,
            state TEXT,
            percentile_7d NUMERIC,
            flow_rate_mgd NUMERIC,
            population_served INTEGER,
            created_at TIMESTAMP DEFAULT NOW()
        );
    """)
    cur.execute("TRUNCATE raw.cdc_nwss;")
    rows = list(df[keep].itertuples(index=False, name=None))
    psycopg2.extras.execute_batch(cur, """
        INSERT INTO raw.cdc_nwss
            (site_id, sample_collect_date, county_fips, state, percentile_7d, flow_rate_mgd, population_served)
        VALUES (%s,%s,%s,%s,%s,%s,%s);
    """, rows)
    cur.close(); conn.close()
    log.info("CDC NWSS: %d rows loaded", len(rows))


# ── HHS Hospital / ED ─────────────────────────────────────────────────────────
def fetch_hhs():
    """Pull HHS facility hospital/ED data and load to raw.hhs_facility.

    Real column names (dataset anag-cw7u, probed 2026-04-15):
      hospital_pk, collection_week, state, fips_code, hospital_name,
      total_beds_7_day_avg, previous_day_total_ed_visits_7_day_sum,
      inpatient_beds_used_covid_7_day_avg
    """
    HHS_DATASET = "anag-cw7u"
    BASE        = "https://healthdata.gov/resource"
    STATE       = os.environ.get("STATE_ABBR", "NY")
    FIPS        = os.environ.get("COUNTY_FIPS", "36047")
    TOKEN       = os.environ.get("SOCRATA_APP_TOKEN")

    headers = {"Accept": "application/json"}
    if TOKEN:
        headers["X-App-Token"] = TOKEN

    since = (datetime.utcnow() - timedelta(days=1095)).strftime("%Y-%m-%d")  # 3 years
    params = {
        "$limit": 50000,
        "$select": ",".join([
            "hospital_pk",
            "hospital_name",
            "state",
            "fips_code",
            "collection_week",
            "total_beds_7_day_avg",
            "previous_day_total_ed_visits_7_day_sum",
            "inpatient_beds_used_covid_7_day_avg",
        ]),
        "$where": f"state='{STATE}' AND fips_code='{FIPS}' AND collection_week >= '{since}'",
    }
    url = f"{BASE}/{HHS_DATASET}.json"
    log.info("GET %s", url)
    r = requests.get(url, headers=headers, params=params, timeout=60)
    r.raise_for_status()
    data = r.json()
    if not data:
        log.warning("No HHS rows returned for fips=%s — trying state-only filter.", FIPS)
        params["$where"] = f"state='{STATE}' AND collection_week >= '{since}'"
        r = requests.get(url, headers=headers, params=params, timeout=60)
        r.raise_for_status()
        data = r.json()
    if not data:
        log.warning("No HHS rows returned.")
        return

    df = pd.DataFrame(data)
    df.rename(columns={
        "fips_code":                              "county",
        "collection_week":                        "collection_date",
        "total_beds_7_day_avg":                   "staffed_beds",
        "previous_day_total_ed_visits_7_day_sum": "er_visits",
        "inpatient_beds_used_covid_7_day_avg":    "inpatient_beds_used_covid",
    }, inplace=True)

    df["collection_date"] = pd.to_datetime(df["collection_date"], errors="coerce").dt.date
    for col in ["staffed_beds", "er_visits", "inpatient_beds_used_covid"]:
        if col not in df.columns:
            df[col] = None
        df[col] = pd.to_numeric(df[col], errors="coerce")
    if "county" not in df.columns:
        df["county"] = FIPS

    keep = ["hospital_pk", "hospital_name", "state", "county",
            "collection_date", "staffed_beds", "er_visits", "inpatient_beds_used_covid"]
    for k in keep:
        if k not in df.columns:
            df[k] = None

    conn = _pg()
    conn.autocommit = True
    cur = conn.cursor()
    cur.execute("CREATE SCHEMA IF NOT EXISTS raw;")
    cur.execute("""
        CREATE TABLE IF NOT EXISTS raw.hhs_facility (
            hospital_pk TEXT,
            hospital_name TEXT,
            state TEXT,
            county TEXT,
            collection_date DATE,
            staffed_beds NUMERIC,
            er_visits NUMERIC,
            inpatient_beds_used_covid NUMERIC,
            created_at TIMESTAMP DEFAULT NOW()
        );
    """)
    cur.execute("TRUNCATE raw.hhs_facility;")
    rows = list(df[keep].itertuples(index=False, name=None))
    psycopg2.extras.execute_batch(cur, """
        INSERT INTO raw.hhs_facility
            (hospital_pk,hospital_name,state,county,collection_date,staffed_beds,er_visits,inpatient_beds_used_covid)
        VALUES (%s,%s,%s,%s,%s,%s,%s,%s);
    """, rows)
    cur.close(); conn.close()
    log.info("HHS Facility: %d rows loaded", len(rows))


# ── Google Trends ─────────────────────────────────────────────────────────────
def fetch_trends():
    """Pull Google Trends for respiratory keywords and load to raw.google_trends."""
    from pytrends.request import TrendReq

    KEYWORDS = [k.strip() for k in os.environ.get("TRENDS_KEYWORDS", "fever,cough,flu symptoms").split(",")]
    GEO      = os.environ.get("TRENDS_GEO", "US-NY")

    pytrends = TrendReq(hl="en-US", tz=0)
    df_all = []
    for kw in KEYWORDS:
        log.info("Fetching Google Trends for '%s' geo=%s", kw, GEO)
        pytrends.build_payload([kw], timeframe="today 3-m", geo=GEO, gprop="")
        data = pytrends.interest_over_time()
        if data.empty:
            log.warning("No Trends data for '%s'", kw)
            continue
        data = data.reset_index()[["date", kw]].rename(columns={kw: "interest"})
        data["keyword"] = kw
        df_all.append(data[["date", "keyword", "interest"]])

    if not df_all:
        log.warning("No Google Trends data retrieved.")
        return

    df = pd.concat(df_all, ignore_index=True)

    conn = _pg()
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
    psycopg2.extras.execute_batch(
        cur,
        "INSERT INTO raw.google_trends (date, keyword, interest) VALUES (%s,%s,%s);",
        rows,
    )
    cur.close(); conn.close()
    log.info("Google Trends: %d rows loaded", len(rows))







