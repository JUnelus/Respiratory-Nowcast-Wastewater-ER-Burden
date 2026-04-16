import os, logging
logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(message)s')
os.environ.update({
    'POSTGRES_USER':'nowcast','POSTGRES_PASSWORD':'nowcast',
    'POSTGRES_DB':'nowcast','POSTGRES_HOST':'localhost','POSTGRES_PORT':'5432',
    'STATE_ABBR':'NY','COUNTY_FIPS':'36047','COUNTY_NAME':'Kings',
    'CDC_JURISDICTION':'New York',
    'TRENDS_GEO':'US-NY','TRENDS_KEYWORDS':'fever,cough,flu symptoms',
})
from ingest import fetch_cdc, fetch_hhs, fetch_trends

print("=== CDC NWSS ===")
try:
    fetch_cdc()
    print("CDC OK")
except Exception as e:
    print(f"CDC FAILED: {e}")

print("=== HHS Hospital ===")
try:
    fetch_hhs()
    print("HHS OK")
except Exception as e:
    print(f"HHS FAILED: {e}")

print("=== Google Trends ===")
try:
    fetch_trends()
    print("Trends OK")
except Exception as e:
    print(f"Trends FAILED: {e}")

print("=== All ingestion done ===")

