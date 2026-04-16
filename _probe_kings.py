import requests

# Check if Kings County (36047) has any CDC NWSS data at all
print("=== CDC Kings County 36047 ===")
r = requests.get('https://data.cdc.gov/resource/2ew6-ywp6.json',
    params={'$limit':5, '$where':"county_fips='36047'",
            '$order':'date_end DESC'}, timeout=30)
data = r.json()
print(f"Rows: {len(data)}")
for row in data:
    print(f"  wwtp_id={row.get('wwtp_id')} date_end={row.get('date_end')} percentile={row.get('percentile')}")

print()
print("=== CDC NY jurisd, any county ===")
r2 = requests.get('https://data.cdc.gov/resource/2ew6-ywp6.json',
    params={'$limit':3, '$where':"wwtp_jurisdiction='New York'",
            '$order':'date_end DESC'}, timeout=30)
data2 = r2.json()
for row in data2:
    print(f"  county_fips={row.get('county_fips')} date_end={row.get('date_end')}")

