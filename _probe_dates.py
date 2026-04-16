import requests, json

# Check CDC max date for NY
print("=== CDC NWSS ===")
r = requests.get('https://data.cdc.gov/resource/2ew6-ywp6.json',
    params={'$limit':5, '$where':"wwtp_jurisdiction='New York'",
            '$order':'date_end DESC'}, timeout=30)
print('status:', r.status_code)
data = r.json()
for row in data:
    print(f"  wwtp_id={row.get('wwtp_id')} county_fips={row.get('county_fips')} date_end={row.get('date_end')} percentile={row.get('percentile')}")

print()
print("=== HHS Hospital ===")
r2 = requests.get('https://healthdata.gov/resource/anag-cw7u.json',
    params={'$limit':5, '$where':"state='NY' AND fips_code='36047'",
            '$order':'collection_week DESC'}, timeout=30)
print('status:', r2.status_code)
data2 = r2.json()
for row in data2:
    print(f"  hospital={row.get('hospital_name')} week={row.get('collection_week')} fips={row.get('fips_code')}")
if not data2:
    print("No NY 36047 HHS data. Trying state only...")
    r3 = requests.get('https://healthdata.gov/resource/anag-cw7u.json',
        params={'$limit':3, '$where':"state='NY'", '$order':'collection_week DESC'}, timeout=30)
    data3 = r3.json()
    for row in data3:
        print(f"  hospital={row.get('hospital_name')} week={row.get('collection_week')} fips={row.get('fips_code')}")

