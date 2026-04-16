import requests, json
r = requests.get('https://data.cdc.gov/resource/2ew6-ywp6.json', params={'$limit':2}, timeout=30)
print('status:', r.status_code)
data = r.json()
if isinstance(data, list) and data:
    print('columns:', list(data[0].keys()))
    print('sample:', json.dumps(data[0], indent=2)[:800])
else:
    print('response:', json.dumps(data)[:500])

