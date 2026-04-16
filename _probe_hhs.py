import requests, json
r = requests.get('https://healthdata.gov/resource/anag-cw7u.json', params={'$limit':2}, timeout=30)
print('HHS status:', r.status_code)
data = r.json()
if isinstance(data, list) and data:
    print('columns:', list(data[0].keys()))
    print('sample:', json.dumps(data[0], indent=2)[:1000])
else:
    print('response:', json.dumps(data)[:500])

