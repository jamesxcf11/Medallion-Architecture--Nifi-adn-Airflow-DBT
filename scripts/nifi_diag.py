import requests

root = 'http://nifi:8090/nifi-api'

# Validation errors per processor
r = requests.get(f'{root}/process-groups/root/processors').json()
for p in r['processors']:
    c = p['component']
    if c.get('validationStatus') != 'VALID':
        print(f"=== {c['name']} [{c.get('validationStatus')}] ===")
        for e in c.get('validationErrors') or []:
            print(f"  - {e}")
        print()

# Bulletin board (recent error messages)
print("=== Recent bulletins ===")
b = requests.get(f'{root}/flow/bulletin-board').json()
for item in b.get('bulletinBoard', {}).get('bulletins', [])[-20:]:
    bb = item.get('bulletin', {})
    print(f"[{bb.get('level')}] {bb.get('sourceName')}: {bb.get('message')[:200]}")
