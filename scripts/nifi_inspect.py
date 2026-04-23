"""Inspect a processor's real property keys by reading its descriptor."""
import sys
import requests

root = 'http://nifi:8090/nifi-api'
name = sys.argv[1] if len(sys.argv) > 1 else 'OS_JoltTransformJSON'

r = requests.get(f'{root}/process-groups/root/processors').json()
for p in r['processors']:
    if p['component']['name'] == name:
        cfg = p['component']['config']
        print(f"=== {name} properties (descriptors) ===")
        for k, d in cfg['descriptors'].items():
            print(f"  {k:<40} | displayName='{d.get('displayName')}' | sensitive={d.get('sensitive')}")
        print()
        print(f"=== {name} current property values ===")
        for k, v in (cfg.get('properties') or {}).items():
            vp = ('***' if 'password' in k.lower() else str(v)[:60])
            print(f"  {k:<40} = {vp}")
        break
