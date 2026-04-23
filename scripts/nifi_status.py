import requests
from pprint import pprint

r = requests.get('http://nifi:8090/nifi-api/flow/process-groups/root/status?recursive=true').json()
for p in r['processGroupStatus']['aggregateSnapshot']['processorStatusSnapshots']:
    s = p['processorStatusSnapshot']
    print(f"--- {s['name']} ---")
    keys = ['runStatus', 'flowFilesIn', 'flowFilesOut', 'input', 'output',
            'tasks', 'bytesIn', 'bytesOut', 'activeThreadCount']
    for k in keys:
        if k in s:
            print(f"  {k} = {s[k]}")
