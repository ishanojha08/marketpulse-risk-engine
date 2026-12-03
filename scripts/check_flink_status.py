#!/usr/bin/env python3
from __future__ import annotations
import argparse
import json
import sys
import urllib.request

def main():
    p=argparse.ArgumentParser();p.add_argument('--require-running',action='store_true');a=p.parse_args()
    with urllib.request.urlopen('http://localhost:8081/jobs/overview', timeout=10) as r:
        data=json.load(r)
    states={job.get('jid','?'):job.get('state','?') for job in data.get('jobs',[])}
    print(json.dumps(states,indent=2))
    return 0 if (not a.require_running or 'RUNNING' in states.values()) else 1

if __name__=='__main__': sys.exit(main())
