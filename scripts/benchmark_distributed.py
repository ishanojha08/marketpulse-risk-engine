#!/usr/bin/env python3
"""Run an ACTUAL Kafka produce -> Flink -> ClickHouse integrity-gated benchmark.

The measured throughput here includes producer time, Flink windowing and
ClickHouse availability until the integrity check passes. It is a conservative
batch-completion rate, NOT steady-state processor rate or p95 event latency.
"""
from __future__ import annotations
import argparse
from datetime import datetime,timezone
import json
from pathlib import Path
import subprocess
import sys
import time
import platform
import os


def main():
    p=argparse.ArgumentParser()
    p.add_argument('--ticks',type=int,default=100000)
    p.add_argument('--seed',type=int,default=42)
    p.add_argument('--timeout',type=int,default=900)
    p.add_argument('--output',default='artifacts/distributed_benchmark.json')
    p.add_argument('--verification-output',default='artifacts/distributed_verification.json')
    a=p.parse_args()
    if a.ticks < 12000:
        p.error('minimum 12000 ticks to produce enough completed windows')
    root=Path(__file__).resolve().parents[1]
    start=time.monotonic()
    result={'kind':'distributed_batch_completion_benchmark','passed':False,
            'started_utc':datetime.now(timezone.utc).isoformat(),
            'hardware':{'cpu_count':os.cpu_count(),'machine':platform.machine(),
                        'platform':platform.platform()},
            'configuration':{'ticks':a.ticks,'seed':a.seed},
            'warning':'Cannot be cited as p95 latency or steady-state Flink throughput.'}
    try:
        proc=subprocess.run([sys.executable,'-m','marketpulse.cli','publish',
                             '--ticks',str(a.ticks),'--seed',str(a.seed)],
                            cwd=root,text=True,capture_output=True,check=True)
        producer=json.loads(proc.stdout)
        result['producer_ack_report']=producer
        verify=subprocess.run([sys.executable,str(root/'scripts/verify_distributed.py'),
                               '--ticks',str(a.ticks),'--seed',str(a.seed),
                               '--late-rate','0.01','--duplicates','0',
                               '--timeout',str(a.timeout),'--output',a.verification_output],
                              cwd=root,text=True,capture_output=True)
        result['verification_exit_status']=verify.returncode
        result['verification_report']=a.verification_output
        result['passed']=verify.returncode==0
        result['total_wall_seconds']=round(time.monotonic()-start,4)
        if result['passed']:
            events=producer['published']
            result['events_verified']=events
            result['verified_batch_completion_events_per_sec']=round(events/result['total_wall_seconds'],2)
    except (subprocess.CalledProcessError,ValueError,KeyError) as exc:
        result['error']=str(exc)
        result['total_wall_seconds']=round(time.monotonic()-start,4)
    path=Path(a.output);path.parent.mkdir(parents=True,exist_ok=True)
    path.write_text(json.dumps(result,indent=2)+'\n')
    print(json.dumps(result,indent=2))
    return 0 if result['passed'] else 1

if __name__=='__main__':
    raise SystemExit(main())
