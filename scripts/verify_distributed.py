#!/usr/bin/env python3
"""Fail-closed comparator for completed Flink event-time windows and ClickHouse.

Run after publishing the same deterministic workload to an EMPTY broker.
All comparison fields use integer fixed-point values, not floats.
"""
from __future__ import annotations
import argparse
import json
import os
import sys
import time
from pathlib import Path
from marketpulse.client import ClickHouseClient, AnalyticsUnavailable
from marketpulse.generator import Workload, generate_events
from marketpulse.reference import ReferenceEngine

BAR_FIELDS = ("trade_count", "total_volume", "notional_units", "low_price_units", "high_price_units")
FLOW_FIELDS = ("fill_count", "gross_notional_units", "net_cash_flow_units", "net_quantity", "limit_breached")
POSITION_FIELDS = ("net_quantity", "cumulative_net_cash_flow_units", "fill_count")


def as_int(value):
    if isinstance(value, bool):
        return int(value)
    return int(value)


def index_rows(rows, *, kind):
    fields = BAR_FIELDS if kind == "bar" else FLOW_FIELDS
    indexed = {}
    for row in rows:
        key = ((row["symbol"], as_int(row["window_start_ms"])) if kind == "bar"
               else (row["portfolio_id"], row["symbol"], as_int(row["window_start_ms"])))
        if key in indexed:
            raise AssertionError(f"duplicate ClickHouse row for key {key}")
        indexed[key] = {f: as_int(row[f]) for f in fields}
    return indexed


def compare_windows(reference, observed, *, kind, cutoff_ms):
    fields = BAR_FIELDS if kind == "bar" else FLOW_FIELDS
    if kind == "bar":
        keyfn=lambda x: (x["symbol"], x["window_start_ms"])
        source=reference["market_bars"]
    else:
        keyfn=lambda x: (x["portfolio_id"], x["symbol"], x["window_start_ms"])
        source=reference["portfolio_flow"]
    expected = {keyfn(x): {f: as_int(x[f]) for f in fields}
                for x in source if x["window_end_ms"] <= cutoff_ms}
    observed_map = index_rows([x for x in observed if as_int(x["window_end_ms"]) <= cutoff_ms], kind=kind)
    missing = set(expected)-set(observed_map)
    extra = set(observed_map)-set(expected)
    mismatches = [(k, expected[k], observed_map[k]) for k in expected.keys() & observed_map.keys()
                  if expected[k] != observed_map[k]]
    result={"expected_windows": len(expected), "actual_windows": len(observed_map),
            "missing_count": len(missing), "extra_count": len(extra),
            "mismatch_count": len(mismatches),
            "missing_examples": [str(k) for k in sorted(missing)[:5]],
            "extra_examples": [str(k) for k in sorted(extra)[:5]],
            "mismatch_examples": [{"key": str(k), "expected": a, "actual": b}
                                  for k,a,b in mismatches[:3]]}
    result["passed"] = (bool(expected) and not missing and not extra and not mismatches)
    return result



def compare_positions(reference, observed):
    expected = {(p["portfolio_id"], p["symbol"]):
                {f: as_int(p[f]) for f in POSITION_FIELDS}
                for p in reference["portfolio_positions"]}
    actual = {}
    for p in observed:
        key=(p["portfolio_id"],p["symbol"])
        if key in actual:
            raise AssertionError(f"duplicate ClickHouse position {key}")
        actual[key]={f:as_int(p[f]) for f in POSITION_FIELDS}
    missing=set(expected)-set(actual)
    extra=set(actual)-set(expected)
    mismatches=[k for k in expected.keys() & actual.keys() if expected[k]!=actual[k]]
    return {"passed":bool(expected) and not missing and not extra and not mismatches,
            "expected":len(expected),"actual":len(actual),"missing":len(missing),
            "extra":len(extra),"mismatches":len(mismatches),
            "missing_examples":[str(k) for k in sorted(missing)[:5]],
            "mismatch_examples":[str(k) for k in sorted(mismatches)[:5]]}


def run(*, ticks, seed, fill_every, late_rate, duplicates, timeout, output, cutoff_seconds):
    workload=Workload(ticks=ticks, seed=seed, fill_every=fill_every,
                      late_probability=late_rate, duplicate_probability=duplicates)
    snapshot=ReferenceEngine().consume(generate_events(workload)).snapshot()
    # In streaming systems the last open window may never emit until the watermark
    # advances. Compare only windows well behind the final event-time watermark.
    cutoff = workload.start_time_ms + (ticks-1)*workload.step_ms - cutoff_seconds*1000
    db=ClickHouseClient(timeout=30)
    started=time.monotonic()
    best=None
    while time.monotonic()-started < timeout:
        try:
            bars=db.query("""SELECT symbol,window_start_ms,window_end_ms,trade_count,total_volume,
            notional_units,low_price_units,high_price_units FROM market_bars FINAL""")
            flows=db.query("""SELECT portfolio_id,symbol,window_start_ms,window_end_ms,
            fill_count,gross_notional_units,net_cash_flow_units,net_quantity,limit_breached
            FROM portfolio_flow FINAL""")
            positions=db.query("""SELECT portfolio_id,symbol,net_quantity,
              cumulative_net_cash_flow_units,fill_count FROM portfolio_positions FINAL""")
            bar_result=compare_windows(snapshot,bars,kind="bar",cutoff_ms=cutoff)
            flow_result=compare_windows(snapshot,flows,kind="flow",cutoff_ms=cutoff)
            positions_result=compare_positions(snapshot,positions)
            best={"bars":bar_result,"flows":flow_result,"positions":positions_result}
            if bar_result["passed"] and flow_result["passed"] and positions_result["passed"]:
                break
        except (AnalyticsUnavailable, ValueError) as exc:
            best={"error":str(exc)}
        time.sleep(5)
    passed=bool(best and best.get("bars",{}).get("passed") and best.get("flows",{}).get("passed") and best.get("positions",{}).get("passed"))
    evidence={"passed":passed,"kind":"distributed_clickhouse_vs_python_reference",
              "configuration":{"ticks":ticks,"seed":seed,"fill_every":fill_every,
                               "late_rate":late_rate,"duplicate_rate":duplicates,
                               "cutoff_seconds":cutoff_seconds},
              "reference_counts":snapshot["stats"],
              "cutoff_ms":cutoff,"results":best,"executed_at_utc":
              __import__("datetime").datetime.now(__import__("datetime").timezone.utc).isoformat(),
              "note":"Validates mature completed windows only. Not a fault-tolerance or p95 latency proof."}
    file=Path(output);file.parent.mkdir(parents=True,exist_ok=True)
    file.write_text(json.dumps(evidence,indent=2)+"\n")
    print(json.dumps(evidence,indent=2))
    return 0 if passed else 1


def main(argv=None):
    p=argparse.ArgumentParser()
    p.add_argument("--ticks",type=int,default=12000)
    p.add_argument("--seed",type=int,default=42)
    p.add_argument("--fill-every",type=int,default=7)
    p.add_argument("--late-rate",type=float,default=0.01)
    p.add_argument("--duplicates",type=float,default=0.01)
    p.add_argument("--timeout",type=int,default=240)
    p.add_argument("--cutoff-seconds",type=int,default=90)
    p.add_argument("--output",default="artifacts/distributed_verification.json")
    args=p.parse_args(argv)
    return run(ticks=args.ticks,seed=args.seed,fill_every=args.fill_every,
               late_rate=args.late_rate, duplicates=args.duplicates,timeout=args.timeout,
               cutoff_seconds=args.cutoff_seconds,output=args.output)

if __name__=="__main__":
    sys.exit(main())
