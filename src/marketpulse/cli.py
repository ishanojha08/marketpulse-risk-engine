"""Entrypoint for deterministic synthetic replay, local validation, and Kafka loads."""
from __future__ import annotations
import argparse
import json
from pathlib import Path
from .benchmark import benchmark_reference
from .generator import Workload, generate_events
from .producer import publish, read_jsonl, save_jsonl
from .reference import ReferenceEngine


def build_parser() -> argparse.ArgumentParser:
    p = argparse.ArgumentParser(prog="marketpulse", description="Synthetic market CDC and risk analytics")
    commands = p.add_subparsers(dest="command", required=True)
    for name in ("generate", "publish", "reference"):
        cmd = commands.add_parser(name)
        cmd.add_argument("--ticks", type=int, default=10000)
        cmd.add_argument("--seed", type=int, default=42)
        cmd.add_argument("--fill-every", type=int, default=7)
        cmd.add_argument("--late-rate", type=float, default=0.01)
        cmd.add_argument("--duplicate-rate", type=float, default=0.0)
        cmd.add_argument("--input", help="Replay pre-generated JSONL rather than generating events")
        cmd.add_argument("--output", help="Write JSONL or reference JSON, depending on command")
        if name == "publish":
            cmd.add_argument("--broker", default=None)
            cmd.add_argument("--pace", type=float, default=0)
    bench = commands.add_parser("benchmark-reference")
    bench.add_argument("--ticks", type=int, default=100000)
    bench.add_argument("--seed", type=int, default=42)
    bench.add_argument("--output", default="artifacts/reference_benchmark.json")
    return p


def main(argv=None):
    args = build_parser().parse_args(argv)
    if args.command == "benchmark-reference":
        report = benchmark_reference(args.ticks, args.seed, args.output)
        print(json.dumps(report, indent=2)); return
    source = (read_jsonl(args.input) if args.input else
              generate_events(Workload(seed=args.seed, ticks=args.ticks,
                         fill_every=args.fill_every, late_probability=args.late_rate,
                         duplicate_probability=args.duplicate_rate)))
    if args.command == "generate":
        output = args.output or "artifacts/sample_events.jsonl"
        print(json.dumps({"path": output, "counts": save_jsonl(source, output)}, indent=2)); return
    if args.command == "publish":
        print(json.dumps(publish(source, broker=args.broker, pace_per_second=args.pace), indent=2)); return
    if args.command == "reference":
        snapshot = ReferenceEngine().consume(source).snapshot()
        output = args.output or "artifacts/reference_snapshot.json"
        path=Path(output);path.parent.mkdir(parents=True,exist_ok=True)
        path.write_text(json.dumps(snapshot, indent=2) + "\n")
        print(json.dumps({"path": output, "stats": snapshot["stats"],
                          "bars": len(snapshot["market_bars"]),
                          "flows": len(snapshot["portfolio_flow"])} ,indent=2))

if __name__ == "__main__":
    main()
