#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
: "${TICKS:=100000}"
# This is a PRODUCER throughput measurement, not Flink p95 latency.
mkdir -p artifacts
python -m marketpulse.cli publish --ticks "$TICKS" | tee artifacts/producer_benchmark.json
