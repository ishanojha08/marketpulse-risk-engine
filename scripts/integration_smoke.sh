#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
: "${SMOKE_TICKS:=12000}"
: "${SMOKE_TIMEOUT:=300}"
command -v docker >/dev/null || { echo 'Docker is required' >&2; exit 2; }
python -m marketpulse.cli reference --ticks "$SMOKE_TICKS" --duplicate-rate 0.01 --output artifacts/smoke_reference.json
mkdir -p artifacts
# A clean broker and DB are required; fail closed to prevent mixed-run evidence.
if curl -fsS 'http://localhost:8123/?query=SELECT%20count()%20FROM%20market.market_bars' | grep -Ev '^0$'; then
  echo 'ClickHouse contains old bars. Use an isolated clean test environment.' >&2
  exit 3
fi
./scripts/bootstrap.sh
./scripts/submit_flink.sh
# The demo producer is invoked in the Docker network, so Kafka's internal
# advertised address is reachable from the producer container.
docker compose --profile tools run --rm producer \
  python -m marketpulse.cli publish --ticks "$SMOKE_TICKS" --duplicate-rate 0.01
python scripts/verify_distributed.py --ticks "$SMOKE_TICKS" --duplicates 0.01 --timeout "$SMOKE_TIMEOUT"
