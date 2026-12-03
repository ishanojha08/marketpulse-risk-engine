#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
for topic in market.ticks portfolio.fills market.bars portfolio.flow portfolio.positions market.quarantine; do
    echo "Creating topic $topic (safe if already present)"
    docker compose exec -T redpanda rpk topic create "$topic" --partitions 3 --replicas 1 || \
      docker compose exec -T redpanda rpk topic list | grep -F "$topic" >/dev/null
 done
 echo "Topics provisioned. Start Flink SQL with: make start-flink"
