#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
echo 'Checking that a streaming job is RUNNING before disruption'
python scripts/check_flink_status.py --require-running
# Only taskmanager process is restarted; its persistent state is NOT deleted.
# Checkpoint-based restoration needs to be verified via the Flink UI and by
# running verify_distributed.py on the same isolated workload.
docker compose restart flink-taskmanager
sleep 15
python scripts/check_flink_status.py --require-running
echo 'Worker restarted and a job is RUNNING. This alone is NOT proof of exact replay.'
