#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
# SQL client submits one job with 4 Kafka sinks.
# Re-running on the same nonempty topics creates another job and would produce
# duplicate analytics. Refuse if any jobs are already active.
if command -v curl >/dev/null; then
  active="$(curl -fsS http://localhost:8081/jobs/overview || echo '{}')"
  if echo "$active" | grep -Eq '"state":"(RUNNING|RESTARTING|CREATED|INITIALIZING)"'; then
    echo 'A Flink job is already active; do not submit another instance.' >&2
    exit 1
  fi
fi
docker compose exec -T flink-jobmanager /opt/flink/bin/sql-client.sh -f /opt/flink/sql/pipeline.sql
