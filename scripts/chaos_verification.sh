#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "${BASH_SOURCE[0]}")/.."
: "${CHAOS_TICKS:=300000}"
: "${CHAOS_PACE:=4000}"
: "${CHAOS_TIMEOUT:=900}"
command -v docker >/dev/null || { echo 'Docker Engine is required' >&2; exit 2; }
mkdir -p artifacts
python scripts/check_flink_status.py --require-running
# Wait until Flink has at least one completed checkpoint. Failure to capture
# checkpoints invalidates the recovery experiment.
job_id="$(python - <<'PY'
import json, urllib.request
with urllib.request.urlopen('http://localhost:8081/jobs/overview', timeout=15) as r:
  data=json.load(r)
running=[j for j in data.get('jobs',[]) if j.get('state')=='RUNNING']
if len(running)!=1: raise SystemExit('Expected one RUNNING Flink job')
print(running[0]['jid'])
PY
)"
# Publish events in the background at bounded rate so a worker can be killed
# while processing is active, rather than after the workload has completed.
python -m marketpulse.cli publish --ticks "$CHAOS_TICKS" --pace "$CHAOS_PACE" \
  > artifacts/chaos_producer.json &
producer_pid=$!
trap 'kill "$producer_pid" 2>/dev/null || true' EXIT
sleep 25
checkpoint_report="$(curl -fsS "http://localhost:8081/jobs/${job_id}/checkpoints")"
if ! python -c 'import json,sys; d=json.load(sys.stdin); assert d.get("counts",{}).get("completed",0)>=1' <<<"$checkpoint_report"; then
  echo 'No successful checkpoint before worker disruption; recovery claim not valid' >&2
  exit 3
fi
echo 'A completed Flink checkpoint exists; restarting taskmanager during stream.'
docker compose restart flink-taskmanager
wait "$producer_pid"
trap - EXIT
sleep 15
python scripts/check_flink_status.py --require-running
python scripts/verify_distributed.py --ticks "$CHAOS_TICKS" --duplicates 0 \
  --timeout "$CHAOS_TIMEOUT" --output artifacts/chaos_post_recovery_compare.json
python - "$job_id" <<'PY'
import json,sys,urllib.request
from datetime import datetime,timezone
from pathlib import Path
jid=sys.argv[1]
with urllib.request.urlopen('http://localhost:8081/jobs/'+jid+'/checkpoints',timeout=15) as r:
 d=json.load(r)
comparison=json.loads(Path('artifacts/chaos_post_recovery_compare.json').read_text())
status={"kind":"flink_worker_checkpoint_recovery_evidence","verified":bool(comparison.get('passed')),
        "job_id":jid,"flink_completed_checkpoints":d.get('counts',{}).get('completed',0),
        "post_recovery_integrity_passed":comparison.get('passed'),
        "recorded_at_utc":datetime.now(timezone.utc).isoformat(),
        "note":"Valid only for this actual Docker run; does not establish every failure mode."}
Path('artifacts/chaos_evidence.json').write_text(json.dumps(status,indent=2)+'\n')
print(json.dumps(status,indent=2))
if not(status['verified'] and status['flink_completed_checkpoints']>=1):sys.exit(1)
PY
