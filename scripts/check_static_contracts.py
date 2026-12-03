"""Checks expected integration contracts are present (NOT proof of execution)."""
from __future__ import annotations
from pathlib import Path
import json
import sys
ROOT=Path(__file__).resolve().parents[1]
REQUIRED={
 'infra/flink/sql/pipeline.sql':[
   "CREATE TABLE market_ticks", "CREATE TABLE portfolio_fills",
   "ROW_NUMBER() OVER (PARTITION BY event_id ORDER BY proc_time ASC)",
   "WATERMARK FOR event_ts", "INTERVAL '1' MINUTE", "EXECUTE STATEMENT SET",
   "sink.delivery-guarantee", "market.quarantine", "portfolio.positions", "out_positions"],
 'infra/clickhouse/init/001_schema.sql':[
   'ReplacingMergeTree', 'CREATE MATERIALIZED VIEW', 'ENGINE = Kafka',
   'market.market_bars', 'market.portfolio_flow', 'market.portfolio_positions'],
 'compose.yaml':['flink-jobmanager:', 'redpanda:', 'clickhouse:', 'flink-taskmanager:',
                 '127.0.0.1:8000:8000'],
 'web/index.html':['id="chart"','id="portfolio"','id="quarantine"'],
}
errors=[]
for filename,parts in REQUIRED.items():
    p=ROOT/filename
    if not p.is_file():errors.append(f'missing file {filename}');continue
    text=p.read_text()
    for part in parts:
        if part not in text:errors.append(f'{filename}: missing token {part}')
for f in (ROOT/'infra/flink/sql').glob('*.sql'):
    if f.stat().st_size<100:errors.append(f'{f}: SQL suspiciously short')
if errors:
    print(json.dumps({'passed':False,'errors':errors},indent=2));sys.exit(1)
print(json.dumps({'passed':True,'files_checked':len(REQUIRED),
                  'note':'Static presence checks only; not a Docker integration test.'},indent=2))
