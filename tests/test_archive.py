import gzip
import json
import pytest
from marketpulse.archive import archive,verify_archive
from marketpulse.generator import Workload,generate_events
from marketpulse.producer import save_jsonl


def test_archive_and_verify(tmp_path):
    source=tmp_path/'input.jsonl'
    events=list(generate_events(Workload(ticks=50,seed=9)))
    save_jsonl(events,source)
    out=tmp_path/'archive'
    manifest=archive(source,out,batch_size=8)
    assert manifest['total_records']==len(events)
    assert len(manifest['parts'])>8
    assert verify_archive(out)['records']==len(events)
    path=out/manifest['parts'][0]['path']
    with gzip.open(path,'rt') as f:
        assert json.loads(f.readline())['type'] in ('tick','fill')


def test_archive_tampering_detected(tmp_path):
    source=tmp_path/'source.jsonl'
    save_jsonl(generate_events(Workload(ticks=5)),source)
    out=tmp_path/'arch';manifest=archive(source,out)
    (out/manifest['parts'][0]['path']).write_bytes(b'tampered')
    with pytest.raises(ValueError,match='changed'):
        verify_archive(out)


def test_bad_batch_size_rejected(tmp_path):
    with pytest.raises(ValueError):
        archive(tmp_path/'missing',tmp_path/'out',batch_size=0)


def test_empty_archive(tmp_path):
    p=tmp_path/'empty.jsonl';p.write_text('')
    m=archive(p,tmp_path/'out')
    assert m['total_records']==0
    assert verify_archive(tmp_path/'out')['records']==0


def test_bad_partition_rejected(tmp_path):
    p=tmp_path/'input.jsonl';p.write_text(json.dumps({'type':'tick','symbol':'../../foo','event_time_ms':123})+'\n')
    with pytest.raises(ValueError,match='unsafe'):
        archive(p,tmp_path/'out')
