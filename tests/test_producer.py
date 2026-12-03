import json
import pytest
from marketpulse.producer import save_jsonl,read_jsonl
from marketpulse.generator import Workload,generate_events


def test_round_trip_file(tmp_path):
    rows=list(generate_events(Workload(ticks=100,seed=4)))
    path=tmp_path/'events.jsonl'
    counts=save_jsonl(rows,path)
    assert counts['tick']==100
    assert list(read_jsonl(path))==rows


def test_parent_directory_created(tmp_path):
    target=tmp_path/'nested'/'more'/'test.jsonl'
    save_jsonl([{'type':'tick','symbol':'SPY'}],target)
    assert target.is_file()


def test_invalid_json_rejected_with_line(tmp_path):
    target=tmp_path/'bad.jsonl';target.write_text('{'+'\n')
    with pytest.raises(ValueError,match='line 1'):list(read_jsonl(target))


def test_non_object_json_rejected(tmp_path):
    target=tmp_path/'bad.jsonl';target.write_text('[1,2]\n')
    with pytest.raises(ValueError,match='expected object'):list(read_jsonl(target))
