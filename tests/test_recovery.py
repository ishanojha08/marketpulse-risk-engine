"""Persistence, restart equivalence, corruption detection and financial audits."""
from __future__ import annotations
import json
from pathlib import Path
import random
import pytest

from marketpulse.generator import Workload, generate_events
from marketpulse.reference import ReferenceEngine
from marketpulse.recovery import CheckpointError, load_checkpoint, save_checkpoint


def records(seed=17, ticks=700):
    return list(generate_events(Workload(seed=seed, ticks=ticks,
                                        late_probability=.04, duplicate_probability=.08)))


@pytest.mark.parametrize('split', [0, 1, 17, 173, 510, 700])
def test_checkpoint_restart_is_identical_to_uninterrupted(tmp_path, split):
    events = records()
    split = min(split, len(events))
    expected = ReferenceEngine().consume(events).snapshot()
    runner = ReferenceEngine().consume(events[:split])
    report = save_checkpoint(runner, tmp_path/'checkpoint.json')
    assert len(report['sha256']) == 64
    resumed = load_checkpoint(tmp_path/'checkpoint.json')
    resumed.consume(events[split:])
    assert resumed.snapshot() == expected


def test_checkpoint_roundtrip_empty_state(tmp_path):
    path = tmp_path/'empty.json'
    save_checkpoint(ReferenceEngine(), path)
    assert load_checkpoint(path).snapshot() == ReferenceEngine().snapshot()


def test_checkpoint_roundtrip_quarantine(tmp_path):
    events = records(ticks=20)
    bad = dict(events[0]); bad['price_units'] = 0
    events.insert(5, bad)
    runner = ReferenceEngine().consume(events)
    save_checkpoint(runner, tmp_path/'failed.json')
    assert load_checkpoint(tmp_path/'failed.json').snapshot() == runner.snapshot()


def test_checkpoint_corruption_fails_closed(tmp_path):
    path = tmp_path/'checkpoint.json'
    save_checkpoint(ReferenceEngine().consume(records()), path)
    payload = json.loads(path.read_text())
    payload['payload']['stats']['accepted_ticks'] += 1
    path.write_text(json.dumps(payload))
    with pytest.raises(CheckpointError, match='checksum mismatch'):
        load_checkpoint(path)


def test_checkpoint_corruption_with_recomputed_hash_still_fails(tmp_path):
    from hashlib import sha256
    path = tmp_path/'checkpoint.json'
    save_checkpoint(ReferenceEngine().consume(records()), path)
    obj = json.loads(path.read_text())
    obj['payload']['stats']['accepted_ticks'] += 1
    from marketpulse.recovery import _canonical
    obj['sha256'] = sha256(_canonical(obj['payload'])).hexdigest()
    path.write_text(json.dumps(obj))
    with pytest.raises(CheckpointError, match='bar event counts inconsistent'):
        load_checkpoint(path)


def test_truncated_checkpoint_rejected(tmp_path):
    path = tmp_path/'checkpoint.json'
    path.write_text('{"format": "marketpulse')
    with pytest.raises(CheckpointError):
        load_checkpoint(path)


def test_no_temporary_files_left_after_success(tmp_path):
    target = tmp_path/'state.json'
    save_checkpoint(ReferenceEngine().consume(records()), target)
    save_checkpoint(ReferenceEngine().consume(records(seed=44)), target)
    assert len(list(tmp_path.iterdir())) == 1


def test_fuzzed_restart_points(tmp_path):
    for seed in (1, 8, 42, 97):
        events = records(seed=seed, ticks=1000)
        expected = ReferenceEngine().consume(events).snapshot()
        rng = random.Random(seed)
        for i in range(5):
            split = rng.randrange(len(events)+1)
            runner = ReferenceEngine().consume(events[:split])
            checkpoint = tmp_path/'state.json'
            save_checkpoint(runner, checkpoint)
            assert load_checkpoint(checkpoint).consume(events[split:]).snapshot() == expected
