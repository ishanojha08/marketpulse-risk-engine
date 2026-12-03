import json
from pathlib import Path
from importlib.util import spec_from_file_location,module_from_spec

spec=spec_from_file_location('release_gate',Path(__file__).resolve().parents[1]/'scripts/check_release.py')
mod=module_from_spec(spec);spec.loader.exec_module(mod)


def test_no_evidence_fails(tmp_path):
    assert not mod.assess(str(tmp_path/'missing.json'))['approved']


def test_local_reference_does_not_approve(tmp_path):
    path=tmp_path/'bench.json';path.write_text(json.dumps({'kind':'python_reference_only','passed':True}))
    assert not mod.assess(str(path))['approved']


def test_distributed_comparison_alone_not_sufficient(tmp_path):
    path=tmp_path/'success.json'
    path.write_text(json.dumps({'kind':'distributed_clickhouse_vs_python_reference',
                                'passed':True,'configuration':{'ticks':2000000}}))
    result=mod.assess(str(path))
    assert not result['approved']
    assert any('fault' in reason.lower() or 'restart' in reason.lower() for reason in result['reasons'])


def test_valid_triplet_of_distributed_evidence_can_approve(tmp_path):
    dist=tmp_path/'dist.json';chaos=tmp_path/'chaos.json';perf=tmp_path/'perf.json'
    dist.write_text(json.dumps({'kind':'distributed_clickhouse_vs_python_reference',
        'passed':True,'configuration':{'ticks':1500000},
        'results':{'bars':{'passed':True},'flows':{'passed':True},
                   'positions':{'passed':True}}}))
    chaos.write_text(json.dumps({'kind':'flink_worker_checkpoint_recovery_evidence',
        'verified':True,'flink_completed_checkpoints':2,
        'post_recovery_integrity_passed':True}))
    perf.write_text(json.dumps({'kind':'distributed_batch_completion_benchmark',
        'passed':True,'events_verified':1800000,
        'verified_batch_completion_events_per_sec':12345.6,
        'hardware':{'cpu_count':8}}))
    assert mod.assess(str(dist),1000000,str(chaos),str(perf))['approved']


def test_forged_only_pass_flags_do_not_approve(tmp_path):
    dist=tmp_path/'dist.json';chaos=tmp_path/'chaos.json';perf=tmp_path/'perf.json'
    dist.write_text(json.dumps({'kind':'distributed_clickhouse_vs_python_reference',
        'passed':True,'configuration':{'ticks':2000000},'results':{}}))
    chaos.write_text(json.dumps({'kind':'flink_worker_checkpoint_recovery_evidence',
        'verified':True,'flink_completed_checkpoints':0,
        'post_recovery_integrity_passed':False}))
    perf.write_text(json.dumps({'kind':'distributed_batch_completion_benchmark',
        'passed':True,'events_verified':2000000,'verified_batch_completion_events_per_sec':0,
        'hardware':{'cpu_count':8}}))
    assert not mod.assess(str(dist),1000000,str(chaos),str(perf))['approved']
