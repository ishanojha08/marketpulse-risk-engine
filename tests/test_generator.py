import pytest
from marketpulse.generator import Workload, generate_events, DEFAULT_SYMBOLS


def test_deterministic_stream():
    w=Workload(seed=91,ticks=250,duplicate_probability=.05)
    assert list(generate_events(w))==list(generate_events(w))


def test_different_seeds_change_prices():
    a=list(generate_events(Workload(seed=91,ticks=10)))
    b=list(generate_events(Workload(seed=92,ticks=10)))
    assert a!=b

@pytest.mark.parametrize('fill_every,n',[(1,25),(2,13),(7,4),(30,1)])
def test_fill_count(fill_every,n):
    rows=list(generate_events(Workload(ticks=25,fill_every=fill_every,late_probability=0)))
    assert len([x for x in rows if x['type']=='fill'])==n
    assert len([x for x in rows if x['type']=='tick'])==25


def test_late_delivery_creates_out_of_order_events():
    w=Workload(ticks=80,step_ms=1000,late_probability=1,late_ms=2000)
    rows=[x for x in generate_events(w) if x['type']=='tick']
    assert rows[0]['event_time_ms']<rows[0]['ingest_time_ms']
    assert all(row['symbol'] in DEFAULT_SYMBOLS for row in rows)


def test_can_generate_duplicate_ids():
    rows=list(generate_events(Workload(ticks=10,duplicate_probability=1.0)))
    ids=[x['event_id'] for x in rows]
    assert len(ids)>len(set(ids))

@pytest.mark.parametrize('invalid', [dict(ticks=0), dict(fill_every=0),dict(step_ms=0),
                                      dict(late_probability=-1),dict(duplicate_probability=2),
                                      dict(late_ms=-1)])
def test_invalid_workload_rejected(invalid):
    with pytest.raises(ValueError):
        list(generate_events(Workload(**invalid)))
