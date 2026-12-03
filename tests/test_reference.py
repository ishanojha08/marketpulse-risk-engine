from copy import deepcopy
import json
import random
import pytest
from marketpulse.reference import ReferenceEngine, MINUTE_MS
from marketpulse.generator import Workload, generate_events


def tick(eid='T',ts=1800000000000,price=125000,size=10):
    return dict(type='tick',event_id=eid,symbol='AAPL',event_time_ms=ts,
                ingest_time_ms=ts+10,price_units=price,size=size)


def fill(eid='F',side='BUY',ts=1800000000000,price=125000,quantity=10):
    return dict(type='fill',event_id=eid,portfolio_id='ALPHA',symbol='AAPL',side=side,
                event_time_ms=ts,ingest_time_ms=ts+10,price_units=price,quantity=quantity)


def test_vwap_numerator_denominator_are_exact():
    a=tick();b=tick('T2',price=200000,size=5)
    data=ReferenceEngine().consume([a,b]).snapshot()['market_bars']
    assert len(data)==1
    assert data[0]['total_volume']==15
    assert data[0]['notional_units']==125000*10+200000*5
    assert data[0]['low_price_units']==125000
    assert data[0]['high_price_units']==200000
    assert data[0]['vwap_denominator']==15


def test_cash_signs_and_quantity():
    snap=ReferenceEngine().consume([fill(),fill('F2',side='SELL',price=250000,quantity=3)]).snapshot()
    f=snap['portfolio_flow'][0]
    assert f['net_quantity']==7
    assert f['gross_notional_units']==125000*10+250000*3
    assert f['net_cash_flow_units']==-125000*10+250000*3


def test_duplicate_does_not_double_count():
    e=tick();f=fill()
    result=ReferenceEngine().consume([e,e,f,f]).snapshot()
    assert result['stats']['duplicates']==2
    assert result['market_bars'][0]['trade_count']==1
    assert result['portfolio_flow'][0]['fill_count']==1


def test_same_id_different_topics_independent():
    t=tick('same');f=fill('same')
    # Kafka topic namespaces are independent; do not cross-deduplicate unrelated events.
    r=ReferenceEngine().consume([t,f]).snapshot()
    assert r['stats']['accepted_ticks']==1
    assert r['stats']['accepted_fills']==1


def test_window_boundaries():
    minute=1800000000000
    e1=tick('t1',minute+MINUTE_MS-1)
    e2=tick('t2',minute+MINUTE_MS)
    r=ReferenceEngine().consume([e1,e2]).snapshot()
    assert len(r['market_bars'])==2
    assert r['market_bars'][0]['window_start_ms']==minute


def test_out_of_order_same_event_time_results():
    ev=list(generate_events(Workload(ticks=1000,seed=9,late_probability=.1)))
    a=ReferenceEngine().consume(ev).snapshot()
    random.Random(777).shuffle(ev)
    b=ReferenceEngine().consume(ev).snapshot()
    assert a['market_bars']==b['market_bars']
    assert a['portfolio_flow']==b['portfolio_flow']


def test_limit_alert_above_not_equal():
    e=fill(price=1_000_000,quantity=2500)
    r=ReferenceEngine(risk_limit_currency=250000).consume([e]).snapshot()
    assert len(r['risk_alerts'])==0
    e2=fill('b',price=1_000_000,quantity=1)
    assert len(ReferenceEngine(risk_limit_currency=250000).consume([e,e2]).snapshot()['risk_alerts'])==1


def test_invalid_record_quarantined():
    broken=tick();broken['price_units']=0
    r=ReferenceEngine().consume([broken]).snapshot()
    assert r['stats']['invalid']==1
    assert len(r['quarantine'])==1
    assert not r['market_bars']


def test_invalid_not_suppressed_by_event_id():
    bad=tick();bad['size']=0
    good=tick()
    r=ReferenceEngine().consume([bad,good]).snapshot()
    assert r['stats']['invalid']==1
    assert r['stats']['accepted_ticks']==1


def test_multiple_portfolios_not_merged():
    a=fill();b=fill('F2');b['portfolio_id']='GROWTH'
    r=ReferenceEngine().consume([a,b]).snapshot()
    assert len(r['portfolio_flow'])==2


def test_same_symbol_different_minutes_not_merged():
    a=fill();b=fill('F2',ts=a['event_time_ms']+MINUTE_MS)
    r=ReferenceEngine().consume([a,b]).snapshot()
    assert len(r['portfolio_flow'])==2


def test_stress_random_no_violated_cash_invariant():
    r=ReferenceEngine().consume(generate_events(Workload(ticks=7500,seed=12,duplicate_probability=.1)))
    s=r.snapshot()
    assert s['stats']['accepted_ticks']==7500
    assert s['stats']['accepted_fills']==(7500+6)//7
    assert all(x['low_price_units']<=x['high_price_units'] for x in s['market_bars'])
    assert all(x['gross_notional_units']>=abs(x['net_cash_flow_units']) for x in s['portfolio_flow'])
