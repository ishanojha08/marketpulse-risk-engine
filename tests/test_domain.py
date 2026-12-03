import pytest
from marketpulse.domain import (money_units, money_str, InvalidEvent, Tick, Fill,
                                parse_event, SCALE, TOPICS)

@pytest.mark.parametrize('value,units', [('0.0001', 1),('10.5071', 105071),('12.34567',123457),
                                         (0,0),('42.10',421000)])
def test_fixed_point(value, units):
    assert money_units(value)==units

@pytest.mark.parametrize('v', ['NaN','Infinity','-1',float('nan')])
def test_reject_invalid_money(v):
    with pytest.raises((InvalidEvent,ValueError)):
        money_units(v)

@pytest.mark.parametrize('num,expected', [(1,'0.0001'),(100000,'10.0000'),(0,'0.0000')])
def test_money_str(num,expected):
    assert money_str(num)==expected

@pytest.mark.parametrize('field,value', [('price_units',0),('price_units',-1),('size',-100),
                                           ('event_time_ms',0),('event_id',''),('event_id',None),
                                           ('event_id','x'*129),('size',True)])
def test_reject_bad_ticks(field,value):
    good={'type':'tick','event_id':'t1','symbol':'AAPL','event_time_ms':100,
          'ingest_time_ms':101,'price_units':120000,'size':5}
    good[field]=value
    with pytest.raises(InvalidEvent):
        Tick.parse(good)

def test_tick_round_trip():
    t=Tick('t1','AAPL',100,101,120000,5)
    assert parse_event(t.wire())==t


def test_fill_round_trip():
    f=Fill('f1','P1','SPY','BUY',100,101,123456,6)
    assert parse_event(f.wire())==f

@pytest.mark.parametrize('side', ['buy','INVALID','',None])
def test_invalid_fill_sides(side):
    e=Fill('f1','P1','SPY','BUY',100,101,123456,6).wire();e['side']=side
    with pytest.raises(InvalidEvent): Fill.parse(e)


def test_unknown_type_rejected():
    with pytest.raises(InvalidEvent): parse_event({'type':'quote'})


def test_topics_names_unique():
    assert len(TOPICS)==len(set(TOPICS.values()))
