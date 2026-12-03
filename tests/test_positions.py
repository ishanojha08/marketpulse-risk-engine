from marketpulse.reference import ReferenceEngine
from marketpulse.generator import Workload,generate_events


def row(id, side, qty, price=100000,portfolio='P1'):
    return {'type':'fill','event_id':id,'portfolio_id':portfolio,'symbol':'AAPL',
            'side':side,'event_time_ms':1800000000000,'ingest_time_ms':1800000000001,
            'price_units':price,'quantity':qty}


def test_positions_net_quantity_and_cash():
    result=ReferenceEngine().consume([row('a','BUY',100),row('b','SELL',35,price=125000)]).snapshot()
    p=result['portfolio_positions'][0]
    assert p['net_quantity']==65
    assert p['cumulative_net_cash_flow_units']==-100*100000+35*125000
    assert p['fill_count']==2


def test_positions_reflect_buys_and_sells_across_windows():
    a=row('a','BUY',100)
    b=row('b','SELL',100);b['event_time_ms']+=180000
    result=ReferenceEngine().consume([a,b]).snapshot()
    assert len(result['portfolio_flow'])==2
    p=result['portfolio_positions'][0]
    assert p['net_quantity']==0 and p['fill_count']==2


def test_position_dedup():
    a=row('a','BUY',10)
    result=ReferenceEngine().consume([a,a]).snapshot()
    assert result['portfolio_positions'][0]['net_quantity']==10


def test_positions_portfolio_isolation():
    result=ReferenceEngine().consume([row('a','BUY',10),row('b','SELL',4,portfolio='P2')]).snapshot()
    assert len(result['portfolio_positions'])==2


def test_positions_sum_equals_flow_windows():
    result=ReferenceEngine().consume(generate_events(Workload(ticks=2100,seed=3))).snapshot()
    for p in result['portfolio_positions']:
        match=[flow for flow in result['portfolio_flow']
               if flow['portfolio_id']==p['portfolio_id'] and flow['symbol']==p['symbol']]
        assert p['net_quantity']==sum(f['net_quantity'] for f in match)
        assert p['cumulative_net_cash_flow_units']==sum(f['net_cash_flow_units'] for f in match)
        assert p['fill_count']==sum(f['fill_count'] for f in match)
