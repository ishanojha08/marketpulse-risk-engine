from pathlib import Path
from importlib.util import spec_from_file_location,module_from_spec

spec=spec_from_file_location('distributed_verifier',Path(__file__).resolve().parents[1]/'scripts/verify_distributed.py')
mod=module_from_spec(spec);spec.loader.exec_module(mod)

def test_equal_bars_pass():
    rows=[dict(symbol='AAPL',window_start_ms=120000,window_end_ms=180000,trade_count=2,
               total_volume=6,notional_units=120000,low_price_units=10000,high_price_units=30000)]
    ref={'market_bars':rows,'portfolio_flow':[]}
    result=mod.compare_windows(ref,rows,kind='bar',cutoff_ms=180000)
    assert result['passed']


def test_missing_window_fail():
    rows=[dict(symbol='AAPL',window_start_ms=120000,window_end_ms=180000,trade_count=2,
               total_volume=6,notional_units=120000,low_price_units=10000,high_price_units=30000)]
    assert not mod.compare_windows({'market_bars':rows},[],kind='bar',cutoff_ms=180000)['passed']


def test_wrong_amount_fail():
    r=dict(symbol='AAPL',window_start_ms=120000,window_end_ms=180000,trade_count=2,
           total_volume=6,notional_units=120000,low_price_units=10000,high_price_units=30000)
    wrong=dict(r,notional_units=120001)
    result=mod.compare_windows({'market_bars':[r]},[wrong],kind='bar',cutoff_ms=180000)
    assert not result['passed'] and result['mismatch_count']==1


def test_unclosed_window_ignored():
    r=dict(symbol='AAPL',window_start_ms=120000,window_end_ms=180000,trade_count=2,
           total_volume=6,notional_units=120000,low_price_units=10000,high_price_units=30000)
    result=mod.compare_windows({'market_bars':[r]},[],kind='bar',cutoff_ms=170000)
    assert result['expected_windows']==0 and not result['passed']


def test_duplicate_output_key_is_failure():
    r=dict(symbol='AAPL',window_start_ms=120000,window_end_ms=180000,trade_count=2,
           total_volume=6,notional_units=120000,low_price_units=10000,high_price_units=30000)
    import pytest
    with pytest.raises(AssertionError,match='duplicate ClickHouse'):
        mod.compare_windows({'market_bars':[r]},[r,r],kind='bar',cutoff_ms=180000)


def test_positions_comparison_exact():
    pos=dict(portfolio_id='ALPHA',symbol='AAPL',net_quantity=12,
             cumulative_net_cash_flow_units=-1200000,fill_count=2)
    assert mod.compare_positions({'portfolio_positions':[pos]},[pos])['passed']
    bad=dict(pos,net_quantity=13)
    assert not mod.compare_positions({'portfolio_positions':[pos]},[bad])['passed']


def test_missing_position_fails():
    pos=dict(portfolio_id='ALPHA',symbol='AAPL',net_quantity=12,
             cumulative_net_cash_flow_units=-1200000,fill_count=2)
    assert not mod.compare_positions({'portfolio_positions':[pos]},[])['passed']
