from unittest.mock import patch
from fastapi.testclient import TestClient
from marketpulse.api import app

client=TestClient(app)


def test_docs_present():
    assert client.get('/openapi.json').status_code==200


def test_bad_symbol_rejected():
    assert client.get('/api/bars?symbol=AAPL%27%3BDROP').status_code==422


def test_unbounded_limit_rejected():
    assert client.get('/api/bars?limit=100001').status_code==422


def test_overview_mock():
    with patch('marketpulse.api._run', return_value=[{'windows':2}]):
        r=client.get('/api/overview')
    assert r.status_code==200
    assert r.json()['note'].startswith('These are minute-window')


def test_health_unavailable():
    with patch('marketpulse.api._db') as factory:
        factory.return_value.ping.return_value=False
        assert client.get('/health').status_code==503


def test_no_sql_query_from_untrusted_user():
    with patch('marketpulse.api._run',return_value=[]) as run:
        client.get('/api/bars?symbol=SPY&limit=2')
        sql,params=run.call_args.args[0],run.call_args.args[1]
        assert '{symbol:String}' in sql
        assert params=={'symbol':'SPY','limit':2}
