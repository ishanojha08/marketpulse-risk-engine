"""Read-only FastAPI service and static monitoring dashboard.

This demo API binds to localhost by default; add authentication/TLS for any public deployment.
"""
from __future__ import annotations
from pathlib import Path
from fastapi import FastAPI, HTTPException, Query
from fastapi.responses import FileResponse, Response
from prometheus_client import Counter, generate_latest, CONTENT_TYPE_LATEST
from fastapi.staticfiles import StaticFiles
from .client import AnalyticsUnavailable, ClickHouseClient

API_REQUESTS = Counter("marketpulse_http_requests_total", "HTTP requests", ["path", "status"])

app = FastAPI(title="MarketPulse Market & Risk Analytics", version="0.1.0",
              description="Synthetic trading events; for engineering demonstration only")
@app.middleware("http")
async def metrics_middleware(request, call_next):
    response = await call_next(request)
    # Limited route labels avoid cardinality explosions from user-supplied URLs.
    path = request.url.path if request.url.path in {
        "/", "/health", "/api/bars", "/api/flows", "/api/alerts",
        "/api/overview", "/api/quarantine", "/api/symbols", "/api/positions", "/api/exposure", "/metrics",
    } else "other"
    API_REQUESTS.labels(path=path, status=str(response.status_code)).inc()
    return response


@app.get("/metrics", include_in_schema=False)
def metrics():
    return Response(content=generate_latest(), media_type=CONTENT_TYPE_LATEST)


STATIC = Path(__file__).resolve().parents[2] / "web"
if STATIC.exists():
    app.mount("/static", StaticFiles(directory=STATIC), name="static")


def _db():
    return ClickHouseClient()


def _run(sql, params=None):
    try:
        return _db().query(sql, params=params)
    except AnalyticsUnavailable as exc:
        raise HTTPException(status_code=503, detail="Analytics database unavailable") from exc


@app.get("/")
def index():
    if STATIC.exists():
        return FileResponse(STATIC / "index.html")
    return {"name": "MarketPulse", "docs": "/docs"}


@app.get("/health")
def health():
    if not _db().ping():
        raise HTTPException(status_code=503, detail="ClickHouse unreachable")
    return {"status": "ok", "database": "clickhouse"}


@app.get("/api/symbols")
def symbols():
    return _run("SELECT DISTINCT symbol FROM market_bars FINAL ORDER BY symbol LIMIT 100")


@app.get("/api/bars")
def bars(symbol: str = Query("AAPL", min_length=1, max_length=20, pattern=r"^[A-Za-z0-9._-]+$"),
         limit: int = Query(120, ge=1, le=1000)):
    return _run("""SELECT symbol, window_start_ms, trade_count, total_volume,
    notional_units, low_price_units, high_price_units,
    round(notional_units / nullIf(total_volume, 0) / 10000, 4) AS vwap
    FROM market_bars FINAL WHERE symbol = {symbol:String}
    ORDER BY window_start_ms DESC LIMIT {limit:UInt32}""",
                {"symbol": symbol, "limit": limit})


@app.get("/api/flows")
def flows(portfolio: str = Query("ALPHA", min_length=1, max_length=30,
                                 pattern=r"^[A-Za-z0-9._-]+$"),
          limit: int = Query(100, ge=1, le=1000)):
    return _run("""SELECT portfolio_id, symbol, window_start_ms, fill_count,
    gross_notional_units, net_cash_flow_units, net_quantity, limit_breached
    FROM portfolio_flow FINAL WHERE portfolio_id = {portfolio:String}
    ORDER BY window_start_ms DESC LIMIT {limit:UInt32}""",
                {"portfolio": portfolio, "limit": limit})


@app.get("/api/alerts")
def alerts(limit: int = Query(100, ge=1, le=1000)):
    return _run("""SELECT portfolio_id, symbol, window_start_ms, gross_notional_units,
    fill_count FROM portfolio_flow FINAL WHERE limit_breached = 1
    ORDER BY window_start_ms DESC LIMIT {limit:UInt32}""", {"limit": limit})



@app.get("/api/positions")
def positions(portfolio: str = Query("ALPHA", min_length=1, max_length=30,
                                   pattern=r"^[A-Za-z0-9._-]+$")):
    return _run("""SELECT portfolio_id, symbol, net_quantity,
      cumulative_net_cash_flow_units, fill_count
      FROM portfolio_positions FINAL WHERE portfolio_id = {portfolio:String}
      ORDER BY symbol LIMIT 100""", {"portfolio": portfolio})


@app.get("/api/exposure")
def indicative_exposure(portfolio: str = Query("ALPHA", min_length=1, max_length=30,
                                            pattern=r"^[A-Za-z0-9._-]+$")):
    """Approximate gross market value at last *completed-minute VWAP*.

    This is an indicative display metric, NOT real-time mark-to-market or VaR.
    """
    return _run("""SELECT p.portfolio_id,
      round(sum(abs(p.net_quantity) * ifNull(pr.vwap, 0)), 2) AS indicative_gross_value,
      count() AS security_positions
      FROM portfolio_positions FINAL AS p
      LEFT JOIN (
        SELECT symbol, argMax(toFloat64(notional_units) / nullIf(total_volume, 0) / 10000,
                               window_start_ms) AS vwap
        FROM market_bars FINAL GROUP BY symbol
      ) AS pr ON p.symbol = pr.symbol
      WHERE p.portfolio_id = {portfolio:String} GROUP BY p.portfolio_id""",
                {"portfolio": portfolio})

@app.get("/api/quarantine")
def quarantine(limit: int = Query(100, ge=1, le=1000)):
    return _run("""SELECT source, event_id, reason, event_time_ms, received_at
    FROM invalid_events ORDER BY received_at DESC LIMIT {limit:UInt32}""",
                {"limit": limit})


@app.get("/api/overview")
def overview():
    return {
        "bars": _run("SELECT count() AS windows, sum(trade_count) AS trades, sum(total_volume) AS volume FROM market_bars FINAL"),
        "flows": _run("SELECT count() AS windows, sum(fill_count) AS fills FROM portfolio_flow FINAL"),
        "alerts": _run("SELECT count() AS total FROM portfolio_flow FINAL WHERE limit_breached = 1"),
        "note": "These are minute-window event analytics, not live mark-to-market portfolio exposure.",
    }
