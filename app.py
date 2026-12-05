"""Read-only market data gateway. No trading credentials or execution."""
import httpx
from fastapi import FastAPI, HTTPException

app = FastAPI(title="Short Edge AI", version="0.1.0")
BASE = "https://fapi.bitunix.com"

@app.get("/health")
async def health():
    return {"status": "ok", "execution_enabled": False}

@app.get("/market/tickers")
async def tickers():
    try:
        async with httpx.AsyncClient(timeout=10.0) as client:
            response = await client.get(BASE + "/api/v1/futures/market/tickers")
            response.raise_for_status()
            payload = response.json()
        if not isinstance(payload, dict) or str(payload.get("code")) != "0":
            raise ValueError("Exchange rejected request")
        data = payload.get("data")
        if not isinstance(data, list):
            raise ValueError("Unexpected ticker schema")
        return {"source": "bitunix", "count": len(data), "tickers": data}
    except (httpx.HTTPError, ValueError, TypeError) as exc:
        raise HTTPException(status_code=502, detail="Market data unavailable") from exc


import os
import time
from paper_view import PaperAccount

@app.get("/paper/account")
def paper_account():
    account = PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        return account.snapshot(time.time())
    finally:
        account.db.close()

@app.get("/paper/trades")
def paper_trades(limit: int = 100, offset: int = 0):
    if not 1 <= limit <= 1000 or offset < 0:
        raise HTTPException(status_code=422, detail="Invalid pagination")
    account = PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        rows = account.db.execute(
            "SELECT * FROM paper_positions ORDER BY entry_ts DESC,id LIMIT ? OFFSET ?",
            (limit, offset))
        return {"trades": [dict(row) for row in rows], "limit": limit, "offset": offset}
    finally:
        account.db.close()


import secrets
from fastapi import Request
from fastapi.responses import JSONResponse

@app.middleware("http")
async def protect_research(request: Request, call_next):
    if request.url.path.startswith(("/paper/", "/system/")):
        token = os.environ.get("DASHBOARD_TOKEN")
        supplied = request.headers.get("Authorization", "")
        if not token or not secrets.compare_digest(supplied.encode(), ("Bearer "+token).encode()):
            return JSONResponse(status_code=401, content={"detail":"Unauthorized"})
    return await call_next(request)

@app.get("/system/worker")
def worker_status():
    account = PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        exists = account.db.execute("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='worker_health'" if hasattr(account.db,"conn") else "SELECT 1 FROM sqlite_master WHERE type='table' AND name='worker_health'").fetchone()
        row = account.db.execute("SELECT last_processed,events FROM worker_health WHERE id=1").fetchone() if exists else None
        age = time.time()-row[0] if row else None
        return {"status":"fresh" if age is not None and 0<=age<=30 else "stale_or_missing",
                "last_processed":row[0] if row else None,
                "events_processed":row[1] if row else 0,
                "age_seconds":age,"execution_enabled":False}
    finally:
        account.db.close()


@app.get("/paper/trades/{trade_id}")
def trade_detail(trade_id: str):
    import json
    account = PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        row = account.db.execute("SELECT * FROM paper_positions WHERE id=?", (trade_id,)).fetchone()
        if row is None:
            raise HTTPException(status_code=404, detail="Trade not found")
        result = dict(row)
        for table in ("signal_context","position_excursions"):
            exists = account.db.execute("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name=?" if hasattr(account.db,"conn") else "SELECT 1 FROM sqlite_master WHERE type='table' AND name=?", (table,)).fetchone()
            detail = account.db.execute("SELECT * FROM "+table+" WHERE id=?", (trade_id,)).fetchone() if exists else None
            if table=="signal_context":
                result["signal_context"]=json.loads(detail["context"]) if detail else None
            else:
                result["mae_pct"]=max(0,(detail["high"]/result["entry"]-1)*100) if detail else None
                result["mfe_pct"]=max(0,(1-detail["low"]/result["entry"])*100) if detail else None
        return result
    finally:
        account.db.close()


@app.get("/paper/strategies")
def strategy_performance():
    from performance import leaderboard
    account=PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        return {"strategies":leaderboard(account.positions()),"execution_enabled":False}
    finally:
        account.db.close()
