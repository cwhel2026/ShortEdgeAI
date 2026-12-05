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
    account = PaperAccount(os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        return account.snapshot(time.time())
    finally:
        account.db.close()

@app.get("/paper/trades")
def paper_trades(limit: int = 100, offset: int = 0):
    if not 1 <= limit <= 1000 or offset < 0:
        raise HTTPException(status_code=422, detail="Invalid pagination")
    account = PaperAccount(os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        rows = account.db.execute(
            "SELECT * FROM paper_positions ORDER BY entry_ts DESC,id LIMIT ? OFFSET ?",
            (limit, offset))
        return {"trades": [dict(row) for row in rows], "limit": limit, "offset": offset}
    finally:
        account.db.close()
