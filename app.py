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
