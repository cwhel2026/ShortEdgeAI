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
    if request.url.path.startswith(("/paper/", "/system/", "/research/")):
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


from fastapi.responses import HTMLResponse
from fastapi import BackgroundTasks
import uuid

@app.post("/research/generate",status_code=202)
def generate_strategies(background: BackgroundTasks):
    from architect import generate
    if not os.environ.get("OPENAI_API_KEY") or not os.environ.get("STRATEGY_MODEL"):
        raise HTTPException(503,"AI configuration missing")
    from storage import connect
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    db=connect(path)
    batch="manual-"+uuid.uuid4().hex
    try:
        db.execute("CREATE TABLE IF NOT EXISTS manual_batches(id TEXT PRIMARY KEY, created REAL NOT NULL)")
        db.commit()
        with db:
            db.execute("CREATE TABLE IF NOT EXISTS generation_lock(id INTEGER PRIMARY KEY)")
            db.execute("INSERT INTO generation_lock VALUES(1) ON CONFLICT DO NOTHING")
            db.execute("UPDATE generation_lock SET id=id WHERE id=1")
            count=db.execute("SELECT count(*) FROM manual_batches WHERE created>?",(time.time()-86400,)).fetchone()[0]
            if count>=3: raise HTTPException(429,"Manual batch limit reached")
            db.execute("INSERT INTO manual_batches VALUES(?,?)",(batch,time.time()))
    finally:
        db.close()
    background.add_task(generate,path,batch)
    return {"batch":batch,"status":"queued","max_candidates":20}

@app.get("/research/batches")
def research_batches():
    from storage import connect
    db=connect(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        db.execute("CREATE TABLE IF NOT EXISTS architect_runs(day TEXT PRIMARY KEY,status TEXT NOT NULL,detail TEXT)")
        db.commit()
        return {"runs":[dict(r) for r in db.execute("SELECT * FROM architect_runs")]}
    finally:
        db.close()

@app.get("/",response_class=HTMLResponse)
def research_console():
    return """<!doctype html><html><meta name="viewport" content="width=device-width,initial-scale=1"><title>Short Edge AI</title>
    <style>body{font:16px system-ui;background:#10151d;color:#eee;max-width:700px;margin:40px auto;padding:20px}button,input{font:inherit;padding:12px;margin:6px 0;border-radius:8px}button{background:#b6efcc;color:#102419;border:0}pre{white-space:pre-wrap;overflow-wrap:anywhere}</style>
    <h1>Short Edge AI</h1><p>Strategy Factory · Paper research only</p><label>Dashboard token <input id="token" type="password" autocomplete="off"></label><p><button id="generate">Generate 20 strategies</button> <button id="refresh">Refresh batches</button> <button id="leaderboard">Leaderboard</button> <button id="equity">Account equity</button></p><pre id="status"></pre>
    <script>const out=document.getElementById('status');async function call(path,method){try{const r=await fetch(path,{method,headers:{Authorization:'Bearer '+document.getElementById('token').value}});out.textContent=JSON.stringify(await r.json(),null,2)}catch(e){out.textContent='Request failed'}}document.getElementById('generate').onclick=async function(){this.disabled=true;await call('/research/generate','POST');this.disabled=false};document.getElementById('refresh').onclick=()=>call('/research/batches','GET');document.getElementById('leaderboard').onclick=()=>call('/research/leaderboard','GET');document.getElementById('equity').onclick=()=>call('/research/equity','GET');</script></html>"""


@app.get("/research/leaderboard")
def universal_leaderboard():
    from universal import UniversalLedger
    from factory import Factory
    from feedback import metrics
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    f=Factory(path)
    ledger=UniversalLedger(path)
    try:
        results=[]
        for s in f.db.execute("SELECT * FROM strategy_registry").fetchall():
            account=ledger.db.execute("SELECT * FROM research_accounts WHERE id=?",(s["id"],)).fetchone()
            positions=ledger.db.execute("SELECT * FROM research_positions WHERE account_id=?",(s["id"],)).fetchall()
            m=metrics(positions)
            results.append({"id":s["id"],"hypothesis":s["hypothesis"],"parent_id":s["parent_id"],"account":dict(account) if account else None,"metrics":m})
        results.sort(key=lambda x:(x["metrics"]["closed"]>=30,x["metrics"]["expectancy_usd"] if x["metrics"]["expectancy_usd"] is not None else float("-inf")),reverse=True)
        return {"strategies":results,"execution_enabled":False}
    finally:
        ledger.db.close()
        f.db.close()

@app.get("/research/strategies/{strategy_id}")
def universal_strategy(strategy_id:str,limit:int=100,offset:int=0):
    from factory import Factory
    from universal import UniversalLedger
    import json
    if not 1<=limit<=1000 or offset<0: raise HTTPException(422,"Invalid pagination")
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    f=Factory(path)
    ledger=UniversalLedger(path)
    try:
        s=f.db.execute("SELECT * FROM strategy_registry WHERE id=?",(strategy_id,)).fetchone()
        if not s: raise HTTPException(404,"Strategy not found")
        result=dict(s)
        result["definition"]=json.loads(result["definition"])
        result["evidence"]=[dict(e) for e in f.db.execute("SELECT * FROM strategy_evidence WHERE strategy_id=? ORDER BY end_ts DESC LIMIT 100",(strategy_id,))]
        result["trades"]=[dict(p) for p in ledger.db.execute("SELECT * FROM research_positions WHERE account_id=? ORDER BY entry_ts DESC,id LIMIT ? OFFSET ?",(strategy_id,limit,offset))]
        return result
    finally:
        ledger.db.close()
        f.db.close()


@app.get("/research/equity")
def research_equity():
    from equity import snapshot
    return {"accounts":snapshot(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"),time.time()),"funding_modelled":False}


@app.get("/research/data/coverage")
def data_coverage():
    from candles import Candles
    from recorder import Recorder
    path=os.environ.get("DATABASE_URL") or os.environ.get("TRADE_DB","trades.sqlite")
    candles=Candles(path)
    trades=Recorder(path)
    try:
        return {"candles":candles.coverage(),"trades":[dict(r) for r in trades.db.execute("SELECT symbol,min(ts) AS first_ts,max(ts) AS last_ts,count(*) AS trades FROM trades GROUP BY symbol ORDER BY symbol")]}
    finally:
        candles.close()
        trades.close()
