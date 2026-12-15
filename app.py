"""Read-only market data gateway. No trading credentials or execution."""
import httpx
import logging
import json
from fastapi import FastAPI, HTTPException

log = logging.getLogger(__name__)

app = FastAPI(title="Short Edge AI", version="0.1.0")
BASE = "https://fapi.bitunix.com"

@app.get("/health")
async def health():
    from live_activation import env_global_armed, platform_global_enabled
    from storage import connect
    path = os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite")
    db = connect(path)
    try:
        global_on = platform_global_enabled(db) if env_global_armed() else False
    finally:
        db.close()
    return {
        "status": "ok",
        "execution_enabled": False,
        "global_enabled": global_on,
        "env_global_armed": env_global_armed(),
    }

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
from fastapi.responses import HTMLResponse, JSONResponse

@app.middleware("http")
async def protect_research(request: Request, call_next):
    if request.url.path == "/research/infrastructure":
        return await call_next(request)
    if request.url.path.startswith(("/paper/", "/system/", "/research/", "/live/admin/", "/assistant/")):
        token = os.environ.get("DASHBOARD_TOKEN")
        supplied = request.headers.get("Authorization", "")
        if not token or not secrets.compare_digest(supplied.encode(), ("Bearer "+token).encode()):
            return JSONResponse(status_code=401, content={"detail":"Unauthorized"})
    return await call_next(request)

@app.get("/system/research-infrastructure")
def research_infrastructure_status():
    import os
    from execution_metrics import read_metrics,read_shard_metrics
    from research_capacity import read_capacity_snapshot
    from research_stats_incremental import leaderboard_snapshot
    from research_leases import read_lease_status
    account = PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    workers = []
    worker_count = int(os.environ.get("RESEARCH_WORKER_COUNT", "1"))
    shard_metrics={"workers":[],"missing":list(range(worker_count)),"expected":worker_count,"complete":False,"throughput_eps":0}
    radar={"status":"missing"}
    native_marks={"status":"missing"}
    maintenance={"status":"unavailable","liquidation_enabled":False}
    funding_health={"status":"missing"}
    position_shadow={"status":"missing","mode":"read_only_shadow"}
    redis_url = os.environ.get("REDIS_URL")
    if redis_url:
        import redis
        from research_partition import list_heartbeats
        bus = redis.Redis.from_url(redis_url, decode_responses=True,socket_timeout=2,socket_connect_timeout=2)
        try:
            workers = list_heartbeats(bus, worker_count)
            shard_metrics=read_shard_metrics(bus,worker_count)
            from paper_position_monitor import HEALTH,comparison_summary,compare_watermark,RESEARCH_WATERMARK_PREFIX
            import json
            shadow_raw=bus.get(HEALTH)
            if shadow_raw:
                shadow=json.loads(shadow_raw)
                age=time.time()-shadow["ts"]
                position_shadow={**shadow,"status":"fresh" if 0<=age<=45 else "stale"}
            position_shadow["validation"]=comparison_summary(bus)
            watermarks=bus.mget([RESEARCH_WATERMARK_PREFIX+str(i) for i in range(worker_count)])
            position_shadow["watermark_comparison"]=[{"worker_id":i,**compare_watermark(json.loads(raw),position_shadow.get("primary_stream_watermarks",{}),time.time())} if raw and position_shadow.get("status")=="fresh" else {"worker_id":i,"status":"unavailable"} for i,raw in enumerate(watermarks)]
            from native_mark_evidence import KEY as native_mark_key
            mark_raw=bus.get(native_mark_key)
            if mark_raw:
                sample=json.loads(mark_raw)
                native_marks={**sample,"status":"fresh" if 0<=time.time()-sample["as_of"]<=15 else "stale"}
            if native_marks["status"]=="fresh":
                try:
                    from native_maintenance_diagnostics import inspect as inspect_maintenance
                    maintenance={"status":"observing",**inspect_maintenance(account.db,bus,native_marks)}
                except Exception:
                    maintenance={"status":"unavailable","liquidation_enabled":False}
            from native_funding_evidence import KEY as settlement_key
            settlement_raw=bus.get(settlement_key)
            if settlement_raw:
                sample=json.loads(settlement_raw)
                funding_health={**sample,"status":"fresh" if 0<=time.time()-sample["as_of"]<=90 else "stale"}
            raw=bus.get("shortedge:bitunix_full_radar")
            if raw:
                import json
                value=json.loads(raw)
                age=time.time()-value["as_of"]
                radar={"status":"fresh" if 0<=age<=90 else "stale",
                       "as_of":value["as_of"],"covered":value["covered"],"eligible":value["eligible"],
                       "missing":value["missing"],"gainers":value["gainers"][:25],"losers":value["losers"][:25],
                       "note":value["note"]}
        except (redis.RedisError,ValueError,TypeError,KeyError):
            radar={"status":"unavailable"}
        finally:
            bus.close()
    try:
        metrics = read_metrics(account.db) or {}
        leases = [
            read_lease_status(account.db, pid)
            for pid in range(max(1, worker_count))
        ]
        from research_ops import ops_snapshot
        from native_funding_evidence import read_summary as read_funding
        try:
            funding_summary=read_funding(account.db)
        except Exception:
            funding_summary={"status":"unavailable","ledger_applied":False}
        from exit_handoff_readiness import inspect_positions
        try:
            handoff=inspect_positions(account.db)
        except Exception:
            handoff={"transfer_enabled":False,"status":"unavailable"}

        return {
            "execution_enabled": False,
            "worker_count": worker_count,
            "workers": workers,
            "shard_metrics":shard_metrics,
            "bitunix_market_radar":radar,
            "native_mark_evidence":native_marks,
            "native_maintenance_diagnostics":maintenance,
            "native_funding_evidence":{"health":funding_health,"summary":funding_summary},
            "paper_position_shadow":position_shadow,
            "paper_exit_handoff":handoff,
            "partition_leases": [l for l in leases if l],
            "research_capacity": read_capacity_snapshot(account.db),
            "forward_stats_head": leaderboard_snapshot(account.db, limit=20),
            "execution_metrics": metrics,
            "ops": ops_snapshot(account.db, metrics),
        }
    finally:
        account.db.close()


@app.get("/orderflow",response_class=HTMLResponse)
def orderflow_dashboard():
    from orderflow_ui import PAGE
    return HTMLResponse(PAGE,headers={"Cache-Control":"no-store"})

@app.get("/research/orderflow/status")
def orderflow_status(symbol:str|None=None):
    from orderflow_core import MARKETS
    from orderflow_store import Store
    if symbol is not None and symbol not in MARKETS: raise HTTPException(422,"Unknown Order Flow Lab market")
    store=Store(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try: return store.snapshot(symbol)
    finally: store.close()

@app.get("/research/orderflow/history")
def orderflow_history(symbol:str,venue:str="BITUNIX",limit:int=240):
    from orderflow_core import MARKETS,VENUES
    from orderflow_store import Store
    if symbol not in MARKETS or venue not in VENUES or not 1<=limit<=1000: raise HTTPException(422,"Invalid Order Flow Lab history request")
    store=Store(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        if store.snapshot(symbol)["state"]=="not_started": return {"rows":[]}
        return {"rows":store.history(symbol,venue,limit)}
    finally: store.close()

@app.get("/research/orderflow/paper")
def orderflow_paper_status(limit:int=100,sort:str="return",order:str="desc",minimum:int=0):
    from orderflow_store import Store
    if not 1<=limit<=200 or sort not in ("return","win","pf","closed","risk","pnl") or order not in ("asc","desc") or minimum not in (0,10,25,50,100):
        raise HTTPException(422,"Invalid paper ranking options")
    store=Store(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        result=store.paper(limit)
        keys={"return":"balance","win":"win_rate","pf":"profit_factor","closed":"closed","risk":"risk","pnl":"net_closed_pnl"}
        def rank(a):
            v=a.get(keys[sort])
            # Quarantined or open account balances are not resolved returns.
            if sort=="return" and (a["open"] or a["uncertain"]):v=None
            return (v is None,0 if v is None else v if order=="asc" else -v,a["id"])
        result["accounts"]=sorted((a for a in result["accounts"] if a["closed"]>=minimum),key=rank)
        return result
    finally:store.close()

@app.get("/research/orderflow/strategies")
def orderflow_strategies():
    from orderflow_clc import definitions
    return {"mode":"commissioning","paper_orders_enabled":False,"strategies":definitions()}

@app.get("/research/infrastructure", response_class=HTMLResponse)
def research_infrastructure_dashboard():
    from research_dashboard import INFRASTRUCTURE_PAGE

    return INFRASTRUCTURE_PAGE


@app.get("/system/research-capacity")
def research_capacity_status():
    from research_capacity import read_capacity_snapshot
    from execution_metrics import read_metrics
    account = PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        snapshot = read_capacity_snapshot(account.db)
        metrics = read_metrics(account.db) or {}
        queue = {
            k: metrics.get(k)
            for k in (
                "queue_depth",
                "oldest_event_age_s",
                "throughput_eps",
                "active_scanners",
                "stage_seconds",
            )
        }
        return {
            "execution_enabled": False,
            "research_capacity": snapshot,
            "execution_queue": queue,
            "metrics_collected_at": metrics.get("collected_at"),
        }
    finally:
        account.db.close()


@app.get("/system/execution-metrics")
def execution_metrics_status():
    from execution_metrics import read_metrics
    account = PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        snapshot = read_metrics(account.db)
        if not snapshot:
            return {"status": "missing", "execution_enabled": False}
        age = time.time() - snapshot["collected_at"]
        return {
            "status": "fresh" if 0 <= age <= 120 else "stale",
            "age_seconds": age,
            "execution_enabled": False,
            **{k: v for k, v in snapshot.items() if k != "collected_at"},
            "collected_at": snapshot["collected_at"],
        }
    finally:
        account.db.close()


@app.get("/system/worker")
def worker_status():
    account = PaperAccount(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB", "paper.sqlite"))
    try:
        exists = account.db.execute("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='worker_health'" if hasattr(account.db,"conn") else "SELECT 1 FROM sqlite_master WHERE type='table' AND name='worker_health'").fetchone()
        row = account.db.execute("SELECT last_processed,events FROM worker_health WHERE id=1").fetchone() if exists else None
        age = time.time()-row[0] if row else None
        return {"status":"fresh" if age is not None and 0<=age<=30 else "missing" if age is None else "stale",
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
def generate_strategies(background: BackgroundTasks, config: dict | None = None):
    from factory import validate_execution
    config=config or {}
    try:
        if set(config)-{"count","direction","style","strictness","rr","execution","notes","stop_pct","target_pct","track","family"}: raise ValueError("Unknown configuration")
        if type(config.get("count",20)) is not int or not 1<=config.get("count",20)<=20: raise ValueError("Invalid count")
        if config.get("direction","ai") not in ("ai","long","short","both"): raise ValueError("Invalid direction")
        if config.get("style","mixed") not in ("mixed","scalp","intraday","swing"): raise ValueError("Invalid style")
        if config.get("strictness","balanced") not in ("relaxed","balanced","strict","very strict"): raise ValueError("Invalid strictness")
        if config.get("rr",0) not in (0,1,1.5,2,3): raise ValueError("Invalid reward ratio")
        if not isinstance(config.get("notes",""),str) or len(config.get("notes",""))>1000: raise ValueError("Invalid notes")
        for key in ("stop_pct","target_pct"):
            if key in config and (type(config[key]) not in (int,float) or not 0<=config[key]<=.25): raise ValueError("Invalid "+key)
        from strategy_design import validate_family
        validate_family(config.get("family"))
        if config.get("family") and (config.get("track")=="pump_swing" or config.get("execution",{}).get("market")=="pump_swings"): raise ValueError("Use dedicated pump swing generation")
        if config.get("track") not in (None,"pump_swing"): raise ValueError("Invalid research track")
        if config.get("track")=="pump_swing":
            config["direction"]="short"
            config["style"]="swing"
            config["execution"]={"market":"pump_swings","leverage":5,"risk_pct":0.01,"daily_max":3,"max_positions":3,"cooldown":3600,"one_per_day":True}
            config["notes"]="Dedicated 5x forward-paper swing-short track. Candidate universe: 24h/3d/7d pumps up at least 100% from rolling lows; enter only after confirmed hourly reversal. Compare 50% pump-range retracement targets with fixed targets."
        validate_execution(config.get("execution",{}))
    except ValueError as exc:
        raise HTTPException(422,str(exc))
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
            limit=max(1,int(os.environ.get("MANUAL_BATCH_LIMIT","10")))
            if count>=limit:
                oldest=db.execute("SELECT min(created) FROM manual_batches WHERE created>?",(time.time()-86400,)).fetchone()[0]
                wait=max(1,int(oldest+86400-time.time())+1)
                raise HTTPException(429,f"Manual generation limit ({limit} batches per 24 hours). Next slot in {wait//3600}h {(wait%3600)//60}m.",headers={"Retry-After":str(wait)})
            db.execute("INSERT INTO manual_batches VALUES(?,?)",(batch,time.time()))
    finally:
        db.close()
    def generate_and_admit():
        from scheduler import retire_overexposed, admit_forward
        try:
            generate(path,batch,config)
        finally:
            retire_overexposed(path)
            admit_forward(path)
    background.add_task(generate_and_admit)
    return {"batch":batch,"status":"queued","max_candidates":config.get("count",20)}

@app.post("/assistant/chat")
def assistant_chat(request: dict):
    if set(request)!={"owner","message"}: raise HTTPException(422,"Owner and message required")
    from assistant_service import chat
    try:
        return chat(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"),str(request["owner"]),request["message"])
    except (httpx.HTTPError,json.JSONDecodeError) as exc:
        log.warning("Assistant request failed | type=%s",type(exc).__name__)
        raise HTTPException(503,"AI assistant is temporarily unavailable")
    except (ValueError,KeyError) as exc:
        log.warning("Assistant request rejected | type=%s",type(exc).__name__)
        raise HTTPException(422,"Assistant could not complete this request; try a narrower question")

@app.post("/assistant/drafts/{draft_id}/confirm",status_code=202)
def assistant_confirm(draft_id:str,request:dict,background:BackgroundTasks):
    if set(request)!={"owner"}: raise HTTPException(422,"Owner required")
    from assistant_service import pending_draft,finish_draft
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    try: config=pending_draft(path,str(request["owner"]),draft_id)
    except ValueError as exc: raise HTTPException(409,str(exc))
    result=generate_strategies(background,config)
    finish_draft(path,str(request["owner"]),draft_id,result["batch"])
    return result

@app.post("/assistant/history/clear")
def assistant_clear(request:dict):
    if set(request)!={"owner"}: raise HTTPException(422,"Owner required")
    from assistant_service import clear_history
    clear_history(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"),str(request["owner"]))
    return {"cleared":True}

@app.post("/research/pump-swing/reset-today")
def reset_today_pump_shorts():
    """Remove generic short strategies created today so the dedicated 5x track can restart cleanly."""
    from storage import connect
    import json, datetime
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    db=connect(path)
    day_start=datetime.datetime.now(datetime.timezone.utc).replace(hour=0,minute=0,second=0,microsecond=0).timestamp()
    try:
        rows=db.execute("SELECT id,definition FROM strategy_registry WHERE created_ts>=?",(day_start,)).fetchall()
        ids=[]
        for row in rows:
            try: spec=json.loads(row["definition"])
            except Exception: continue
            execution=spec.get("execution") or {}
            if spec.get("direction")=="short" and execution.get("leverage")==10: ids.append(row["id"])
        with db:
            for sid in ids:
                for table,column in (("research_positions","account_id"),("research_position_risk","id"),("strategy_evidence","strategy_id"),("research_paused","id"),("research_retired","id"),("research_reverse_scan","id"),("research_accounts","id")):
                    try: db.execute(f"DELETE FROM {table} WHERE {column}=?",(sid,))
                    except Exception: pass
                db.execute("DELETE FROM strategy_registry WHERE id=?",(sid,))
        return {"deleted":len(ids),"reset_utc":datetime.datetime.fromtimestamp(day_start,datetime.timezone.utc).isoformat(),"execution_enabled":False}
    finally: db.close()

@app.get("/research/pump-swing/candidates")
def pump_swing_candidates():
    from research_pump_swing import ensure_schema
    from storage import connect
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    db=connect(path)
    try:
        ensure_schema(db)
        now=time.time()
        rows=[dict(row) for row in db.execute("SELECT * FROM pump_swing_candidates ORDER BY reversal_confirmed DESC,gain_pct DESC,symbol,window_seconds").fetchall()]
        for row in rows:
            row["reversal_confirmed"]=bool(row["reversal_confirmed"])
            row["age_seconds"]=max(0,now-float(row["updated_ts"]))
        return {"status":"fresh" if rows and max(x["age_seconds"] for x in rows)<=120 else "warming_or_stale",
                "threshold_pct":100,"lookbacks":["24h","3d","7d"],"candidates":rows,
                "confirmed_reversals":sum(1 for row in rows if row["reversal_confirmed"]),
                "execution_enabled":False}
    finally:
        db.close()

@app.post("/research/pump-swing/generate",status_code=202)
def generate_pump_swing_strategies(background: BackgroundTasks, request: dict | None = None):
    request=request or {}
    if set(request)-{"count"}: raise HTTPException(422,"Only count is configurable for this dedicated track")
    return generate_strategies(background,{"count":request.get("count",20),"track":"pump_swing"})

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
    return """<!doctype html><html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width,initial-scale=1,viewport-fit=cover"><title>Short Edge AI | Research terminal</title><style>
:root{color-scheme:dark;--bg:#0c0e12;--panel:#14171d;--line:#292d35;--muted:#969eac;--green:#5bd6a0}*{box-sizing:border-box}body{margin:0;background:var(--bg);color:#e9ecf1;font:14px/1.45 system-ui,-apple-system,sans-serif}main{max-width:1240px;margin:auto;padding:16px 16px 100px}header{display:flex;align-items:center;justify-content:space-between;gap:12px;padding:env(safe-area-inset-top) 0 16px;border-bottom:1px solid var(--line);margin-bottom:20px}.brand{font-weight:800;letter-spacing:.5px;font-size:18px}.brand b{color:var(--green)}.brand small{font-size:9px;letter-spacing:1.5px}small,.muted{color:var(--muted)}h1{font-size:26px;letter-spacing:-.8px;margin:12px 0 4px}h2{font-size:16px;margin:0 0 12px;font-weight:650}h3{font-size:14px}p{line-height:1.55}button,input,select{font:inherit;border-radius:5px;padding:9px 12px;border:1px solid var(--line);background:#191d24;color:inherit;max-width:100%}button{cursor:pointer;min-height:40px}button:hover{border-color:#727b89}button:disabled{opacity:.5}.primary{background:var(--green);color:#092218;font-weight:700;border:0}.panel{background:var(--panel);border:1px solid var(--line);border-radius:6px;padding:14px;margin-bottom:14px;min-width:0}.hero{border-left:3px solid var(--green)}.grid,.statgrid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:1px;background:var(--line);border:1px solid var(--line);margin:12px 0}.metric{background:var(--panel);padding:12px;min-width:0}.metric strong{display:block;font-size:21px;margin-top:4px;font-weight:650;font-variant-numeric:tabular-nums;overflow-wrap:anywhere}.statgrid .metric{padding:8px 10px}.statgrid strong{font-size:15px}.pill{font-size:10px;letter-spacing:1px;color:var(--green);border:1px solid #365448;padding:5px 8px;white-space:nowrap}.toolbar{display:flex;gap:8px;flex-wrap:wrap;margin:12px 0;align-items:center}.toolbar input{flex:1;min-width:0}.item{padding:12px 0;border-bottom:1px solid var(--line);overflow-wrap:anywhere}.item:last-child{border:0}.item strong,.item small{display:block}.item small{margin:4px 0}.item button{margin-top:8px}.error{color:#fda4af}nav{position:fixed;bottom:0;left:0;right:0;background:#14171d;border-top:1px solid var(--line);display:flex;justify-content:center;padding:5px 4px calc(5px + env(safe-area-inset-bottom));z-index:2}nav button{border:0;border-top:2px solid transparent;border-radius:0;background:none;flex:1;max-width:180px;font-size:11px;color:var(--muted);padding:5px 2px}nav button span{display:block;font-size:18px;margin-bottom:2px}nav button.active{color:var(--green);border-top-color:var(--green)}[hidden]{display:none!important}pre{white-space:pre-wrap;overflow-wrap:anywhere;font-size:12px}#login{max-width:420px;margin:12vh auto}#login input,#login button{width:100%;margin-top:10px}.strategy-card{background:transparent;border:0;border-bottom:1px solid var(--line);padding:14px 0;margin:0;min-width:0}.strategy-card h3{margin:5px 0;font-size:15px;overflow-wrap:anywhere}.eyebrow{color:var(--muted);letter-spacing:.07em;font-size:10px}.rank-head{display:flex;align-items:center;gap:10px;margin-bottom:8px}.rank-head>div{min-width:0;flex:1}.rank-number{font-size:18px;font-weight:600;color:var(--muted);flex-shrink:0}.rank-pnl{white-space:nowrap;font-size:16px}.rank-track{height:3px;background:var(--line);margin:10px 0 4px}.rank-fill{height:100%;background:var(--green)}.rank-card button{margin-top:8px;width:100%;background:transparent}.journal-card p{font-size:12px;margin:5px 0}.trade-outcome{display:block;font-size:27px;margin:4px 0 10px;font-variant-numeric:tabular-nums}canvas{max-width:100%}#detail{min-width:0;overflow-wrap:anywhere}@media(min-width:800px){main{padding:28px 32px 100px}.grid{grid-template-columns:repeat(4,minmax(0,1fr))}.statgrid{grid-template-columns:repeat(4,minmax(0,1fr))}.panel{padding:20px}}@media(max-width:480px){.rank-head{flex-wrap:wrap}.rank-pnl{margin-left:auto}.rank-head h3{font-size:13px}.panel{padding:12px}.metric strong{font-size:19px}.statgrid strong{font-size:14px}}
.ranking-wrap{overflow-x:auto;max-width:100%;margin-top:12px}.ranking-table{border-collapse:collapse;width:100%;font-size:12px;font-variant-numeric:tabular-nums}.ranking-table th{text-align:left;color:var(--muted);font-size:10px;text-transform:uppercase;letter-spacing:.05em;font-weight:600;white-space:nowrap}.ranking-table td,.ranking-table th{padding:10px 8px;border-bottom:1px solid var(--line);text-align:right;white-space:nowrap}.ranking-table td:nth-child(2),.ranking-table th:nth-child(2){text-align:left;white-space:normal;min-width:145px}.ranking-table td:nth-child(2) small{display:block;font-size:10px}.strategy-link{background:none;border:0;padding:0;text-align:left;min-height:30px;font-size:12px;font-weight:650;color:#e9ecf1}.strategy-link:hover{color:var(--green)}@media(max-width:600px){.ranking-table td,.ranking-table th{padding:9px 5px}.ranking-table td:nth-child(2),.ranking-table th:nth-child(2){min-width:112px}.ranking-table{font-size:11px}}.detail-heading{display:flex;flex-wrap:wrap;align-items:center;gap:8px}.detail-heading small{width:100%}.detail-heading h2{flex:1;margin:0}.detail-heading button{font-size:12px}.ranking-table td:first-child,.ranking-table th:first-child{text-align:left}.ranking-table td:first-child{white-space:normal}.ranking-table td .strategy-link{max-width:220px;overflow-wrap:anywhere}.builder-grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px;margin:16px 0}#builder label{display:block;font-size:12px;color:var(--muted)}#builder select,#builder textarea,#builder input{display:block;width:100%;margin-top:5px;background:#191d24;color:inherit;border:1px solid var(--line);padding:9px;border-radius:5px}#builder textarea{min-height:80px}</style></head><body><main><header><div class="brand">SHORT<b>EDGE</b> AI<br><small>QUANT RESEARCH TERMINAL</small></div><div><a href="/orderflow" style="color:var(--green);margin-right:12px">Order Flow Lab</a><span class="pill">PAPER MODE</span></div></header><section id="login" class="panel"><h1>Welcome back</h1><p class="muted">Unlock your private research workspace.</p><form id="auth"><input id="token" type="password" placeholder="Dashboard access token" aria-label="Dashboard access token" required autocomplete="current-password"><button class="primary">Unlock dashboard</button></form><p id="loginError" class="error" role="alert"></p></section><section id="workspace" hidden><div class="toolbar"><small id="connection">Connecting…</small><button id="refresh">Refresh</button><button id="logout">Lock</button></div><section id="home"><h1>Overview</h1><p class="muted">Forward research / paper execution</p><div class="grid" id="metrics"></div><div class="panel hero"><small>AI STRATEGY FACTORY</small><h2>Strategy generation</h2><p class="muted">Create up to 20 candidates for forward testing.</p><button class="primary" id="generate">+ Configure strategies</button><form id="builder" hidden><div class="builder-grid"><label>Strategies<select id="cfg_count"><option value="1">1</option><option value="5">5</option><option value="10">10</option><option value="20" selected>20</option></select></label><label>Direction<select id="cfg_direction"><option value="ai" selected>ai</option><option value="long">long</option><option value="short">short</option><option value="both">both</option></select></label><label>Style<select id="cfg_style"><option value="mixed" selected>mixed</option><option value="scalp">scalp</option><option value="intraday">intraday</option><option value="swing">swing</option></select></label><label>Strictness<select id="cfg_strictness"><option value="relaxed">relaxed</option><option value="balanced" selected>balanced</option><option value="strict">strict</option><option value="very strict">very strict</option></select></label><label>Daily maximum<select id="cfg_daily_max"><option value="1">1</option><option value="3">3</option><option value="6" selected>6</option><option value="10">10</option><option value="15">15</option><option value="30">30</option></select></label><label>Cooldown (seconds)<select id="cfg_cooldown"><option value="0">0</option><option value="300">300</option><option value="900" selected>900</option><option value="1800">1800</option><option value="3600">3600</option><option value="14400">14400</option><option value="86400">86400</option></select></label><label>Leverage<select id="cfg_leverage"><option value="1">1</option><option value="3">3</option><option value="5">5</option><option value="10" selected>10</option><option value="20">20</option></select></label><label>Risk fraction<select id="cfg_risk_pct"><option value="0.005">0.005</option><option value="0.01">0.01</option><option value="0.02">0.02</option><option value="0.03">0.03</option><option value="0.05" selected>0.05</option></select></label><label>Max open positions<select id="cfg_max_positions"><option value="1">1</option><option value="2">2</option><option value="3" selected>3</option><option value="5">5</option><option value="10">10</option></select></label><label>Reward / risk (0 = AI)<select id="cfg_rr"><option value="0" selected>0</option><option value="1">1</option><option value="1.5">1.5</option><option value="2">2</option><option value="3">3</option></select></label><label>One trade per market per day<select id="cfg_one_per_day"><option value="false" selected>false</option><option value="true">true</option></select></label><label>Take profit (% price move, 0 = AI/RR)<input id="cfg_tp" type="number" min="0" max="25" step="0.1" value="0" required></label><label>Stop loss (% price move, 0 = AI)<input id="cfg_sl" type="number" min="0" max="25" step="0.1" value="0" required></label><label>Market universe<select id="cfg_market"><option value="all">All eligible markets</option><option value="gainers10">Top 10 gainers</option><option value="gainers25">Top 25 gainers</option><option value="gainers50">Top 50 gainers</option><option value="losers25">Top 25 losers</option><option value="volume50">Top 50 by volume</option></select></label></div><label>Research instructions<textarea id="cfg_notes" maxlength="1000"></textarea></label><p class="muted">Paper only. Market filters use fresh 24-hour rankings within shared Bitunix markets. Strictness and style guide the AI; daily maximum is enforced.</p><button class="primary" id="submitBuilder" type="submit">Generate experiment</button></form><p id="generation" role="status"></p></div><div class="panel"><h2>Collector health</h2><div id="health"></div></div><div class="panel"><h2>Top strategies</h2><div id="top"></div></div></section><section id="markets" hidden><h1>Markets</h1><p class="muted">Bitunix USDT perpetual markets</p><div class="toolbar"><input id="marketSearch" placeholder="Search symbol" aria-label="Search market"></div><div id="marketSummary" class="muted"></div><div class="panel" id="marketList"></div></section><section id="lab" hidden><h1>AI laboratory</h1><div class="panel"><h2>Pump exhaustion swing shorts</h2><p class="muted">Dedicated paper scanner · 24h / 3d / 7d gain of at least 100% · short entries only after confirmed hourly reversal · 5× simulated leverage.</p><div class="toolbar"><button id="pumpRefresh">Refresh pump watchlist</button><button class="primary" id="pumpGenerate">Generate pump short strategies</button><small id="pumpStatus">Loading scanner…</small></div><div id="pumpCandidates"></div></div><div class="panel"><h2 id="leaderboardTitle">Strategy leaderboard</h2><div class="toolbar"><select id="strategyScope" aria-label="Leaderboard"><option value="all">All strategies</option><option value="reverse">Reverse leaderboard</option><option value="long">Long strategies</option><option value="short">Short strategies</option><option value="24/7">24/7 clones</option><option value="pump">Pump strategies</option></select><select id="styleFilter"><option value="all">All styles</option><option value="scalp">Scalping</option><option value="intraday">Intraday</option><option value="swing">Swing</option></select><select id="resultFilter"><option value="positive">Profitable only</option><option value="losing">Losing only</option><option value="active">Non-retired</option><option value="all">All results</option><option value="retired">Retired</option><option value="sample">50+ closed trades</option></select></div><div class="toolbar"><input id="strategySearch" placeholder="Search strategies" aria-label="Search strategies"><select id="rankSort" aria-label="Rank strategies"><option value="return">Account return</option><option value="evidence">Research ranking</option><option value="pnl">Net P&amp;L</option><option value="expectancy">Expectancy</option><option value="win">Win rate</option><option value="closed">Closed trades</option><option value="balance">Balance</option><option value="pf">Profit factor</option><option value="open">Open trades</option><option value="drawdown">Closed P&amp;L drawdown</option><option value="today">Today (UTC)</option><option value="week">Last 7 days</option><option value="month">Last 30 days</option></select><select id="rankOrder" aria-label="Sort direction"><option value="desc">Highest first</option><option value="asc">Lowest first</option></select><select id="rankMinimum" aria-label="Minimum closed trades"><option value="0">No minimum</option><option value="10">10+</option><option value="25">25+</option><option value="50">50+</option><option value="100">100+</option></select></div><div id="strategySummary" class="muted"></div><div id="strategies"></div></div><div class="panel"><h2>Generation history</h2><div id="batches"></div></div><div class="panel"><h2>Experiment comparison</h2><p class="muted">Descriptive forward results, not controlled causal comparisons. Includes retired strategies; excludes legacy balances.</p><select id="experimentGroup"><option value="market">Market universe</option><option value="leverage">Leverage</option><option value="risk_pct">Risk fraction</option><option value="daily_max">Daily maximum</option><option value="cooldown">Cooldown seconds</option><option value="max_positions">Position cap</option></select><div id="experiments"></div></div><div class="panel" id="detail" hidden></div></section><section id="accounts" hidden><h1>Paper accounts</h1><p class="muted">Independent simulated accounts. Funding not modelled.</p><div id="accountSummary" class="grid"></div><div class="toolbar"><input id="accountSearch" placeholder="Search accounts"><select id="accountScope"><option value="current">Current accounts</option><option value="all">All accounts</option><option value="legacy">Legacy accounts</option></select><select id="accountSort" aria-label="Sort paper accounts"><option value="return">Return %</option><option value="balance">Balance</option><option value="equity">Marked equity</option><option value="open">Open positions</option></select><select id="accountOrder" aria-label="Account sort order"><option value="desc">Highest first</option><option value="asc">Lowest first</option></select></div><div class="panel" id="accountList"></div></section><section id="data" hidden><h1>Data centre</h1><p class="muted">Stored market history and coverage</p><div id="coverageSummary" class="grid"></div><div class="toolbar"><input id="coverageSearch" placeholder="Search market"><select id="coverageFrame"><option value="all">All timeframes</option><option value="60">1m</option><option value="300">5m</option><option value="900">15m</option><option value="3600">1h</option><option value="14400">4h</option><option value="86400">1d</option></select></div><div class="panel" id="coverage"></div></section></section></main><nav id="nav" hidden><button data-tab="home" class="active"><span>⌂</span>Overview</button><button data-tab="markets"><span>↗</span>Markets</button><button data-tab="lab"><span>◈</span>AI Lab</button><button data-tab="accounts"><span>▤</span>Accounts</button><button data-tab="data"><span>▥</span>Data</button></nav><script>
const $=id=>document.getElementById(id);let token=sessionStorage.getItem('edgeToken')||'',marketRows=[],current='home',epoch=0;const money=x=>typeof x==='number'&&Number.isFinite(x)?x.toLocaleString('en-US',{style:'currency',currency:'USD'}):'Unavailable';function node(tag,value,cls){const e=document.createElement(tag);e.textContent=value;if(cls)e.className=cls;return e}function clear(id){$(id).replaceChildren();return $(id)}function message(id,msg){clear(id).append(node('p',msg,'muted'))}function row(parent,title,subtitle){const e=node('div','','item');e.append(node('strong',title),node('small',subtitle));parent.append(e);return e}async function api(path,method='GET'){const r=await fetch(path,{method,headers:{Authorization:'Bearer '+token},cache:'no-store'});if(!r.ok){const body=await r.json().catch(()=>({}));throw Error(r.status===401?'Invalid access token':typeof body.detail==='string'?body.detail:'Request failed ('+r.status+')')}return r.json()}function lock(){epoch++;token='';sessionStorage.removeItem('edgeToken');$('workspace').hidden=$('nav').hidden=true;$('login').hidden=false;$('token').value=''}async function unlock(){try{await api('/research/batches');sessionStorage.setItem('edgeToken',token);$('login').hidden=true;$('workspace').hidden=$('nav').hidden=false;await load()}catch(e){$('loginError').textContent=e.message}}$('auth').onsubmit=e=>{e.preventDefault();token=$('token').value;unlock()};$('logout').onclick=lock;function tab(name){current=name;for(const n of ['home','markets','lab','accounts','data'])$(n).hidden=n!==name;document.querySelectorAll('nav button').forEach(b=>b.classList.toggle('active',b.dataset.tab===name));load()}document.querySelectorAll('nav button').forEach(b=>b.onclick=()=>tab(b.dataset.tab));$('refresh').onclick=load;
function stat(parent,label,value){const e=node('div','','metric');e.append(node('small',label),node('strong',value));parent.append(e)}
function strategyList(id,rows){const p=clear(id);if(!rows.length)return message(id,'No matching strategies.');const wrap=node('div','','ranking-wrap'),table=node('table','','ranking-table'),head=node('thead'),hr=node('tr');for(const label of ['Rank','Strategy','Balance','Return','Net P&L','Win rate','Closed / open','Expectancy','PF'])hr.append(node('th',label));head.append(hr);table.append(head);const body=node('tbody');for(const [i,s] of rows.entries()){const m=s.metrics||{},tr=node('tr');tr.append(node('td',String(s.rank??i+1).padStart(2,'0')));const identity=node('td'),button=node('button',s.name,'strategy-link');button.onclick=()=>inspect(s.id,s.name);identity.append(button,node('small',s.retirement?'Retired':s.paused?'Paused':s.reverse_of?(reverseReasons[s.scanner_reason]??'Awaiting worker confirmation')+' · '+s.direction:!s.account?'Awaiting admission':s.account.initial_balance!==1000?'Legacy':m.closed>=50?'50+ trades · '+s.direction:'Emerging · '+s.direction));tr.append(identity);const pnl=node('td',money(m.net_pnl_before_funding));pnl.style.color=m.net_pnl_before_funding>0?'#5bd6a0':m.net_pnl_before_funding<0?'#fda4af':'inherit';tr.append(node('td',money(s.account?.balance)),node('td',s.account_return_pct==null?'—':s.account_return_pct.toFixed(2)+'%'),pnl,node('td',m.win_rate==null?'—':(100*m.win_rate).toFixed(1)+'%'),node('td',(m.closed||0)+' / '+(m.open||0)),node('td',money(m.expectancy_usd)),node('td',m.profit_factor==null?'—':m.profit_factor.toFixed(2)));body.append(tr)}table.append(body);wrap.append(table);p.append(wrap)}
let detailEpoch=0;
const reverseReasons={
    scanning:'In active scanner',awaiting_scanner:'Awaiting worker confirmation',
    scanner_status_stale:'Worker status is stale',catalogue_limit:'Waiting for a catalogue slot',
    awaiting_capacity:'Waiting for forward capacity',paused:'Entries paused',retired:'Retired',
    unregistered:'Paper registration incomplete',account_disabled:'Account disabled',
    daily_limit:'Daily entry limit',daily_loss_limit:'Daily loss limit',position_limit:'Open position limit',
    warming_frames:'Waiting for candle history',stale_bars:'Waiting for current candles',
    missing_indicators:'Indicators missing',entry_rules_unmatched:'Entry conditions did not match',
    market_filter:'Market excluded by strategy filter',cooldown:'Market cooldown',
    entry_atr_unavailable:'ATR unavailable at fill',entry_reference_unavailable:'Reference price unavailable',
    entry_signal_expired:'Signal expired',entry_ledger_rejected:'Paper ledger rejected entry',
    entry_filled:'Paper entry filled'
};
function showReverseStatus(panel,d){
    const sc=d.scanner, activity=reverseReasons[sc.outcome]??sc.outcome?.replaceAll('_',' ')??'Awaiting an eligible market evaluation';
    const signal=d.pending[0]??d.last_signal;
    const g=node('div','','statgrid');
    stat(g,'Scanner',reverseReasons[sc.reason]??sc.reason);
    stat(g,'Original entries',d.original_paused?'Paused':'Enabled');
    stat(g,'Paper registration',d.registered?'Registered':'Missing');
    stat(g,'Capacity',d.capacity_state?.replaceAll('_',' ')??'Awaiting admission');
    stat(g,'Latest market activity',activity+(sc.symbol?' · '+sc.symbol:''));
    stat(g,'Indicator readiness',sc.missing??(sc.outcome==='warming_frames'||sc.outcome==='stale_bars'?'Waiting for candles':sc.outcome==='entry_rules_unmatched'||sc.outcome?.startsWith('signal_')?'Ready at last evaluation':'See latest market activity'));
    stat(g,'Paper signal',signal?signal.side.toUpperCase()+' · '+signal.symbol+' · '+new Date(signal.ts*1000).toLocaleString():'None observed');
    stat(g,'Pending signals',d.pending_count);
    stat(g,'Paper trades',d.trade_count);
    panel.replaceChildren(g);
}
async function followReverseStatus(panel,id){
    try{
        const d=await api('/research/strategies/'+encodeURIComponent(id)+'/reverse-status');
        if(panel.isConnected)showReverseStatus(panel,d);
    }catch(e){if(panel.isConnected)panel.textContent='Scanner status unavailable'}
    if(panel.isConnected)setTimeout(()=>{if(panel.isConnected&& !$('detail').hidden)followReverseStatus(panel,id)},5000);
}
async function inspect(id,name,reverseRequest){if(current!=='lab')tab('lab');const version=++detailEpoch;$('detail').hidden=false;message('detail','Loading strategy…');try{const d=await api('/research/strategies/'+encodeURIComponent(id));if(version!==detailEpoch)return;const p=clear('detail');const heading=node('div','','detail-heading');heading.append(node('small','STRATEGY / FORWARD RESULTS','eyebrow'),node('h2',name));const close=node('button','Close details');close.onclick=()=>{detailEpoch++;$('detail').hidden=true};heading.append(close);if(d.account?.initial_balance===1000){const reverse=node('button','Reverse strategy');heading.append(reverse);reverse.onclick=async()=>{if(!confirm('Create a fresh $1,000 inverse paper strategy and pause original entries? Existing positions remain managed.'))return;reverse.disabled=true;try{const result=await api('/research/strategies/'+encodeURIComponent(id)+'/reverse','POST');await inspect(result.id,'Reverse · '+name,result)}catch(e){alert(e.message)}finally{reverse.disabled=false}}}if(d.account){const pause=node('button','Loading entry status…');pause.disabled=true;heading.append(pause);const path='/research/strategies/'+encodeURIComponent(id)+'/pause';api(path).then(state=>{const render=()=>{pause.textContent=state.paused?'Resume entries':'Pause entries';pause.disabled=false};render();pause.onclick=async()=>{if(!confirm(state.paused?'Resume new paper entries?':'Pause new entries? Existing positions remain managed.'))return;pause.disabled=true;try{state=await api(path+'/'+(state.paused?'resume':'pause'),'POST')}catch(e){alert(e.message)}finally{render()}}}).catch(()=>{pause.textContent='Entry status unavailable'})}p.append(heading,node('p',d.hypothesis));if(d.reverse_comparison){const comparison=node('div','','statgrid');stat(comparison,'Original balance',money(d.reverse_comparison.original_account?.balance));stat(comparison,'Reverse balance',money(d.account?.balance));const original=node('button','Inspect original strategy');original.onclick=()=>inspect(d.reverse_comparison.original_id,'Original strategy');const scanner=node('section','Waiting for worker confirmation');p.append(node('h3','Reverse experiment'),comparison,original);if(reverseRequest)p.append(node('p',reverseRequest.created?'Reverse paper account created.':'Existing reverse paper account reused.'));p.append(scanner);followReverseStatus(scanner,id)}const cfg=d.definition?.execution||{};const configGrid=node('div','','statgrid');for(const [label,value] of [['Market',cfg.market??'All'],['Leverage',cfg.leverage??10],['Risk',((cfg.risk_pct??.05)*100)+'%'],['Daily cap',cfg.daily_max??6],['Cooldown',cfg.cooldown==null?'Original adaptive':cfg.cooldown+'s'],['Position cap',cfg.max_positions??'Original default'],['One per day',cfg.one_per_day?'Yes':'No'],['Gross target / stop',(d.definition.target_pct/d.definition.stop_pct).toFixed(2)]])stat(configGrid,label,value);p.append(node('h3','Execution configuration'),configGrid);const g=node('div','','statgrid');const m=d.metrics;stat(g,'Net P&L',money(m.net_pnl_before_funding));stat(g,'Drawdown',money(m.closed_pnl_drawdown));stat(g,'Profit factor',m.profit_factor==null?(m.closed>0&&m.net_pnl_before_funding>0?'No losses yet':'Pending'):m.profit_factor.toFixed(2));stat(g,'Closed trades',m.closed);stat(g,'Win rate',m.win_rate==null?'Pending':(100*m.win_rate).toFixed(1)+'%');stat(g,'Starting balance',money(d.account?.initial_balance));stat(g,'Balance',money(d.account?.balance));stat(g,'Average winner',money(m.average_winner));stat(g,'Average loser',money(m.average_loser));stat(g,'Wins / losses',m.wins+' / '+m.losses);stat(g,'Account growth',d.account?.initial_balance?((d.account.balance/d.account.initial_balance-1)*100).toFixed(2)+'%':'—');p.append(g,node('h3','Realised P&L history'));const points=d.pnl_history||[];if(points.length){const canvas=node('canvas','');canvas.width=640;canvas.height=200;canvas.style.width='100%';p.append(canvas);const ctx=canvas.getContext('2d');const values=[0,...points.map(x=>x.pnl)],lo=Math.min(...values),hi=Math.max(...values);ctx.strokeStyle='#6ee7b7';ctx.lineWidth=3;ctx.beginPath();values.forEach((v,i)=>{const x=12+i*616/Math.max(1,values.length-1),y=188-(v-lo)*176/Math.max(.01,hi-lo);if(i===0)ctx.moveTo(x,y);else ctx.lineTo(x,y)});ctx.stroke();p.append(node('small','Closed-trade cumulative P&L · not marked equity'))}else p.append(node('p','No closed trades yet.'));p.append(node('h3','Marked equity · last 7 days'));if(d.retirement)p.append(node('p','RETIRED · '+d.retirement.reason));const history=d.equity_history||[];const valid=history.filter(x=>x.equity!=null);if(valid.length){const cv=node('canvas','');cv.width=640;cv.height=220;cv.style.width='100%';p.append(cv);const cx=cv.getContext('2d'),lo=Math.min(...valid.map(x=>x.equity)),hi=Math.max(...valid.map(x=>x.equity));let pen=false;cx.strokeStyle='#60a5fa';cx.lineWidth=3;cx.beginPath();history.forEach((v,i)=>{if(v.equity==null){pen=false;return}const x=12+i*616/Math.max(1,history.length-1),y=208-(v.equity-lo)*196/Math.max(.01,hi-lo);if(pen)cx.lineTo(x,y);else cx.moveTo(x,y);pen=true});cx.stroke();const scrub=node('input','');scrub.type='range';scrub.min=0;scrub.max=history.length-1;scrub.value=history.length-1;scrub.style.width='100%';const read=node('p','');const show=()=>{const v=history[Number(scrub.value)];read.textContent=new Date(v.ts*1000).toLocaleString()+' · Equity '+money(v.equity)+' · Balance '+money(v.balance)};scrub.oninput=show;show();p.append(scrub,read)}else p.append(node('p','Waiting for fresh equity snapshots.'));p.append(node('h3','Trade journal'));const journal=node('div','');p.append(journal);const controls=node('div','','toolbar'),filter=node('select',''),search=node('input','');for(const [v,l] of [['all','All trades'],['open','Open'],['closed','Closed'],['long','Long'],['short','Short']]){const o=node('option',l);o.value=v;filter.append(o)}search.placeholder='Search market';controls.append(filter,search);journal.append(controls);const list=node('div','');journal.append(list);let trades=[...(d.open_positions||[]),...d.trades.filter(t=>t.exit_ts!=null)],offset=d.trades.length;const fmt=x=>x==null?'—':Number(x).toPrecision(8).replace(/(\\.\\d*?[1-9])0+$/,'$1').replace(/\\.0+$/,'');const date=x=>x==null?'—':new Date(x*1000).toLocaleString();function renderJournal(){list.replaceChildren();const selected=trades.filter(t=>(filter.value==='all'||(filter.value==='open'?t.exit_ts==null:filter.value==='closed'?t.exit_ts!=null:t.side===filter.value))&&t.symbol.includes(search.value.toUpperCase()));for(const t of selected){const closed=t.exit_ts!=null,card=node('article','','strategy-card journal-card');card.append(node('small',t.side.toUpperCase()+' · '+(closed?'CLOSED · '+t.reason:'OPEN'),'eyebrow'),node('h3',t.symbol));const outcome=closed?t.realized:t.unrealized_estimate;const headline=node('strong',money(outcome),'trade-outcome');headline.style.color=outcome>0?'#6ee7b7':outcome<0?'#fda4af':'inherit';card.append(node('small',closed?'REALISED RESULT':'ESTIMATED OPEN P&L'),headline);const g=node('div','','statgrid');for(const [label,val] of [['Entry price',fmt(t.entry)],['Exit price',fmt(t.exit_price)],['Stop (last recorded)',fmt(t.stop)],['Take profit',fmt(t.target)],['Position notional',money(t.entry*t.qty)],['Quantity',fmt(t.qty)],['Entry fee',money(t.entry_fee)],['Exit fee',money(t.exit_fee)],['Realised R',closed&&t.planned_risk>0?(t.realized/t.planned_risk).toFixed(2)+'R':'—'],['Price source',t.price_source??t.symbol.split(':')[0]],['Mark status',t.mark_status??'Not recorded'],['Mark age',t.mark_age_seconds==null?'—':t.mark_age_seconds.toFixed(1)+'s'],['Mark price',fmt(t.mark_price)],['Distance to SL',t.stop_distance_pct==null?'—':t.stop_distance_pct.toFixed(2)+'%'],['Distance to TP',t.target_distance_pct==null?'—':t.target_distance_pct.toFixed(2)+'%'],['Reward:risk (initial)',t.initial_stop!=null&&Math.abs(t.entry-t.initial_stop)>0?(Math.abs(t.target-t.entry)/Math.abs(t.entry-t.initial_stop)).toFixed(2)+':1':'—'],['Planned risk',money(t.planned_risk)],['Margin',money(t.margin)],['Leverage',t.leverage==null?'—':t.leverage+'×'],['Net return on notional',closed?(100*t.realized/(t.entry*t.qty)).toFixed(2)+'%':'—']])stat(g,label,val);card.append(g,node('p','Opened: '+date(t.entry_ts)),node('p','Closed: '+date(t.exit_ts)),node('small',closed?'Duration: '+Math.round(t.exit_ts-t.entry_ts)+' seconds':'Scheduled expiry: '+date(t.expires)));list.append(card)}if(!selected.length)list.append(node('p','No matching trades.'))}filter.onchange=search.oninput=renderJournal;renderJournal();const more=node('button','Load older trades');more.hidden=d.trades.length<100;more.onclick=async()=>{more.disabled=true;try{const next=await api('/research/strategies/'+encodeURIComponent(id)+'?offset='+offset);offset+=next.trades.length;const known=new Set(trades.map(t=>t.id));trades.push(...next.trades.filter(t=>!known.has(t.id)));renderJournal();more.hidden=next.trades.length<100}catch(e){more.textContent='Retry loading older trades'}finally{more.disabled=false}};journal.append(more);const rules=node('details','');rules.append(node('summary','Strategy rules'),node('pre',JSON.stringify(d.definition,null,2)));p.append(rules);p.scrollIntoView({behavior:'smooth'})}catch(e){message('detail',e.message)}}
function terminalTable(id,headers,rows){const p=clear(id);if(!rows.length)return message(id,'No matching records.');const wrap=node('div','','ranking-wrap'),table=node('table','','ranking-table'),head=node('thead'),hr=node('tr');for(const h of headers)hr.append(node('th',h));head.append(hr);table.append(head);const body=node('tbody');for(const values of rows){const tr=node('tr');for(const v of values){const td=node('td','');if(v instanceof HTMLElement)td.append(v);else td.textContent=v??'—';tr.append(td)}body.append(tr)}table.append(body);wrap.append(table);p.append(wrap)}
function markets(){const q=$('marketSearch').value.toUpperCase();const rows=marketRows.filter(x=>String(x.symbol).includes(q));$('marketSummary').textContent=rows.length+' matching / '+marketRows.length+' Bitunix markets · reference prices, not active feed status';terminalTable('marketList',['Market','Last price'],rows.map(t=>[t.symbol,t.lastPrice??'—']))} $('marketSearch').oninput=markets;
function experimentTable(strategies){const render=()=>{const key=$('experimentGroup').value,groups=new Map();for(const s of strategies){if(!s.account||s.account.initial_balance!==1000)continue;const value=s.execution?.[key]??'Original defaults';const g=groups.get(value)||{n:0,closed:0,pnl:0,open:0,qualified:0};g.n++;g.closed+=s.metrics.closed||0;g.open+=s.metrics.open||0;g.pnl+=s.metrics.net_pnl_before_funding||0;g.qualified+=s.metrics.closed>=50?1:0;groups.set(value,g)}terminalTable('experiments',['Setting','Strategies','Closed / open','Net P&L','P&L / closed','50+ trades'],Array.from(groups.entries()).map(([k,g])=>[String(k),g.n,g.closed+' / '+g.open,money(g.pnl),g.closed?money(g.pnl/g.closed):'Pending',g.qualified]))};$('experimentGroup').onchange=render;render()}
function renderPumpWatch(d){const rows=d.candidates||[];$("pumpStatus").textContent=(d.status||"unknown").replaceAll("_"," ")+" · "+rows.length+" pump windows · "+(d.confirmed_reversals||0)+" reversal-qualified";terminalTable("pumpCandidates",["Market","Window","Gain from low","Drawdown from peak","Retracement","Hourly reversal"],rows.map(x=>[x.symbol,x.window,Number(x.gain_pct).toFixed(1)+"%",(100-100*Number(x.last)/Number(x.peak)).toFixed(1)+"%",Number(x.retracement_pct).toFixed(1)+"%",x.reversal_confirmed?x.reversal_reason:"Waiting"]))}
async function refreshPumpWatch(){try{renderPumpWatch(await api("/research/pump-swing/candidates"))}catch(e){$("pumpStatus").textContent="Scanner unavailable: "+e.message}}
$("pumpRefresh").onclick=refreshPumpWatch;
$("pumpGenerate").onclick=async()=>{const b=$("pumpGenerate");b.disabled=true;$("pumpStatus").textContent="Queueing up to 20 dedicated strategies…";try{const r=await fetch("/research/pump-swing/generate",{method:"POST",headers:{Authorization:"Bearer "+token,"Content-Type":"application/json"},body:JSON.stringify({count:20})});const d=await r.json();if(!r.ok)throw Error(typeof d.detail==="string"?d.detail:"Generation failed");$("pumpStatus").textContent="Generation queued · "+d.max_candidates+" candidates; they will enter forward paper testing."}catch(e){$("pumpStatus").textContent=e.message}finally{b.disabled=false}};
function batchTable(runs){terminalTable('batches',['Run','Status','Accepted','Rejected'],runs.slice().sort((a,b)=>b.day.localeCompare(a.day)).map(x=>{let d={};try{d=JSON.parse(x.detail)||{}}catch{}return [x.day,x.status,Array.isArray(d.accepted_ids)?d.accepted_ids.length:'—',typeof d.rejected==='number'?d.rejected:'—']}))}
function accountTable(accounts,names){const render=()=>{const scope=$('accountScope').value,q=$('accountSearch').value.toLowerCase(),rows=accounts.filter(a=>(scope==='all'||(scope==='current'?a.initial_balance===1000:a.initial_balance!==1000))&&(names.get(a.id)||a.id).toLowerCase().includes(q));const key=$('accountSort').value,sign=$('accountOrder').value==='asc'?1:-1,val=a=>key==='return'?(a.initial_balance?a.balance/a.initial_balance-1:null):key==='balance'?a.balance:key==='equity'?a.equity_before_funding:a.open_positions;rows.sort((a,b)=>{const x=val(a),y=val(b);return x==null?(y==null?a.id.localeCompare(b.id):1):y==null?-1:sign*(x-y)||a.id.localeCompare(b.id)});const summary=clear('accountSummary');stat(summary,'Accounts',rows.length);stat(summary,'Realised balance',money(rows.reduce((n,a)=>n+a.balance,0)));stat(summary,'Open positions',rows.reduce((n,a)=>n+a.open_positions,0));stat(summary,'Marked equity',rows.every(a=>a.equity_before_funding!=null)?money(rows.reduce((n,a)=>n+a.equity_before_funding,0)):'Incomplete marks');terminalTable('accountList',['Account','Balance','Equity','Growth','Open'],rows.map(a=>{const b=node('button',names.get(a.id)||a.id.slice(0,12),'strategy-link');b.onclick=()=>inspect(a.id,names.get(a.id)||a.id);return [b,money(a.balance),money(a.equity_before_funding),a.initial_balance?((a.balance/a.initial_balance-1)*100).toFixed(2)+'%':'—',a.open_positions]}))};$('accountSearch').oninput=$('accountScope').onchange=$('accountSort').onchange=$('accountOrder').onchange=render;render()}
function coverageTable(d){const p=clear('coverageSummary');stat(p,'Stored candle series',d.candles.length);stat(p,'Stored candles',d.candles.reduce((n,x)=>n+Number(x.bars),0).toLocaleString());stat(p,'Recorded trade markets',d.trades.length);const render=()=>{const q=$('coverageSearch').value.toUpperCase(),f=$('coverageFrame').value;terminalTable('coverage',['Market','Frame','Bars'],d.candles.filter(x=>x.symbol.includes(q)&&(f==='all'||String(x.frame)===f)).map(x=>[x.symbol,x.frame/60+'m',x.bars]))};$('coverageSearch').oninput=$('coverageFrame').onchange=render;render()}
async function load(){const version=++epoch;const active=current;try{$('connection').textContent='Refreshing…';if(active==='home'){const [l,e,h]=await Promise.all([api('/research/leaderboard'),api('/research/equity'),api('/system/worker')]);if(version!==epoch)return;const s=l.strategies||[],a=e.accounts||[];const p=clear('metrics');for(const [label,val] of [['Realised P&L (current accounts)',money(s.filter(x=>x.account&&x.account.initial_balance===1000).reduce((n,x)=>n+(x.metrics.net_pnl_before_funding||0),0))],['Active strategies',s.filter(x=>!x.retirement&&x.account&&x.account.initial_balance===1000).length],['New paper accounts',a.filter(x=>x.initial_balance===1000).length],['New closed trades',s.filter(x=>x.account&&x.account.initial_balance===1000).reduce((n,x)=>n+(x.metrics.closed||0),0)],['New open positions',a.filter(x=>x.initial_balance===1000).reduce((n,x)=>n+x.open_positions,0)],['Legacy accounts',a.filter(x=>x.initial_balance!==1000).length],['Legacy open positions',a.filter(x=>x.initial_balance!==1000).reduce((n,x)=>n+x.open_positions,0)]]){const m=node('div','','metric');m.append(node('small',label),node('strong',val));p.append(m)}message('health',h.status==='fresh'?'Collector reporting · '+h.events_processed+' events':'Collector stale or not running');strategyList('top',s.filter(x=>!x.retirement&&x.account?.initial_balance===1000&&x.metrics.closed>0&&x.account_return_pct>0).sort((a,b)=>b.account_return_pct-a.account_return_pct||a.id.localeCompare(b.id)).slice(0,3).map((x,i)=>({...x,rank:i+1})))}else if(active==='markets'){const d=await api('/market/tickers');if(version!==epoch)return;marketRows=(d.tickers||[]).filter(x=>String(x.symbol).endsWith('USDT'));markets()}else if(active==='lab'){const [l,b,pump]=await Promise.all([api('/research/leaderboard'),api('/research/batches'),api('/research/pump-swing/candidates')]);if(version!==epoch)return;renderPumpWatch(pump);const strategies=l.strategies||[];const filtered=()=>{const search=$('strategySearch').value.toLowerCase(),mode=$('rankSort').value;const scope=$('strategyScope').value;const reversed=scope==='reverse';$('leaderboardTitle').textContent=reversed?'Reverse leaderboard':'Strategy leaderboard';const scoped=strategies.filter(s=>scope==='all'||(reversed?!!s.reverse_of:scope==='24/7'?s.hypothesis.startsWith('24/7 top-5 clone of '):scope==='pump'?s.execution?.market==='pump_swings':s.direction===scope||s.direction==='both'));const rows=scoped.filter(s=>s.metrics.closed>=Number($('rankMinimum').value)&&(s.name+' '+s.hypothesis+' '+s.id).toLowerCase().includes(search)&&($('styleFilter').value==='all'||s.style===$('styleFilter').value)&&($('resultFilter').value==='all'||($('resultFilter').value==='retired'?!!s.retirement:!s.retirement&&($('resultFilter').value==='active'||($('resultFilter').value==='positive'?s.account?.initial_balance===1000&&s.metrics.closed>0&&s.account_return_pct>0:$('resultFilter').value==='losing'?s.account?.initial_balance===1000&&s.metrics.closed>0&&s.account_return_pct<0:s.metrics.closed>=50)))));const keys={pnl:'net_pnl_before_funding',expectancy:'expectancy_usd',win:'win_rate',closed:'closed',pf:'profit_factor',open:'open',drawdown:'closed_pnl_drawdown',today:'pnl_today',week:'pnl_7d',month:'pnl_30d'};const val=s=>mode==='evidence'?-s.research_rank:mode==='return'?s.account_return_pct:mode==='balance'?s.account?.balance:s.metrics[keys[mode]];const sign=$('rankOrder').value==='asc'?1:-1;rows.sort((a,b)=>{const x=val(a),y=val(b);return x==null?(y==null?a.id.localeCompare(b.id):1):y==null?-1:sign*(x-y)||a.id.localeCompare(b.id)});$('strategySummary').textContent=rows.length+' of '+scoped.length+' strategies · 50 trades is a sample milestone, not proof of edge';strategyList('strategies',rows.map((s,i)=>({...s,rank:i+1})))};$('strategyScope').onchange=$('styleFilter').onchange=$('resultFilter').onchange=$('rankSort').onchange=$('rankOrder').onchange=$('rankMinimum').onchange=$('strategySearch').oninput=filtered;filtered();batchTable(b.runs||[]);experimentTable(strategies)}else if(active==='accounts'){const [d,l]=await Promise.all([api('/research/equity'),api('/research/leaderboard')]);if(version!==epoch)return;accountTable(d.accounts||[],new Map(l.strategies.map(s=>[s.id,s.name])))}else{const d=await api('/research/data/coverage');if(version!==epoch)return;coverageTable(d)}if(version===epoch)$('connection').textContent='Updated '+new Date().toLocaleTimeString()}catch(e){if(version===epoch)$('connection').textContent=e.message}}$('generate').onclick=()=>{$('builder').hidden=!$('builder').hidden};$('builder').onsubmit=async e=>{e.preventDefault();const v=k=>$('cfg_'+k).value,n=k=>Number(v(k));const config={count:n('count'),direction:v('direction'),style:v('style'),strictness:v('strictness'),rr:n('rr'),target_pct:n('tp')/100,stop_pct:n('sl')/100,notes:v('notes'),execution:{market:v('market'),daily_max:n('daily_max'),cooldown:n('cooldown'),leverage:n('leverage'),risk_pct:n('risk_pct'),max_positions:n('max_positions'),one_per_day:v('one_per_day')==='true'}};$('submitBuilder').disabled=true;try{const r=await fetch('/research/generate',{method:'POST',headers:{Authorization:'Bearer '+token,'Content-Type':'application/json'},body:JSON.stringify(config)});const d=await r.json();if(!r.ok)throw Error(typeof d.detail==='string'?d.detail:'Generation failed');$('generation').textContent='Queued: '+d.max_candidates+' candidates. Check AI Lab for results.'}catch(e){$('generation').textContent=e.message}finally{$('submitBuilder').disabled=false}};if(token)unlock();let autoRefreshing=false;setInterval(async()=>{if(!token||document.hidden||$('workspace').hidden||autoRefreshing||!['home','lab','accounts'].includes(current)||$('connection').textContent==='Refreshing…')return;autoRefreshing=true;try{await load()}finally{autoRefreshing=false}},30000);</script></body></html>"""


@app.get("/research/leaderboard")
def universal_leaderboard(reverse_only: bool = False,sort: str = "",order: str = "desc",minimum: int = 0,scope: str = "all",status: str = "current",outcome: str = "all"):
    from leaderboard_sort import rank_rows,period_metrics,SORTS
    as_of=time.time()
    from universal import UniversalLedger
    from factory import Factory
    from feedback import metrics
    import json
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    f=Factory(path)
    ledger=UniversalLedger(path)
    try:
        f.db.commit()
        f.db.execute("CREATE TABLE IF NOT EXISTS research_retired(id TEXT PRIMARY KEY, retired_ts REAL NOT NULL, reason TEXT NOT NULL)")
        f.db.commit()
        retired={x["id"]:dict(x) for x in f.db.execute("SELECT * FROM research_retired")}
        paused={x["id"] for x in ledger.db.execute("SELECT id FROM research_paused")}
        fresh_after=time.time()-30
        scanner_reasons={row["id"]:row["reason"] for row in ledger.db.execute(
            "SELECT id,reason FROM research_reverse_scan WHERE checked_at>=?",(fresh_after,),
        )}
        results=[]
        for s in f.db.execute("SELECT * FROM strategy_registry").fetchall():
            spec=json.loads(s["definition"])
            if reverse_only and not spec.get("reverse_of"):
                continue
            account=ledger.db.execute("SELECT * FROM research_accounts WHERE id=?",(s["id"],)).fetchone()
            positions=ledger.db.execute("SELECT * FROM research_positions WHERE account_id=?",(s["id"],)).fetchall()
            m=metrics(positions)
            m.update(period_metrics(positions,as_of))
            evidence={}
            for e in f.db.execute("SELECT phase,metrics FROM strategy_evidence WHERE strategy_id=? ORDER BY end_ts,id",(s["id"],)):
                evidence[e["phase"]]=json.loads(e["metrics"])
            names=list(dict.fromkeys(r["feature"].replace("_"," ").title() for rules in spec["entries"].values() for r in rules))
            name=" + ".join(names[:3])+" · "+spec["direction"].title()
            if spec.get("reverse_of"): name="Reverse · "+name
            results.append({"reverse_of":spec.get("reverse_of"),"scanner_reason":scanner_reasons.get(s["id"]),"paused":s["id"] in paused,"retirement":retired.get(s["id"]),"id":s["id"],"name":name,"direction":spec["direction"],"hypothesis":s["hypothesis"],"parent_id":s["parent_id"],"account":dict(account) if account else None,"metrics":m,"execution":spec.get("execution",{}),"evidence":evidence,"style":"scalp" if (spec.get("hold_seconds") or 3153600000)<=300 else "intraday" if (spec.get("hold_seconds") or 3153600000)<=14400 else "swing"})
        # Give the persistent top-five clones a stable, human-readable name
        # instead of exposing only their generated hash in the leaderboard.
        names_by_id={row["id"]:row["name"] for row in results}
        for row in results:
            if row["hypothesis"].startswith("24/7 top-5 clone of "):
                parent_name=names_by_id.get(row["parent_id"], row["parent_id"][:12])
                row["name"]="24/7 Top-5 · "+parent_name
        results.sort(key=lambda x:(not x["retirement"],x["metrics"]["closed"]>=50 and (x["metrics"]["expectancy_usd"] or 0)>0,x["metrics"]["expectancy_usd"] if x["metrics"]["expectancy_usd"] is not None else float("-inf")),reverse=True)
        for i,row in enumerate(results,1): row["research_rank"]=i
        def growth(row):
            account=row["account"]
            return account["balance"]/account["initial_balance"]-1 if account and account["initial_balance"]>0 else float("-inf")
        results.sort(key=lambda row:(not bool(row["account"] and row["account"]["initial_balance"]==1000),row["metrics"]["closed"]<50,-growth(row),row["id"]))
        for i,row in enumerate(results,1):
            row["rank"]=i
            row["account_return_pct"]=100*growth(row) if row["account"] and row["account"]["initial_balance"]>0 else None
        if sort or outcome!="all":
            try: results=rank_rows(results,sort or "return",order,minimum,scope,status,outcome)
            except ValueError as exc: raise HTTPException(422,str(exc))
        return {"strategies":results,"execution_enabled":False,"ranking":sort or "account_return","sort_label":SORTS.get(sort,"Account return / sample priority"),"updated_at":as_of}
    finally:
        ledger.db.close()
        f.db.close()

@app.post("/research/leaderboard/recreate-top5")
def recreate_top5_leaderboard():
    """Create one fresh 24/7 paper clone of each current top-five strategy.

    The source accounts and their history are untouched.  Clones have no
    daily entry cap (daily_max=0), no one-per-market restriction, and exactly
    three concurrent open-position slots.
    """
    import hashlib, json
    from factory import canonical
    from dynamic import DynamicWorker
    ranked=universal_leaderboard()["strategies"]
    top=[row for row in ranked
         if row.get("account") and row["account"].get("initial_balance")==1000
         and not row.get("retirement") and not row.get("reverse_of")
         and not row.get("paused")
         and row["metrics"]["closed"]>=50
         and (row["metrics"]["expectancy_usd"] or 0)>0
         and (row["metrics"]["profit_factor"] or 0)>=1.3]
    top=top[:5]
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    worker=DynamicWorker(path)
    db=worker.db
    created=[]
    try:
        with db:
            for row in top:
                source_id=row["id"]
                existing=db.execute(
                    "SELECT id FROM strategy_registry WHERE parent_id=? AND hypothesis LIKE ? ORDER BY created_ts,id LIMIT 1",
                    (source_id,"24/7 top-5 clone of "+source_id[:12]+"%"),
                ).fetchone()
                if existing:
                    created.append({"source_id":source_id,"id":existing["id"],"name":"24/7 Top-5 · "+row["name"],"created":False})
                    continue
                source=db.execute("SELECT definition,hypothesis FROM strategy_registry WHERE id=?",(source_id,)).fetchone()
                if not source: continue
                spec=json.loads(source["definition"])
                execution=dict(spec.get("execution") or {})
                execution.update({"daily_max":0,"max_positions":3,"cooldown":0,"one_per_day":False})
                spec["execution"]=execution
                body=canonical(spec)
                child=hashlib.sha256(body.encode()).hexdigest()
                hypothesis="24/7 top-5 clone of "+source_id[:12]+": "+source["hypothesis"]
                db.execute("INSERT INTO strategy_registry VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
                           (child,source_id,body,hypothesis,time.time()))
                db.execute("INSERT INTO research_accounts VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING",
                           (child,1000,1000,1000))
                db.execute("INSERT INTO dynamic_active VALUES(?,?) ON CONFLICT(id) DO NOTHING",(child,body))
                created.append({"source_id":source_id,"id":child,"name":"24/7 Top-5 · "+row["name"],"created":True})
        return {"created":created,"count":len(created),"daily_max":0,"max_positions":3,"execution_enabled":False}
    finally:
        db.close()

@app.post("/research/strategies/{strategy_id}/reverse")
def reverse_strategy(strategy_id:str):
    import hashlib,json
    from factory import canonical,reverse_spec,reverse_contract_status
    from dynamic import DynamicWorker
    from research_reverse import read_status
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    worker=DynamicWorker(path)
    db=worker.db
    try:
        with db:
            # Serialize repeated reversals and parent entry/resume on the account row.
            db.execute("UPDATE research_accounts SET balance=balance WHERE id=?",(strategy_id,))
            source=db.execute("SELECT s.*,a.initial_balance FROM strategy_registry s JOIN research_accounts a ON a.id=s.id WHERE s.id=?",(strategy_id,)).fetchone()
            if not source or source["initial_balance"]!=1000:
                raise HTTPException(404,"Current paper strategy not found")
            # Reversal is a one-to-one operation.  Repeated taps, Telegram
            # retries, or dashboard refreshes must return the existing child;
            # they must never generate another batch of strategies.
            children=db.execute("""
                SELECT s.id,s.definition,a.balance FROM strategy_registry s
                JOIN research_accounts a ON a.id=s.id
                WHERE s.parent_id=?
                ORDER BY s.created_ts,s.id
            """,(strategy_id,)).fetchall()
            # A clone or evolved child is not necessarily a reversal.
            reversals=[row for row in children if json.loads(row["definition"]).get("reverse_of")==strategy_id]
            existing=next((row for row in reversals if reverse_contract_status(json.loads(source["definition"]),json.loads(row["definition"]),strategy_id)["status"]=="exact_inverse"),None)
            if existing is None and reversals: existing=reversals[0]
            if existing:
                contract=reverse_contract_status(json.loads(source["definition"]),json.loads(existing["definition"]),strategy_id)
                if contract["status"]!="exact_inverse":
                    raise HTTPException(409,detail={"message":"Existing reversal does not match the exact inverse contract. Existing trades and strategy are unchanged; explicit replacement is required.","id":existing["id"],"contract":contract})
                # An explicit repeat of Reverse restores the promised parent
                # entry pause, but never modifies already open positions.
                db.execute("INSERT INTO research_paused VALUES(?) ON CONFLICT DO NOTHING",(strategy_id,))
                log.info("REVERSE IDEMPOTENT | parent=%s child=%s created=0",strategy_id[:12],existing["id"][:12])
                return {**read_status(db,existing["id"],strategy_id),"created":False,"balance":existing["balance"]}
            try:
                spec=reverse_spec(json.loads(source["definition"]),strategy_id)
            except ValueError as exc:
                raise HTTPException(422,str(exc))
            body=canonical(spec)
            child=hashlib.sha256(body.encode()).hexdigest()
            db.execute("INSERT INTO strategy_registry VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING",(child,strategy_id,body,"Reverse of "+strategy_id[:12]+": "+source["hypothesis"],time.time()))
            created=bool(db.execute("INSERT INTO research_accounts VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING",(child,1000,1000,1000)).rowcount)
            if not db.execute("SELECT 1 FROM research_retired WHERE id=?",(child,)).fetchone():
                db.execute("INSERT INTO dynamic_active VALUES(?,?) ON CONFLICT(id) DO NOTHING",(child,body))
            db.execute("INSERT INTO research_paused VALUES(?) ON CONFLICT DO NOTHING",(strategy_id,))
            log.info("REVERSE CREATED | parent=%s child=%s created=1",strategy_id[:12],child[:12])
            balance=db.execute("SELECT balance FROM research_accounts WHERE id=?",(child,)).fetchone()["balance"]
        return {**read_status(db,child,strategy_id),"created":created,"balance":balance}
    finally:
        db.close()


@app.get("/research/strategies/{strategy_id}/reverse-status")
def reverse_strategy_status(strategy_id:str):
    import json
    from research_reverse import read_status
    from storage import connect
    db=connect(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        row=db.execute("SELECT definition FROM strategy_registry WHERE id=?",(strategy_id,)).fetchone()
        parent=json.loads(row["definition"]).get("reverse_of") if row else None
        if not parent:
            raise HTTPException(404,"Reversed paper strategy not found")
        return read_status(db,strategy_id,parent)
    finally:
        db.close()


@app.get("/research/strategies/{strategy_id}/pause")
def strategy_pause_status(strategy_id:str):
    from universal import UniversalLedger
    ledger=UniversalLedger(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        if not ledger.db.execute("SELECT 1 FROM research_accounts WHERE id=?",(strategy_id,)).fetchone(): raise HTTPException(404,"Account not found")
        return {"paused":bool(ledger.db.execute("SELECT 1 FROM research_paused WHERE id=?",(strategy_id,)).fetchone())}
    finally: ledger.db.close()

@app.post("/research/strategies/{strategy_id}/pause/{action}")
def strategy_pause_change(strategy_id:str,action:str):
    from universal import UniversalLedger
    if action not in ("pause","resume"): raise HTTPException(422,"Invalid action")
    ledger=UniversalLedger(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        with ledger.db:
            if not ledger.db.execute("UPDATE research_accounts SET balance=balance WHERE id=?",(strategy_id,)).rowcount: raise HTTPException(404,"Account not found")
            if action=="pause": ledger.db.execute("INSERT INTO research_paused VALUES(?) ON CONFLICT DO NOTHING",(strategy_id,))
            else: ledger.db.execute("DELETE FROM research_paused WHERE id=?",(strategy_id,))
        return {"paused":action=="pause"}
    finally: ledger.db.close()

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
        parent=result["definition"].get("reverse_of")
        if parent:
            from factory import reverse_contract_status
            parent_definition=f.db.execute("SELECT definition FROM strategy_registry WHERE id=?",(parent,)).fetchone()
            result["reverse_contract"]=reverse_contract_status(json.loads(parent_definition["definition"]),result["definition"],parent) if parent_definition else {"status":"parent_missing"}
            original=ledger.db.execute("SELECT initial_balance,balance FROM research_accounts WHERE id=?",(parent,)).fetchone()
            result["reverse_comparison"]={"original_id":parent,"original_account":dict(original) if original else None}
        from feedback import metrics
        positions=ledger.db.execute("SELECT * FROM research_positions WHERE account_id=? ORDER BY exit_ts,id",(strategy_id,)).fetchall()
        result["metrics"]=metrics(positions)
        wins=[p["realized"] for p in positions if p["exit_ts"] is not None and p["realized"]>0]
        losses=[p["realized"] for p in positions if p["exit_ts"] is not None and p["realized"]<0]
        result["metrics"].update(wins=len(wins),losses=len(losses),average_winner=sum(wins)/len(wins) if wins else None,average_loser=sum(losses)/len(losses) if losses else None)
        result["open_positions"]=[]
        result["account"]=dict(account) if (account:=ledger.db.execute("SELECT * FROM research_accounts WHERE id=?",(strategy_id,)).fetchone()) else None
        for p in positions:
            if p["exit_ts"] is not None: continue
            item=dict(p)
            risk=ledger.db.execute("SELECT * FROM research_position_risk WHERE id=?",(p["id"],)).fetchone()
            if risk: item.update({k:risk[k] for k in ("planned_risk","initial_stop","margin","leverage")})
            mark=ledger.db.execute("SELECT ts,price FROM research_prices WHERE symbol=?",(p["symbol"],)).fetchone()
            from price_integrity import mark_details
            item.update(mark_details(p,mark,time.time()))
            result["open_positions"].append(item)
        total=0.
        history=[]
        for p in positions:
            if p["exit_ts"] is not None:
                total+=p["realized"]
                history.append({"ts":p["exit_ts"],"pnl":total})
        result["pnl_history"]=history
        ledger.db.execute("CREATE TABLE IF NOT EXISTS research_equity_history(account_id TEXT NOT NULL,ts REAL NOT NULL,balance REAL NOT NULL,equity REAL,stale_positions INTEGER NOT NULL,PRIMARY KEY(account_id,ts))")
        ledger.db.execute("CREATE TABLE IF NOT EXISTS research_retired(id TEXT PRIMARY KEY,retired_ts REAL NOT NULL,reason TEXT NOT NULL)")
        ledger.db.commit()
        result["equity_history"]=[dict(x) for x in reversed(ledger.db.execute("SELECT * FROM research_equity_history WHERE account_id=? ORDER BY ts DESC LIMIT 2016",(strategy_id,)).fetchall())]
        retired=ledger.db.execute("SELECT * FROM research_retired WHERE id=?",(strategy_id,)).fetchone()
        result["retirement"]=dict(retired) if retired else None
        result["evidence"]=[dict(e) for e in f.db.execute("SELECT * FROM strategy_evidence WHERE strategy_id=? ORDER BY end_ts DESC LIMIT 100",(strategy_id,))]
        result["trades"]=[dict(p) for p in ledger.db.execute("SELECT p.*,r.planned_risk,r.initial_stop,r.margin,r.leverage FROM research_positions p LEFT JOIN research_position_risk r ON r.id=p.id WHERE p.account_id=? ORDER BY p.entry_ts DESC,p.id LIMIT ? OFFSET ?",(strategy_id,limit,offset))]
        return result
    finally:
        ledger.db.close()
        f.db.close()


@app.get("/research/price-audit")
def research_price_audit():
    from dynamic import DynamicWorker
    from price_integrity import open_price_audit
    worker=DynamicWorker(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try: return open_price_audit(worker.db,include_gap_records=True)
    finally: worker.db.close()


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


@app.get("/research/trade-alerts")
def trade_alerts():
    from universal import UniversalLedger
    ledger=UniversalLedger(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        ledger.db.execute("CREATE TABLE IF NOT EXISTS research_alert_sent(id TEXT PRIMARY KEY)")
        ledger.db.commit()
        rows=ledger.db.execute("""SELECT p.*,s.hypothesis FROM research_positions p JOIN strategy_registry s ON s.id=p.account_id
          JOIN research_accounts ra ON ra.id=p.account_id WHERE ra.initial_balance=1000 AND p.entry_ts>=? AND NOT EXISTS (SELECT 1 FROM research_alert_sent a WHERE a.id=p.id)
          ORDER BY p.entry_ts,p.id LIMIT 500""",(time.time()-3600,)).fetchall()
        alerts=[]
        for p in rows:
            m=ledger.db.execute("""SELECT count(*) AS closed_count,coalesce(sum(realized),0) AS net_pnl,coalesce(sum(CASE WHEN realized>0 THEN realized ELSE 0 END),0) AS gross_gain,coalesce(sum(CASE WHEN realized<0 THEN -realized ELSE 0 END),0) AS gross_loss FROM research_positions WHERE account_id=? AND exit_ts<?""",(p["account_id"],p["entry_ts"])).fetchone()
            n,net,gain,loss=(m[k] for k in ("closed_count","net_pnl","gross_gain","gross_loss"))
            if True:
                alerts.append({**dict(p),"closed":n,"expectancy":net/n if n else None,"profit_factor":gain/loss if loss else None})
        closed=ledger.db.execute("""SELECT p.*,s.hypothesis FROM research_positions p JOIN strategy_registry s ON s.id=p.account_id JOIN research_accounts ra ON ra.id=p.account_id
          WHERE ra.initial_balance=1000 AND p.exit_ts>=? AND NOT EXISTS (SELECT 1 FROM research_alert_sent a WHERE a.id=p.id || ':closed')
          ORDER BY p.exit_ts,p.id LIMIT 10""",(time.time()-3600,)).fetchall()
        closed_alerts=[dict(p) for p in closed]
        alerts=alerts[:10]
        if alerts or closed_alerts:
            ranked=universal_leaderboard()["strategies"]
            for alert in alerts+closed_alerts:
                for rank,strategy in enumerate(ranked,1):
                    if strategy["id"]!=alert["account_id"]: continue
                    account=strategy["account"]
                    if account:
                        alert.update(account_balance=account["balance"],account_return_pct=100*(account["balance"]/account["initial_balance"]-1),leaderboard_rank=rank,leaderboard_total=len(ranked),strategy_name=strategy["name"])
                    alert["reverse_of"]=strategy.get("reverse_of")
                    config=strategy.get("execution") or {}
                    # Keep the execution track visible to Telegram.  The AI-generated
                    # hypothesis/name is deliberately generic, so without this field a
                    # pump-watch entry is indistinguishable from a normal short.
                    alert["execution"] = config
                    alert["strategy_track"] = "PUMP SWING / SNIPER" if config.get("market") == "pump_swings" else "STANDARD"
                    alert["pump_target"] = config.get("pump_target")
                    day=int(time.time()//86400)*86400
                    counts=ledger.db.execute("SELECT count(CASE WHEN entry_ts>=? AND entry_ts<? THEN 1 END) AS daily, count(CASE WHEN exit_ts IS NULL THEN 1 END) AS opened FROM research_positions WHERE account_id=?",(day,day+86400,alert["account_id"])).fetchone()
                    alert.update(daily_trades=counts["daily"],open_positions=counts["opened"],daily_limit=config.get("daily_max",6),position_limit=config.get("max_positions",max(1,int(os.environ.get("MAX_OPEN_POSITIONS","3")))))
                    break
        return {"alerts":alerts,"closed_alerts":closed_alerts}
    finally:
        ledger.db.close()

@app.post("/research/trade-alerts/{trade_id}/ack")
def acknowledge_trade_alert(trade_id:str):
    from universal import UniversalLedger
    ledger=UniversalLedger(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        ledger.db.execute("CREATE TABLE IF NOT EXISTS research_alert_sent(id TEXT PRIMARY KEY)")
        with ledger.db:
            ledger.db.execute("INSERT INTO research_alert_sent VALUES(?) ON CONFLICT DO NOTHING",(trade_id,))
        return {"acknowledged":True}
    finally:
        ledger.db.close()


@app.get("/research/trade-chart/{trade_id}")
def research_trade_chart(trade_id:str):
    import json
    from universal import UniversalLedger
    from candles import Candles
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    ledger=UniversalLedger(path)
    store=Candles(path)
    try:
        p=ledger.db.execute("SELECT * FROM research_positions WHERE id=?",(trade_id,)).fetchone()
        if not p: raise HTTPException(404,"Trade not found")
        end=p["exit_ts"] or time.time()
        frame=next((f for f in (60,300,900,3600,14400,86400) if (end-p["entry_ts"])/f<=180),86400)
        start=int(p["entry_ts"]//frame)*frame-20*frame
        cutoff=min(time.time(),end+20*frame)
        bars=[dict(x) for x in store.series(p["symbol"],frame,start,cutoff)]
        source="venue-qualified cache"
        expected=max(0,int(cutoff//frame)-int(start//frame))
        # Never populate a Binance/MEXC candle series with Bitunix prices.
        if len(bars)<expected and (":" not in p["symbol"] or p["symbol"].startswith("BITUNIX:")):
            import httpx
            from backfill import BASE,FRAMES
            try:
                cursor=int(cutoff//frame)*frame
                with httpx.Client(timeout=8) as client:
                    for _ in range(3):
                        if cursor<=start: break
                        response=client.get(BASE+"kline",params={"symbol":p["symbol"].split(":",1)[-1],"interval":FRAMES[frame],"endTime":int(cursor*1000),"limit":200,"type":"LAST_PRICE"})
                        response.raise_for_status()
                        payload=response.json()
                        if str(payload.get("code"))!="0": raise ValueError("Exchange candle request rejected")
                        rows=[(int(x["time"])/1000,x["open"],x["high"],x["low"],x["close"],x["baseVol"]) for x in payload["data"] if int(x["time"])/1000<cursor]
                        if not rows: break
                        store.ingest(p["symbol"],frame,rows,time.time())
                        cursor=min(x[0] for x in rows)
                source="Bitunix Futures / cache"
            except (httpx.HTTPError,ValueError,KeyError,TypeError):
                source="cache; exchange retrieval unavailable"
            bars=[dict(x) for x in store.series(p["symbol"],frame,start,cutoff)]
        ledger.db.execute("CREATE TABLE IF NOT EXISTS research_entry_context(id TEXT PRIMARY KEY, context TEXT NOT NULL)")
        ledger.db.commit()
        row=ledger.db.execute("SELECT context FROM research_entry_context WHERE id=?",(trade_id,)).fetchone()
        from price_integrity import mark_details
        mark=ledger.db.execute("SELECT ts,price FROM research_prices WHERE symbol=?",(p["symbol"],)).fetchone()
        fills=[dict(x) for x in ledger.db.execute("SELECT * FROM research_fill_evidence WHERE trade_id=? ORDER BY leg",(trade_id,))]
        risk=ledger.db.execute("SELECT * FROM research_position_risk WHERE id=?",(trade_id,)).fetchone()
        return {"trade":dict(p),"frame":frame,"candles":bars,"source":source,"expected_bars":expected,"signal":json.loads(row[0]) if row else None,"fill_evidence":fills,"risk":dict(risk) if risk else None,"price_tracking":mark_details(p,mark,time.time()) if p["exit_ts"] is None else None}
    finally:
        store.close()
        ledger.db.close()


@app.get("/research/v2/trades")
def global_trade_journal(status:str="closed",symbol:str="",side:str="",legacy:bool=False,offset:int=0,limit:int=100):
    from universal import UniversalLedger
    ledger=UniversalLedger(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        clauses=["1=1"]
        args=[]
        if status=="closed": clauses.append("p.exit_ts IS NOT NULL")
        elif status=="open": clauses.append("p.exit_ts IS NULL")
        elif status!="all": raise HTTPException(400,"Invalid status")
        if not legacy: clauses.append("a.initial_balance=1000")
        if symbol: clauses.append("p.symbol LIKE ?"); args.append("%"+symbol.upper()+"%")
        if side in ("long","short"): clauses.append("p.side=?"); args.append(side)
        elif side: raise HTTPException(400,"Invalid side")
        limit=max(1,min(200,limit)); offset=max(0,offset)
        base=" FROM research_positions p JOIN research_accounts a ON a.id=p.account_id LEFT JOIN research_position_risk r ON r.id=p.id WHERE "+" AND ".join(clauses)
        total=ledger.db.execute("SELECT count(*)"+base,tuple(args)).fetchone()[0]
        rows=ledger.db.execute("SELECT p.*,a.initial_balance,r.planned_risk,r.initial_stop,r.margin,r.leverage"+base+" ORDER BY p.entry_ts DESC,p.id LIMIT ? OFFSET ?",tuple(args+[limit,offset])).fetchall()
        return {"trades":[dict(r) for r in rows],"total":total,"offset":offset,"limit":limit}
    finally: ledger.db.close()


@app.get("/research/v2/analytics/{account_id}")
def strategy_analytics(account_id:str):
    from universal import UniversalLedger
    from collections import defaultdict
    ledger=UniversalLedger(os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite"))
    try:
        a=ledger.db.execute("SELECT * FROM research_accounts WHERE id=?",(account_id,)).fetchone()
        if not a: raise HTTPException(404,"Account not found")
        rows=ledger.db.execute("SELECT * FROM research_positions WHERE account_id=? AND exit_ts IS NOT NULL ORDER BY exit_ts,id",(account_id,)).fetchall()
        groups=defaultdict(list)
        balance=peak=a["initial_balance"]
        drawdown=0
        curve=[]
        for p in rows:
            pnl=p["realized"]
            balance+=pnl
            peak=max(peak,balance)
            drawdown=max(drawdown,(peak-balance)/peak if peak>0 else 0)
            curve.append({"ts":p["exit_ts"],"balance":balance})
            groups[("market",p["symbol"])].append(pnl)
            groups[("direction",p["side"])].append(pnl)
            groups[("entry_hour_utc",str(int(p["entry_ts"]//3600)%24))].append(pnl)
            groups[("exit_reason",p["reason"] or "unknown")].append(pnl)
        def stats(values):
            n=len(values); gain=sum(x for x in values if x>0); loss=-sum(x for x in values if x<0)
            return {"trades":n,"net":sum(values),"expectancy":sum(values)/n if n else None,"win_rate":sum(x>0 for x in values)/n if n else None,"profit_factor":gain/loss if loss else None}
        return {"account_id":account_id,"initial_balance":a["initial_balance"],"summary":stats([p["realized"] for p in rows]),"realized_drawdown_pct":drawdown*100,"sample_status":"limited" if len(rows)<50 else "observed","curve":curve[-2000:],"breakdowns":[{"dimension":k[0],"group":k[1],**stats(v)} for k,v in sorted(groups.items())],"failure_observations":[{"dimension":k[0],"group":k[1],**stats(v)} for k,v in sorted(groups.items()) if len(v)>=10 and sum(v)<0],"funding_modelled":False}
    finally: ledger.db.close()


from fastapi import WebSocket, WebSocketDisconnect
import asyncio

@app.websocket("/research/v2/live")
async def live_research(websocket:WebSocket):
    await websocket.accept()
    try:
        supplied=await asyncio.wait_for(websocket.receive_text(),timeout=5)
        token=os.environ.get("DASHBOARD_TOKEN")
        if not token or not secrets.compare_digest(supplied.encode(),token.encode()):
            await websocket.close(code=1008)
            return
        while True:
            data=await asyncio.to_thread(research_equity)
            health=await asyncio.to_thread(worker_status)
            await websocket.send_json({"accounts":data["accounts"],"health":health,"ts":time.time()})
            await asyncio.sleep(5)
    except (WebSocketDisconnect,asyncio.TimeoutError):
        return

# Public connection page contains no credentials or administrator token.
@app.get("/live/connect")
def live_connect_page():
    from fastapi.responses import HTMLResponse
    return HTMLResponse("""<!doctype html><meta name="viewport" content="width=device-width,initial-scale=1"><title>Connect Bitunix</title><h1>Connect Bitunix account</h1><p>Read-only onboarding. Orders disabled. Never enable withdrawals.</p><form id="f"><label>API key <input id="k" required autocomplete="off"></label><br><label>API secret <input id="s" type="password" required autocomplete="off"></label><br><button>Save securely</button></form><p id="status"></p><script>const token=location.hash.slice(1);history.replaceState(null,'',location.pathname);document.getElementById('f').onsubmit=async e=>{e.preventDefault();const k=document.getElementById('k'),s=document.getElementById('s'),status=document.getElementById('status');try{const r=await fetch('/live/connect',{method:'POST',headers:{'Content-Type':'application/json'},body:JSON.stringify({token,key:k.value,secret:s.value})});status.textContent=r.ok?'Saved. Exchange verification pending. Return to Telegram.':'Connection failed. Request a fresh link.'}catch(e){status.textContent='Connection unavailable.'}finally{k.value='';s.value=''}};</script>""",headers={"Cache-Control":"no-store","Referrer-Policy":"no-referrer","Content-Security-Policy":"default-src 'none'; script-src 'unsafe-inline'; connect-src 'self'; form-action 'none'; frame-ancestors 'none'"})

@app.post("/live/connect")
def live_connect_save(payload:dict):
    from live_accounts import LiveAccounts
    if set(payload)!={"token","key","secret"} or any(not isinstance(v,str) or len(v)>512 for v in payload.values()): raise HTTPException(400,"Invalid connection")
    store=LiveAccounts(os.environ.get("DATABASE_URL") or "paper.sqlite")
    try:
        store.save(payload["token"],payload["key"],payload["secret"])
        return {"saved":True,"exchange_verified":False,"execution_enabled":False,"activation":"Connect never enables trading. Complete readiness review and explicit activation."}
    except Exception:
        raise HTTPException(400,"Connection unavailable or expired")
    finally: store.close()


@app.get("/live/admin/platform")
def live_admin_platform():
    from live_activation import activation_status, env_global_armed, platform_global_enabled
    from storage import connect
    path = os.environ.get("DATABASE_URL") or "paper.sqlite"
    db = connect(path)
    try:
        return {
            "env_global_armed": env_global_armed(),
            "global_enabled": platform_global_enabled(db),
            "execution_enabled": False,
        }
    finally:
        db.close()


@app.post("/live/admin/platform/global")
def live_admin_platform_global(payload: dict):
    from live_accounts import LiveAccounts
    if set(payload) - {"enabled", "phrase"} or "enabled" not in payload:
        raise HTTPException(422, "Invalid payload")
    store = LiveAccounts(os.environ.get("DATABASE_URL") or "paper.sqlite")
    try:
        return store.set_global_execution(bool(payload["enabled"]), phrase=payload.get("phrase"))
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    finally:
        store.close()


@app.get("/live/admin/users/{owner_id}/readiness")
def live_admin_readiness(owner_id: str):
    from live_accounts import LiveAccounts
    store = LiveAccounts(os.environ.get("DATABASE_URL") or "paper.sqlite")
    try:
        return store.readiness_latest(owner_id)
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc
    finally:
        store.close()


@app.post("/live/admin/users/{owner_id}/readiness/collect")
def live_admin_readiness_collect(owner_id: str):
    from live_accounts import LiveAccounts
    store = LiveAccounts(os.environ.get("DATABASE_URL") or "paper.sqlite")
    try:
        return store.readiness_collect(owner_id)
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc
    finally:
        store.close()


@app.get("/live/admin/users/{owner_id}/activation")
def live_admin_activation(owner_id: str):
    from live_accounts import LiveAccounts
    from live_activation import activation_status
    store = LiveAccounts(os.environ.get("DATABASE_URL") or "paper.sqlite")
    try:
        if not store.member(owner_id):
            raise HTTPException(404, "Not enrolled")
        return activation_status(store.db, owner_id)
    finally:
        store.close()


@app.post("/live/admin/users/{owner_id}/activation/confirm")
def live_admin_activation_confirm(owner_id: str, payload: dict):
    from live_accounts import LiveAccounts
    store = LiveAccounts(os.environ.get("DATABASE_URL") or "paper.sqlite")
    try:
        return store.confirm_activation(
            owner_id,
            phrase=payload.get("phrase"),
            button_confirm=bool(payload.get("button_confirm")),
        )
    except ValueError as exc:
        raise HTTPException(400, str(exc)) from exc
    finally:
        store.close()


@app.get("/live/admin/users/{owner_id}/execution-profile")
def live_admin_execution_profile(owner_id: str):
    from live_accounts import LiveAccounts
    from live_execution_profile import execution_profile
    store = LiveAccounts(os.environ.get("DATABASE_URL") or "paper.sqlite")
    try:
        if not store.member(owner_id):
            raise HTTPException(404, "Not enrolled")
        return execution_profile(store.db, owner_id)
    finally:
        store.close()


@app.get("/live/admin/execution/worker-candidates")
def live_admin_worker_candidates():
    from live_execution_profile import list_worker_candidates
    from storage import connect
    path = os.environ.get("DATABASE_URL") or "paper.sqlite"
    db = connect(path)
    try:
        enabled = os.environ.get("LIVE_EXECUTION_WORKER_ENABLED", "").strip().lower() in (
            "1",
            "true",
            "yes",
            "on",
        )
        return {"candidates": list_worker_candidates(db), "execution_enabled": enabled}
    finally:
        db.close()


@app.post("/live/admin/users/{owner_id}/activation/revoke")
def live_admin_activation_revoke(owner_id: str):
    from live_accounts import LiveAccounts
    store = LiveAccounts(os.environ.get("DATABASE_URL") or "paper.sqlite")
    try:
        return store.revoke_activation(owner_id)
    except ValueError as exc:
        raise HTTPException(404, str(exc)) from exc
    finally:
        store.close()
