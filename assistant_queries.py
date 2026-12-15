"""Read-only, owner-scoped project knowledge for Edge. No arbitrary SQL or credentials."""
import json
import time

OPERATIONS=("strategies","strategy","trades","evidence","system","live","equity","batches","market","runtime","scanner","exchange","candles","railway","reversals","price_audit","performance","orderflow","breakdown","compare","fill_integrity","indicator_coverage","family_intelligence","market_context","session_context","derivatives_context","portfolio_intelligence","liquidation_context")
TOOLS=[{"type":"function","function":{"name":"read_project","description":
    "Read authoritative project records. Strategies: search the entire catalogue by ID/name, current or legacy, paginated. Strategy: exact ID/prefix with definition, metrics and lifecycle. Trades: filter by strategy, market, side, status, time. Evidence: historical forward snapshots. System: worker freshness and capacity. Live: owner-only bindings, verification and recorded order states (not proof of exchange fills). Equity: recorded equity history for strategy. Batches: generation history. Market: latest stored marks by symbol. Runtime: Redis feed, queue metrics, heartbeats and partition leases. Scanner: exact strategy diagnostic and pending signals. Exchange: owner-only authenticated poller snapshot and freshness. Candles: stored coverage by market and venue. Railway: deployment inventory or classified recent runtime logs for exact service name in query, if configured. Reversals: compare existing stored reverse definitions with their parent and report exact contract mismatches, including exit distances. Price audit: per-open-position venue, mark freshness and recorded cursor gaps. Fill integrity: independent REST reconciliation counts, disputed observations and separate matched-observation subset; never claim it verifies real fills. Performance: exact full-account realised P&L extrema by period, including losses; use for any time-window ranking. Breakdown: strategy-specific closed-trade statistics grouped by side, symbol, exit reason, entry session or weekday. Compare: exact period results for up to five strategy IDs. Orderflow: separate Order Flow Lab market freshness and provisional ledger. Indicator coverage: fresh persisted feature counts by venue/timeframe; with strategy_id, exact joint feature availability and missing dependencies. Not live market eligibility or proof of usable data provenance. Family intelligence: aggregate forward-paper closed results by recorded or inferred strategy family, explicit cohort, research gaps and exact overlapping entry definitions; not signal correlation. Market context: provide a venue-qualified symbol (e.g. BINANCE:ETHUSDT) and optional frame in seconds for same-venue BTC-relative strength, return correlation, beta and descriptive market regime from aligned completed stored candles. No backtest or live eligibility claim. Session context: exact venue-qualified symbol and session asia/london/new_york; completed 30-minute opening range, previous local session, previous UTC day, session VWAP proxy. Missing windows are unknown, not executable rules. Derivatives context: exact venue-qualified symbol; Bitunix indicative funding rate, interval and mark/index basis, or Binance open interest for BTC/ETH/SOL/XRP and forward-observed 30-minute change when available. No Bitunix OI substitution, settlement accounting or executable entry-rule claim. Portfolio intelligence: provide two to five paper strategy IDs in strategy_ids and optional days (7–30). Measures daily realized P&L correlation on complete shared UTC days and same-venue, same-side, five-minute observed co-entry overlap. No inferred live correlation or backtest. Liquidation context: venue-qualified Binance BTC/ETH/SOL/XRP symbol; sampled forced-order peak filled notional, occupied minutes by long/short side, and connection status for the last 15 completed minutes. Not total liquidation volume, unique orders, Bitunix data or executable entry rules. Use multiple queries as needed, not guesses.",
    "parameters":{"type":"object","properties":{"operation":{"type":"string","enum":list(OPERATIONS)},
      "days":{"type":"integer","minimum":7,"maximum":30},"session":{"type":"string","enum":["asia","london","new_york"]},"frame":{"type":"integer","enum":[60,300,900,3600,14400,86400]},"strategy_id":{"type":"string"},"strategy_ids":{"type":"array","items":{"type":"string"},"minItems":1,"maxItems":5},"group":{"type":"string","enum":["side","symbol","reason","session","weekday"]},"query":{"type":"string"},"symbol":{"type":"string"},
      "side":{"type":"string","enum":["long","short"]},"status":{"type":"string","enum":["all","open","closed"]},
      "scope":{"type":"string","enum":["current","legacy","all"]},"period":{"type":"string","enum":["today","yesterday","week","month","lifetime"]},"since":{"type":"number"},"until":{"type":"number"},"time_field":{"type":"string","enum":["entry","exit"]},
      "limit":{"type":"integer","minimum":1,"maximum":30},"offset":{"type":"integer","minimum":0}},
      "required":["operation"],"additionalProperties":False}}}]

def _rows(db,sql,args=()):
    return [dict(r) for r in db.execute(sql,tuple(args)).fetchall()]

def _page(db,sql,args,order,limit,offset):
    rows=_rows(db,sql+" ORDER BY "+order+" LIMIT ? OFFSET ?",[*args,limit+1,offset])
    return {"rows":rows[:limit],"offset":offset,"next_offset":offset+limit if len(rows)>limit else None}

def _exists(db,table):
    if hasattr(db,"conn"):
        return bool(db.execute("SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name=?",(table,)).fetchone())
    return bool(db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name=?",(table,)).fetchone())

def _resolve(db,identifier):
    identifier=str(identifier or "").strip().lower()
    if len(identifier)<6 or any(c not in "0123456789abcdef" for c in identifier):
        raise ValueError("Provide a strategy ID or at least six hexadecimal characters")
    rows=_rows(db,"SELECT id FROM strategy_registry WHERE id LIKE ? ORDER BY id LIMIT 2",(identifier+"%",))
    if len(rows)!=1: raise ValueError("Strategy ID not found or ambiguous; search strategies first")
    return rows[0]["id"]

def _scope(scope):
    if scope=="current": return "a.initial_balance=1000"
    if scope=="legacy": return "a.initial_balance<>1000"
    if scope=="all": return "1=1"
    raise ValueError("Invalid account scope")

def _definitions(rows):
    for r in rows:
        for k in ("definition","metrics","settings"):
            if isinstance(r.get(k),str):
                try: r[k]=json.loads(r[k])
                except ValueError: pass
    return rows

def read_project(db,owner,args):
    if not isinstance(args,dict) or set(args)-set(TOOLS[0]["function"]["parameters"]["properties"]):
        raise ValueError("Unsupported query arguments")
    op=args.get("operation")
    if op not in OPERATIONS: raise ValueError("Unknown operation")
    limit=args.get("limit",15); offset=args.get("offset",0)
    if type(limit) is not int or not 1<=limit<=30 or type(offset) is not int or not 0<=offset<=100000:
        raise ValueError("Invalid page")
    scope=args.get("scope","current")
    result={"operation":op,"observed_ts":time.time()}
    if op=="liquidation_context":
        from liquidation_context import report
        result.update(report(db,args.get("symbol"),now=result["observed_ts"]))
    elif op=="portfolio_intelligence":
        from portfolio_intelligence import report
        result.update(report(db,args.get("strategy_ids"),args.get("days",30),now=result["observed_ts"]))
    elif op=="derivatives_context":
        from derivatives_context import report
        result.update(report(db,args.get("symbol"),now=result["observed_ts"]))
    elif op=="session_context":
        from session_context import report
        result.update(report(db,args.get("symbol"),args.get("session","london"),now=result["observed_ts"]))
    elif op=="market_context":
        from market_context import report
        result.update(report(db,args.get("symbol"),args.get("frame",300),now=result["observed_ts"]))
    elif op=="family_intelligence":
        from strategy_family_intelligence import report
        result.update(report(db,args.get("period","week"),scope,now=result["observed_ts"]))
    elif op=="indicator_coverage":
        from strategy_coverage import load_coverage
        coverage=load_coverage(db,now=result["observed_ts"])
        if args.get("strategy_id"):
            sid=_resolve(db,args["strategy_id"])
            definition=db.execute("SELECT definition FROM strategy_registry WHERE id=?",(sid,)).fetchone()
            result.update(coverage.candidate(json.loads(definition[0])))
            result["strategy_id"]=sid
        else:
            result.update(coverage.summary())
    elif op=="performance":
        from assistant_analytics import performance
        result.update(performance(db,args.get("period","today"),scope,limit,side=args.get("side"),symbol=args.get("symbol"),strategy_id=args.get("strategy_id")))
    elif op=="breakdown":
        from assistant_analytics import breakdown
        result.update(breakdown(db,args.get("strategy_id"),args.get("period","lifetime"),args.get("group","side")))
    elif op=="compare":
        from assistant_analytics import performance
        ids=args.get("strategy_ids")
        if not isinstance(ids,list) or not 1<=len(ids)<=5:raise ValueError("Provide one to five strategy IDs")
        now=time.time()
        result["comparisons"]=[performance(db,args.get("period","lifetime"),"all",1,now=now,strategy_id=sid) for sid in dict.fromkeys(_resolve(db,x) for x in ids)]
    elif op=="orderflow":
        from assistant_analytics import orderflow
        result.update(orderflow(db))
    elif op=="fill_integrity":
        from research_integrity_audit import summary
        result.update(summary(db,limit))
    elif op=="price_audit":
        from price_integrity import open_price_audit
        result.update(open_price_audit(db,include_gap_records=True))
    elif op=="reversals":
        from factory import reverse_contract_status
        filters=["s.parent_id IS NOT NULL","s.definition LIKE ?"]
        params=['%"reverse_of"%']
        if args.get("strategy_id"):
            sid=_resolve(db,args["strategy_id"])
            filters.append("(s.id=? OR s.parent_id=?)"); params.extend([sid,sid])
        data=_page(db,"SELECT s.id,s.parent_id,s.definition,p.definition AS parent_definition FROM strategy_registry s LEFT JOIN strategy_registry p ON p.id=s.parent_id WHERE "+" AND ".join(filters),params,"s.created_ts DESC,s.id",limit,offset)
        for row in data["rows"]:
            child=json.loads(row.pop("definition"))
            parent=row.pop("parent_definition")
            row["contract"]=reverse_contract_status(json.loads(parent),child,row["parent_id"]) if parent else {"status":"parent_missing"}
        result.update(data)
    elif op in ("runtime","scanner","exchange","candles"):
        import assistant_diagnostics as diag
        if op=="runtime": result.update(diag.runtime(db))
        elif op=="scanner": result.update(diag.scanner(db,args.get("strategy_id")))
        elif op=="exchange": result.update(diag.exchange(db,owner))
        else: result.update(diag.candles(db,args.get("symbol")))
    elif op=="railway":
        from assistant_railway import observe
        result.update(observe(args.get("query")))
    elif op in ("strategies","strategy"):
        from assistant_service import STRATEGY_SQL,STRATEGY_GROUP
        where=[]; params=[]
        if op=="strategy":
            sid=_resolve(db,args.get("strategy_id")); where.append("s.id=?"); params.append(sid)
        else:
            where.append(_scope(scope))
            query=str(args.get("query","")).strip().lower()[:120]
            if query:
                where.append("(lower(s.id) LIKE ? OR lower(s.hypothesis) LIKE ?)")
                params.extend(["%"+query+"%"]*2)
        data=_page(db,STRATEGY_SQL+" WHERE "+" AND ".join(where)+STRATEGY_GROUP,params,
                   "return_pct DESC,s.id",limit,offset)
        for row in _definitions(data["rows"]):
            sid=row["id"]
            from assistant_analytics import name
            row["name"]=name(row["definition"],row.get("hypothesis",""))
            row["paused"]=bool(db.execute("SELECT 1 FROM research_paused WHERE id=?",(sid,)).fetchone()) if _exists(db,"research_paused") else None
            row["retirement"]=_rows(db,"SELECT reason,retired_ts FROM research_retired WHERE id=?",(sid,)) if _exists(db,"research_retired") else None
            row["capacity"]=_rows(db,"SELECT state,reason,updated_ts FROM research_capacity_state WHERE strategy_id=?",(sid,)) if _exists(db,"research_capacity_state") else None
            if op=="strategy":
                stats=db.execute("""SELECT COUNT(*) AS closed,
                  COALESCE(SUM(CASE WHEN realized>0 THEN 1 ELSE 0 END),0) AS wins,
                  COALESCE(SUM(CASE WHEN realized<0 THEN 1 ELSE 0 END),0) AS losses,
                  AVG(realized) AS expectancy_usd,
                  COALESCE(SUM(CASE WHEN realized>0 THEN realized ELSE 0 END),0) AS gross_profit,
                  COALESCE(SUM(CASE WHEN realized<0 THEN -realized ELSE 0 END),0) AS gross_loss
                  FROM research_positions WHERE account_id=? AND exit_ts IS NOT NULL""",(sid,)).fetchone()
                m=dict(stats)
                m["win_rate"]=m["wins"]/m["closed"] if m["closed"] else None
                m["profit_factor"]=m["gross_profit"]/m["gross_loss"] if m["gross_loss"] else None
                m["sample_status"]="limited" if m["closed"]<50 else "observed"
                row["metrics"]=m
            row["funding_modelled"]=False
        result.update(data)
    elif op=="trades":
        where=[]; params=[]
        if args.get("strategy_id"):
            where.append("p.account_id=?"); params.append(_resolve(db,args["strategy_id"]))
        else: where.append(_scope(scope))
        status=args.get("status","all")
        if status=="open": where.append("p.exit_ts IS NULL")
        elif status=="closed": where.append("p.exit_ts IS NOT NULL")
        elif status!="all": raise ValueError("Invalid trade status")
        if args.get("symbol"):
            where.append("upper(p.symbol) LIKE ?"); params.append("%"+str(args["symbol"]).upper()[:40]+"%")
        if args.get("side"):
            if args["side"] not in ("long","short"): raise ValueError("Invalid side")
            where.append("p.side=?"); params.append(args["side"])
        time_field=args.get("time_field","exit" if status=="closed" else "entry")
        if time_field not in ("entry","exit"):raise ValueError("Invalid time field")
        for field,operator in (("since",">="),("until","<")):
            if args.get(field) is not None:
                ts=float(args[field])
                if not 0<=ts<=time.time():raise ValueError("Invalid timestamp")
                where.append("p."+time_field+"_ts"+operator+"?");params.append(ts)
        result["time_field"]=time_field
        base=" FROM research_positions p JOIN research_accounts a ON a.id=p.account_id WHERE "+" AND ".join(where)
        result["total"]=db.execute("SELECT COUNT(*)"+base,tuple(params)).fetchone()[0]
        result.update(_page(db,"SELECT p.id,p.account_id,p.symbol,p.side,p.entry_ts,p.entry,p.stop,p.target,p.qty,p.entry_fee,p.exit_ts,p.exit_price,p.exit_fee,p.funding,p.realized,p.reason"+base,params,"p.entry_ts DESC,p.id",limit,offset))
        if _exists(db,"research_position_risk"):
            for trade in result["rows"]:
                risk=db.execute("SELECT planned_risk,initial_stop,margin,leverage FROM research_position_risk WHERE id=?",(trade["id"],)).fetchone()
                trade["risk"]=dict(risk) if risk else None
        if _exists(db,"research_entry_context"):
            for trade in result["rows"]:
                context=db.execute("SELECT context FROM research_entry_context WHERE id=?",(trade["id"],)).fetchone()
                if context:
                    try: trade["entry_context"]=json.loads(context["context"])
                    except ValueError: trade["entry_context"]=None
        result["funding_modelled"]=False
    elif op in ("evidence","equity"):
        sid=_resolve(db,args.get("strategy_id"))
        table="strategy_evidence" if op=="evidence" else "research_equity_history"
        if not _exists(db,table): return {**result,"available":False}
        sql=("SELECT id,strategy_id,phase,start_ts,end_ts,metrics FROM strategy_evidence WHERE strategy_id=? AND phase='forward'" if op=="evidence"
             else "SELECT account_id,ts,balance,equity,stale_positions FROM research_equity_history WHERE account_id=?")
        data=_page(db,sql,[sid],"end_ts DESC,id" if op=="evidence" else "ts DESC",limit,offset)
        result.update(data); _definitions(result["rows"])
    elif op=="system":
        if _exists(db,"worker_health"):
            row=db.execute("SELECT last_processed,events FROM worker_health WHERE id=1").fetchone()
            result["worker"]=dict(row) if row else None
            if row:
                age=time.time()-row["last_processed"]
                result["worker"].update(age_seconds=age,status="fresh" if 0<=age<=30 else "stale")
        else: result["worker"]=None
        result["capacity"]=_rows(db,"SELECT state,count(*) AS count FROM research_capacity_state GROUP BY state") if _exists(db,"research_capacity_state") else None
        result["strategy_count"]=db.execute("SELECT COUNT(*) FROM strategy_registry").fetchone()[0]
        result["note"]="Worker heartbeat is not proof of exchange feed continuity or Railway deployment health."
    elif op=="live":
        result["bindings"]=_definitions(_rows(db,"SELECT strategy_id,settings,updated_ts FROM live_strategy_preferences WHERE telegram_id=? ORDER BY updated_ts DESC LIMIT 30",(str(owner),))) if _exists(db,"live_strategy_preferences") else None
        result["verification"]=_rows(db,"SELECT checked_ts,outcome FROM live_verifications WHERE telegram_id=?",(str(owner),)) if _exists(db,"live_verifications") else None
        result["paused"]=bool(db.execute("SELECT 1 FROM live_paused WHERE telegram_id=?",(str(owner),)).fetchone()) if _exists(db,"live_paused") else None
        if _exists(db,"order_intents"):
            result.update(_page(db,"SELECT signal,leg,state,exchange_id,updated FROM order_intents WHERE owner=?",[str(owner)],"updated DESC,signal,leg",limit,offset))
        result["note"]="Recorded order states are not independently verified exchange fills or current account equity. Never infer them."
    elif op=="batches":
        if not _exists(db,"architect_runs"): return {**result,"available":False}
        result.update(_page(db,"SELECT day,status,detail FROM architect_runs",[],"day DESC",limit,offset))
    elif op=="market":
        if not _exists(db,"research_prices"): return {**result,"available":False}
        symbol=str(args.get("symbol","")).upper()[:40]
        result.update(_page(db,"SELECT symbol,ts,price FROM research_prices WHERE upper(symbol) LIKE ?",["%"+symbol+"%"],"ts DESC,symbol",limit,offset))
        for row in result["rows"]: row["age_seconds"]=time.time()-row["ts"]
        result["note"]="Stored marks, not a guarantee of current executable Bitunix prices."
    return result
