"""Independent Telegram background lanes. No order or strategy mutations."""
import json
import logging
import time
from datetime import datetime,timedelta
from zoneinfo import ZoneInfo
import httpx
from storage import connect
from terminal_notifications import *
from assistant_queries import _exists
log=logging.getLogger("terminal.delivery")

def cutoff(db,name,now):
    row=db.execute("SELECT ts FROM terminal_cursor WHERE name=?",(name,)).fetchone()
    if row:return row[0]
    ts=now-3600
    db.execute("INSERT INTO terminal_cursor VALUES(?,?) ON CONFLICT DO NOTHING",(name,ts))
    return db.execute("SELECT ts FROM terminal_cursor WHERE name=?",(name,)).fetchone()[0]

def capture_paper(db,owner,now):
    if not all(_exists(db,x) for x in ("research_positions","research_accounts","strategy_registry")):return
    from assistant_analytics import name
    db.execute("CREATE TABLE IF NOT EXISTS research_alert_sent(id TEXT PRIMARY KEY)")
    with db:
        start=cutoff(db,"paper",now)
        risk=_exists(db,"research_position_risk")
        join=" LEFT JOIN research_position_risk r ON r.id=p.id" if risk else ""
        fields=",r.planned_risk,r.margin,r.leverage" if risk else ""
        for kind,column,suffix in (("entry","entry_ts",""),("closed","exit_ts",":closed")):
            query="""SELECT p.*,s.hypothesis,s.definition,a.balance AS account_balance,a.initial_balance"""+fields+""" FROM research_positions p JOIN strategy_registry s ON s.id=p.account_id JOIN research_accounts a ON a.id=p.account_id"""+join+""" WHERE a.initial_balance=1000 AND p."""+column+""">=? AND p."""+column+"""<=? AND NOT EXISTS (SELECT 1 FROM research_alert_sent n WHERE n.id=p.id || ?) ORDER BY p."""+column+""",p.id LIMIT 50"""
            for row in db.execute(query,(start,now,suffix)).fetchall():
                p=dict(row);definition=json.loads(p.pop("definition"))
                p["strategy_name"]=name(definition,p["hypothesis"])
                if p["hypothesis"].startswith("Bitunix native pilot of "):
                    p["strategy_name"]="BITUNIX NATIVE · "+p["strategy_name"]
                    p["native_paper"]=True
                    if kind=="closed":
                        # An unverified sampled-depth exit is still an observed
                        # paper exit, not an independently executable fill.
                        origin=db.execute("SELECT payload FROM research_fill_origin WHERE trade_id=? AND leg='exit'",(p["id"],)).fetchone() if _exists(db,"research_fill_origin") else None
                        try:p["native_exit_depth"]=json.loads(origin[0]).get("native_exit_depth","unverified") if origin else "unverified"
                        except (ValueError,TypeError,AttributeError):p["native_exit_depth"]="unverified"
                p["account_return_pct"]=100*(p["account_balance"]/p["initial_balance"]-1)
                p["leverage"]=p.get("leverage") or (definition.get("execution") or {}).get("leverage")
                event_id=p["id"]+suffix
                enqueue(db,owner,"paper",event_id,trade_card(p,kind,now=now),p[column],priority=4,extra={"trade":p,"kind":kind,"lab":False},now=now)
                # Source acknowledgement and durable outbox are atomic.
                db.execute("INSERT INTO research_alert_sent VALUES(?) ON CONFLICT DO NOTHING",(event_id,))

def capture_lab(db,owner,now):
    if not _exists(db,"oflab_paper_events"):return
    with db:
        start=cutoff(db,"lab",now)
        for row in db.execute("""SELECT id,ts,kind,payload FROM oflab_paper_events e WHERE ts>=? AND ts<=? AND kind IN ('opened','closed','uncertain') AND NOT EXISTS (SELECT 1 FROM terminal_captured c WHERE c.source='lab' AND c.id=e.id) ORDER BY ts,id LIMIT 100""",(start,now)).fetchall():
            p=json.loads(row["payload"]);kind="entry" if row["kind"]=="opened" else row["kind"]
            enqueue(db,owner,"lab",row["id"],trade_card(p,kind,True,now),row["ts"],priority=3,extra={"trade":p,"kind":kind,"lab":True},now=now)
            db.execute("INSERT INTO terminal_captured VALUES(?,?) ON CONFLICT DO NOTHING",("lab",row["id"]))

def capture_live(db,now):
    if not _exists(db,"live_execution_notices"):return
    with db:
        for r in db.execute("SELECT id,telegram_id,created_ts,body FROM live_execution_notices n WHERE delivered_ts IS NULL AND NOT EXISTS (SELECT 1 FROM terminal_captured c WHERE c.source='live' AND c.id=CAST(n.id AS TEXT)) ORDER BY id LIMIT 50").fetchall():
            # Keep original notice semantics; never relabel submitted orders as fills.
            enqueue(db,r["telegram_id"],"live",str(r["id"]),title("SHORT EDGE AI  /  LIVE EXECUTION")+"\n━━━━━━━━━━━━━━━━━━━━\n"+esc(r["body"][:3000])+("\n[Notice truncated; consult execution journal.]" if len(r["body"])>3000 else ""),r["created_ts"],priority=0,now=now,extra={"live_notice_id":r["id"]})
            db.execute("INSERT INTO terminal_captured VALUES(?,?) ON CONFLICT DO NOTHING",("live",str(r["id"])))

def capture_briefing(db,owner,now):
    from assistant_analytics import performance,format_report
    local=datetime.fromtimestamp(now,TZ)
    if local.hour<8:return
    day=(local.date()-timedelta(days=1)).isoformat()
    id=key(owner,"briefing",day)
    if db.execute("SELECT 1 FROM terminal_outbox WHERE id=?",(id,)).fetchone():return
    report=performance(db,"yesterday",now=now)
    body=title("DAILY INTELLIGENCE BRIEFING")+"\n━━━━━━━━━━━━━━━━━━━━\n"+esc(format_report(report))
    try:
        from assistant_analytics import orderflow,format_orderflow
        body+="\n\n"+esc(format_orderflow(orderflow(db)))
    except Exception:body+="\nOrder Flow Lab observations unavailable."
    active=db.execute("SELECT COUNT(*) FROM terminal_incidents WHERE owner=? AND active=1",(str(owner),)).fetchone()[0]
    body+="\nOpen observed incidents: "+str(active)
    with db:enqueue(db,owner,"briefing",day,body,priority=7,now=now)

def capture_health(db,owner,now):
    # Check actual stored runtime observations, not deployment status.
    if _exists(db,"execution_runtime_metrics"):
        row=db.execute("SELECT collected_at,payload FROM execution_runtime_metrics WHERE id=1").fetchone()
        if row:
            age=now-row["collected_at"]
            if age>180:incident(db,owner,"execution_metrics",True,f"Execution metrics are {int(age)}s old. Entry-feed continuity is not verified.",now)
            elif 0<=age<=60:incident(db,owner,"execution_metrics",False,"Fresh execution metrics observed. This alone does not verify the collector.",now)
    if _exists(db,"oflab_worker"):
        row=db.execute("SELECT updated_at,payload FROM oflab_worker WHERE id=1").fetchone()
        if row:
            age=now-row["updated_at"]
            w=json.loads(row["payload"])
            counts=(w.get("fresh_trades"),w.get("fresh_books"),w.get("fresh_marks"))
            queue=w.get("queue_depth")
            healthy=0<=age<=20 and counts==(8,4,4) and isinstance(queue,int) and queue<500 and w.get("processing_lag_s",0)<=3
            degraded=age>20 or counts!=(8,4,4) or not isinstance(queue,int) or queue>=500 or w.get("processing_lag_s",0)>3
            if degraded:
                incident(db,owner,"orderflow_worker",True,f"Order Flow Lab degraded: trades {counts[0]}/8, books {counts[1]}/4, marks {counts[2]}/4; queue {queue}; observation age {int(age)}s. Paper entries fail closed when evidence is stale.",now)
            elif healthy:incident(db,owner,"orderflow_worker",False,"Fresh Order Flow Lab trades, books and marks observed; processing queue within threshold. Strategy readiness is checked separately.",now)
    # Distinguish entry publications from metrics/exit-worker health.
    try:
        import os,redis
        url=os.environ.get("REDIS_URL")
        if url:
            bus=redis.Redis.from_url(url,decode_responses=True,socket_timeout=2,socket_connect_timeout=2)
            try:
                venue=bus.get("shortedge:active_venue");raw=bus.get("shortedge:entry_feed_health")
                data=json.loads(raw) if raw else {};ts=data.get("published_at")
                fresh=bool(venue and venue!="NONE" and data.get("venue")==venue and isinstance(ts,(int,float)) and 0<=now-ts<=90)
                marker="entry_feed_unverified_since"
                if fresh:
                    with db:db.execute("DELETE FROM terminal_cursor WHERE name=?",(marker,))
                    incident(db,owner,"entry_feed",False,"Fresh primary entry publications observed on "+venue+".",now)
                elif venue is not None:
                    with db:
                        db.execute("INSERT INTO terminal_cursor VALUES(?,?) ON CONFLICT DO NOTHING",(marker,now))
                        since=db.execute("SELECT ts FROM terminal_cursor WHERE name=?",(marker,)).fetchone()[0]
                    if now-since>=120:incident(db,owner,"entry_feed",True,"Primary entry publications unverified for at least two minutes. Exit tracking is independent.",now)
            finally:bus.close()
    except Exception:log.warning("TERMINAL ENTRY FEED CHECK unavailable")
    if _exists(db,"research_fill_audit"):
        # Persistent deduplication: one warning per disputed observation.
        with db:
            rows=db.execute("""SELECT a.trade_id,a.leg,a.payload,p.symbol FROM research_fill_audit a
                JOIN research_positions p ON p.id=a.trade_id
                WHERE a.status='disputed' AND NOT EXISTS
                (SELECT 1 FROM terminal_captured c WHERE c.source='fill_integrity' AND c.id=a.trade_id || ':' || a.leg)
                ORDER BY a.checked_ts DESC LIMIT 10""").fetchall()
            for r in rows:
                payload=json.loads(r["payload"]);event=r["trade_id"]+":"+r["leg"]
                enqueue(db,owner,"critical","fill_integrity:"+event,title("⚠ PAPER TRADE INTEGRITY REVIEW")+"\n━━━━━━━━━━━━━━━━━━━━\n"+esc(r["symbol"])+" · "+esc(r["leg"].upper())+"\nTrade "+esc(r["trade_id"][:12])+"\n"+esc(payload.get("reason","").replace("_"," "))+"\nOriginal ledger preserved. This observation is disputed; do not treat it as independently validated.",priority=2,now=now)
                db.execute("INSERT INTO terminal_captured VALUES(?,?) ON CONFLICT DO NOTHING",("fill_integrity",event))
    if _exists(db,"research_trade_quality"):
        with db:
            rows=db.execute("""SELECT q.*,p.symbol FROM research_trade_quality q JOIN research_positions p ON p.id=q.trade_id
                WHERE q.quality='review_required' AND q.checked_ts>=?
                AND NOT EXISTS (SELECT 1 FROM terminal_captured c WHERE c.source='paper_quality' AND c.id=q.trade_id)
                AND (q.continuity='gap_detected' OR q.entry_liquidity IN ('more_adverse_snapshot','insufficient_displayed_depth','wrong_venue') OR q.exit_liquidity IN ('more_adverse_snapshot','insufficient_displayed_depth','wrong_venue'))
                ORDER BY q.checked_ts DESC LIMIT 10""",(now-86400,)).fetchall()
            for r in rows:
                event=r["trade_id"]
                enqueue(db,owner,"critical","paper_quality:"+event,title("⚠ PAPER EXECUTION QUALITY")+"\n━━━━━━━━━━━━━━━━━━━━\n"+esc(r["symbol"])+" · "+esc(event[:12])+"\nCoverage: "+esc(r["continuity"])+"\nEntry depth: "+esc(r["entry_liquidity"])+"\nExit depth: "+esc(r["exit_liquidity"])+"\nRecorded result retained; excluded from combined-evidence subset.",priority=2,now=now)
                db.execute("INSERT INTO terminal_captured VALUES(?,?) ON CONFLICT DO NOTHING",("paper_quality",event))
    # Optional routine summary, bounded to one per hour.
    if prefs(db,owner)["routine"]:
        with db:enqueue(db,owner,"routine",str(int(now//3600)),title("SYSTEM OBSERVATION")+"\n"+esc(queue_view(db,owner).replace("<b>","").replace("</b>","")),priority=9,now=now)

def capture_research(db,owner,now):
    if not _exists(db,"architect_runs"):return
    with db:
        rows=db.execute("SELECT day,status FROM architect_runs ORDER BY day DESC LIMIT 10").fetchall()
        first=not db.execute("SELECT 1 FROM terminal_cursor WHERE name='research'").fetchone()
        if first:db.execute("INSERT INTO terminal_cursor VALUES(?,?)",("research",now))
        for r in rows:
            if str(r["status"]).lower() in ("running","queued","pending","started"):continue
            event=str(r["day"])+":"+str(r["status"])
            if first:
                db.execute("INSERT INTO terminal_captured VALUES(?,?) ON CONFLICT DO NOTHING",("research",event));continue
            if db.execute("SELECT 1 FROM terminal_captured WHERE source='research' AND id=?",(event,)).fetchone():continue
            enqueue(db,owner,"research",event,title("RESEARCH FACTORY")+"\n━━━━━━━━━━━━━━━━━━━━\nBatch "+esc(r["day"])+"\nStatus: "+esc(r["status"])+"\nReview strategy results in the research desk.",priority=8,now=now)

def capture_discoveries(db,owner,now):
    if not prefs(db,owner)["research"] or not all(_exists(db,t) for t in ("research_accounts","research_positions","strategy_registry","research_retired")):return
    from assistant_analytics import name
    rows=db.execute("""SELECT a.id,s.definition,s.hypothesis,COUNT(p.id) AS closed,SUM(p.realized) AS pnl,
        SUM(CASE WHEN p.realized>0 THEN p.realized ELSE 0 END) AS gains,
        SUM(CASE WHEN p.realized<0 THEN -p.realized ELSE 0 END) AS losses
        FROM research_accounts a JOIN strategy_registry s ON s.id=a.id JOIN research_positions p ON p.account_id=a.id AND p.exit_ts IS NOT NULL
        WHERE a.initial_balance=1000 AND a.balance>a.initial_balance AND NOT EXISTS (SELECT 1 FROM research_retired r WHERE r.id=a.id)
        GROUP BY a.id,s.definition,s.hypothesis HAVING COUNT(p.id)>=50 AND SUM(p.realized)>0
        ORDER BY SUM(p.realized) DESC LIMIT 20""").fetchall()
    with db:
        for r in rows:
            if not r["losses"] or r["gains"]/r["losses"]<1.3:continue
            enqueue(db,owner,"research","qualification:"+r["id"],title("🏆 RESEARCH EVIDENCE MILESTONE")+"\n━━━━━━━━━━━━━━━━━━━━\n"+title(name(r["definition"],r["hypothesis"]))+"\n\nClosed trades: "+str(r["closed"])+"\nRealised P&L: "+money(r["pnl"],True)+"\nProfit factor: "+format(r["gains"]/r["losses"],".2f")+"\n\nRecorded ledger milestone · independent execution evidence may be incomplete.",priority=8,now=now)

def capture_setups(db,owner,now):
    if not prefs(db,owner)["setups"] or not _exists(db,"pump_swing_candidates"):return
    with db:
        for r in db.execute("SELECT symbol,window_seconds,gain_pct,phase,updated_ts FROM pump_swing_candidates WHERE updated_ts>=? AND updated_ts<=? AND reversal_confirmed=1 ORDER BY gain_pct DESC LIMIT 5",(now-120,now)):
            event=str(r["symbol"])+":"+str(int(now//3600))
            enqueue(db,owner,"setups",event,title("MARKET RADAR · CONFIRMATION CANDIDATE")+"\n"+esc(r["symbol"])+" · "+num(r["gain_pct"])+"% observed gain\n"+esc(r["phase"])+"\nResearch candidate only; not a fill.",r["updated_ts"],priority=8,now=now)

def send_result(db,client,url,row):
    p=json.loads(row["payload"]);id=row["id"];owner=row["owner"];category=row["category"]
    if category!="live" and category in PREFS and not prefs(db,owner)[category]:
        finish(db,id,"suppressed");return 0
    chart_job=category in ("charts","manual_chart")
    if category=="charts":
        finish(db,id,"suppressed",error="Automatic charts disabled; use View trade chart");return 0
    try:
        if chart_job:
            from chart_pro import render
            image=render(db,p)
            if image is None:
                if category=="manual_chart":
                    response=client.post(url+"sendMessage",json={"chat_id":owner,"text":"Chart unavailable: no sufficient matching market history or valid recorded execution levels. No substitute prices used."})
                else:
                    finish(db,id,"suppressed",error="insufficient matching chart observations");return 0
            else:
                photo={"chat_id":owner,"caption":"SHORT EDGE AI  |  CHART PRO","disable_notification":"true"}
                if p.get("reply_to"):
                    photo["reply_parameters"]=json.dumps({"message_id":int(p["reply_to"]),"allow_sending_without_reply":True})
                response=client.post(url+"sendPhoto",data=photo,files={"photo":("chart-pro.png",image,"image/png")})
        else:
            body={"chat_id":owner,"text":p["text"],"parse_mode":"HTML","link_preview_options":{"is_disabled":True},"disable_notification":category not in ("live","critical")}
            if p.get("trade"):body["reply_markup"]=trade_buttons(id,p.get("lab",False))
            if p.get("incident"):
                body["reply_markup"]={"inline_keyboard":[[{"text":"Incident journal","callback_data":"t4:incident"}]]}
                if not p["active"]:
                    original=key(owner,"critical",f"{p['incident']}:{p['generation']}:True")
                    old=db.execute("SELECT message_id,payload FROM terminal_outbox WHERE id=? AND state='delivered'",(original,)).fetchone()
                    if old and old["message_id"]:
                        try:client.post(url+"editMessageText",json={"chat_id":owner,"message_id":int(old["message_id"]),"parse_mode":"HTML","text":json.loads(old["payload"])["text"]+"\n\n"+title("RECOVERY OBSERVED")+" · "+stamp(row["event_ts"]),"reply_markup":body["reply_markup"]})
                        except httpx.RequestError:pass
            response=client.post(url+"sendMessage",json=body)
    except httpx.RequestError:
        finish(db,id,"uncertain",error="transport outcome unknown");return 0
    except Exception as exc:
        finish(db,id,"failed",error=type(exc).__name__);return 0
    try:data=response.json()
    except ValueError:
        finish(db,id,"uncertain",error="unreadable response");return 0
    if response.status_code==429:
        delay=max(1,min(300,int(data.get("parameters",{}).get("retry_after",5))))
        finish(db,id,"queued",error="rate limited",retry_after=delay);return delay
    if response.is_success and data.get("ok"):
        result=data.get("result") or {}
        finish(db,id,"delivered",result.get("message_id"),live_notice_id=p.get("live_notice_id"))
        log.info("TERMINAL DELIVERED | category=%s id=%s latency_s=%.2f",category,id,time.time()-row["event_ts"])
        return 0
    finish(db,id,"failed" if 400<=response.status_code<500 else "uncertain",error="Telegram status "+str(response.status_code))
    return 0

def run(path,owner,url,chart_lane=False):
    """Separate worker connection per lane; retries only confirmed 429s."""
    last_capture=last_slow=last_research=0
    while True:
        db=None
        try:
            db=connect(path);ensure(db)
            if hasattr(db,"conn"):
                db.execute("SET statement_timeout TO '8s'")
                db.execute("SET lock_timeout TO '2s'")
            with httpx.Client(timeout=15) as client:
                while True:
                    now=time.time()
                    if not chart_lane and now-last_capture>=10:
                        for fn,args in ((capture_live,(db,now)),(capture_paper,(db,owner,now)),(capture_lab,(db,owner,now))):
                            try:fn(*args)
                            except Exception as exc:log.warning("TERMINAL CAPTURE FAILED | source=%s type=%s",fn.__name__,type(exc).__name__)
                        last_capture=now
                    if not chart_lane and now-last_slow>=60:
                        for fn in (capture_health,capture_briefing,capture_research,capture_setups):
                            try:fn(db,owner,now)
                            except Exception as exc:log.warning("TERMINAL CAPTURE FAILED | source=%s type=%s",fn.__name__,type(exc).__name__)
                        last_slow=now
                    if not chart_lane and now-last_research>=3600:
                        try:capture_discoveries(db,owner,now)
                        except Exception as exc:log.warning("TERMINAL DISCOVERY CHECK FAILED | type=%s",type(exc).__name__)
                        last_research=now
                    row=claim(db,chart_lane=chart_lane)
                    if row:
                        delay=send_result(db,client,url,row)
                        time.sleep(max(1,delay))
                    else:time.sleep(2)
        except Exception as exc:
            log.warning("TERMINAL LANE RECONNECT | chart=%s type=%s",chart_lane,type(exc).__name__)
            time.sleep(5)
        finally:
            if db:db.close()
