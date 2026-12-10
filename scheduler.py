"""Run as a separate research service; daily database claim prevents repeat generation."""
import os
import time
import logging
from architect import generate

def retire_overexposed(path):
    from dynamic import DynamicWorker
    w=DynamicWorker(path)
    try:
        with w.db:
            w.db.execute("CREATE TABLE IF NOT EXISTS research_retired(id TEXT PRIMARY KEY, retired_ts REAL NOT NULL, reason TEXT NOT NULL)")
            rows=w.db.execute("SELECT account_id FROM research_positions WHERE exit_ts IS NULL GROUP BY account_id HAVING count(*)>=20").fetchall()
            ids={r[0] for r in rows}
            poor=w.db.execute("""SELECT account_id FROM research_positions WHERE exit_ts IS NOT NULL GROUP BY account_id HAVING count(*)>=100 AND sum(realized)<0 AND sum(CASE WHEN realized>0 THEN realized ELSE 0 END)<0.8*sum(CASE WHEN realized<0 THEN -realized ELSE 0 END)""").fetchall()
            poor_ids={r[0] for r in poor}
            ids.update(poor_ids)
            excessive=w.db.execute("SELECT account_id FROM research_positions GROUP BY account_id HAVING count(*)>=20 AND max(entry_ts)-min(entry_ts)<86400").fetchall()
            excessive_ids={r[0] for r in excessive}
            ids.update(excessive_ids)
            legacy_ids={r[0] for r in w.db.execute("SELECT id FROM research_accounts WHERE initial_balance<>1000")}
            ids.update(legacy_ids)
            newly_retired=[]
            for id in ids:
                cur=w.db.execute("INSERT INTO research_retired VALUES(?,?,?) ON CONFLICT(id) DO NOTHING",(id,time.time(),"legacy_sizing_model" if id in legacy_ids else "excessive_trade_frequency" if id in excessive_ids else "negative_forward_performance" if id in poor_ids else "legacy_20_open_positions"))
                if cur.rowcount==1: newly_retired.append(id)
                w.db.execute("DELETE FROM dynamic_pending WHERE account_id=?",(id,))
                w.db.execute("DELETE FROM dynamic_active WHERE id=?",(id,))
            return sorted(newly_retired)
    finally:
        w.db.close()

def admit_forward(path):
    import json
    from factory import Factory,validate
    from dynamic import DynamicWorker
    f=Factory(path)
    worker=DynamicWorker(path)
    admitted=[]
    try:
        worker.db.execute("CREATE TABLE IF NOT EXISTS research_retired(id TEXT PRIMARY KEY, retired_ts REAL NOT NULL, reason TEXT NOT NULL)")
        worker.db.execute("CREATE TABLE IF NOT EXISTS forward_admissions(id TEXT PRIMARY KEY, admitted_ts REAL NOT NULL)")
        worker.db.commit()
        # A failed AI batch must not leave the dedicated pump scanner with
        # candidates but zero executable strategies. Seed the requested 5x
        # paper track only when no pump strategy exists at all.
        pump_count=0
        for existing in worker.db.execute("""
            SELECT d.definition FROM dynamic_active d
            WHERE NOT EXISTS (SELECT 1 FROM research_paused p WHERE p.id=d.id)
              AND NOT EXISTS (SELECT 1 FROM research_retired r WHERE r.id=d.id)
        """).fetchall():
            try:
                if json.loads(existing[0]).get("execution",{}).get("market")=="pump_swings":
                    pump_count+=1
            except (TypeError,ValueError):
                continue
        if pump_count==0:
            templates=[
                ([{"feature":"bear_engulfing","frame":3600,"op":">","value":0}],"Hourly bearish engulfing sniper"),
                ([{"feature":"upper_wick_ratio","frame":3600,"op":">=","value":0.55},{"feature":"bear_breakout_pct","frame":3600,"op":">","value":0}],"Upper-wick rejection and break"),
                ([{"feature":"choch_bear","frame":3600,"op":">","value":0},{"feature":"volume_ratio","frame":3600,"op":">=","value":1.1}],"Structure change with volume"),
                ([{"feature":"bear_fvg_active","frame":3600,"op":">","value":0},{"feature":"premium_zone","frame":3600,"op":">","value":0}],"Premium-zone bearish imbalance"),
                ([{"feature":"swing_high_distance","frame":3600,"op":">=","value":0},{"feature":"rsi","frame":3600,"op":">=","value":70}],"Exhaustion and swing-high fade"),
            ]
            for rules,hypothesis in templates:
                spec={"direction":"short","entries":{"short":rules},"stop_pct":0.03,"target_pct":0.06,
                      "execution":{"market":"pump_swings","leverage":5,"risk_pct":0.01,"daily_max":3,"max_positions":3,"cooldown":3600,"one_per_day":True,"pump_target":"half_retrace"}}
                validate(spec)
                sid=f.register(spec,hypothesis,None)
                logging.warning("PUMP SELF-HEAL | registered strategy=%s",sid[:12])
        rows=f.db.execute("SELECT * FROM strategy_registry s WHERE NOT EXISTS (SELECT 1 FROM forward_admissions a WHERE a.id=s.id) AND NOT EXISTS (SELECT 1 FROM research_retired r WHERE r.id=s.id) ORDER BY created_ts,id").fetchall()
        from research_capacity import ResearchCapacityManager
        capacity=ResearchCapacityManager(worker.db)
        for row in rows:
            spec=json.loads(row["definition"])
            try:
                validate(spec)
                if spec.get("reverse_of"): continue
                rules=[r for group in spec["entries"].values() for r in group]+[r for stages in spec.get("sequence",{}).values() for group in stages for r in group]
                if any(r["feature"] in {"funding_rate","book_imbalance"} for r in rules): continue
                if capacity.active_count()>=capacity.limit:
                    capacity.set_state(row["id"],"awaiting_capacity",f"limit={capacity.limit}")
                    logging.info("Forward admission queued for capacity | strategy=%s",row["id"][:12])
                    continue
                worker.activate(row["id"],spec)
                capacity.set_state(row["id"],"active_forward_test","admitted_forward")
                with worker.db:
                    worker.db.execute("INSERT INTO forward_admissions VALUES(?,?) ON CONFLICT(id) DO NOTHING",(row["id"],time.time()))
                admitted.append(row["id"])
            except (ValueError,KeyError,TypeError):
                logging.warning("Invalid forward candidate: %s",row["id"])
        return admitted
    finally:
        worker.db.close()
        f.db.close()

def repair_reversals(path):
    import json,hashlib
    from factory import Factory,canonical,reverse_spec
    from dynamic import DynamicWorker
    f=Factory(path)
    w=DynamicWorker(path)
    repaired=[]
    try:
        db=w.db
        rows=db.execute("SELECT id,definition FROM strategy_registry").fetchall()
        definitions={r["id"]:json.loads(r["definition"]) for r in rows}
        for old,spec in definitions.items():
            parent=spec.get("reverse_of")
            if not parent or parent not in definitions: continue
            original=definitions[parent]
            if original.get("reverse_of"): continue
            corrected=reverse_spec(original,parent)
            body=canonical(corrected)
            child=hashlib.sha256(body.encode()).hexdigest()
            if child==old: continue
            with db:
                db.execute("UPDATE research_accounts SET balance=balance WHERE id=?",(old,))
                if not db.execute("SELECT 1 FROM research_accounts WHERE id=?",(old,)).fetchone(): continue
                db.execute("INSERT INTO research_paused VALUES(?) ON CONFLICT DO NOTHING",(old,))
                db.execute("DELETE FROM dynamic_pending WHERE account_id=?",(old,))
                cur=db.execute("INSERT INTO strategy_registry VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING",(child,parent,body,"Corrected inverse of "+parent[:12],time.time()))
                db.execute("INSERT INTO research_accounts VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING",(child,1000,1000,1000))
                if cur.rowcount:
                    db.execute("INSERT INTO dynamic_active VALUES(?,?) ON CONFLICT(id) DO NOTHING",(child,body))
                    repaired.append((old,child))
        return repaired
    finally:
        w.db.close()
        f.db.close()

def main():
    from logging_setup import configure
    configure()
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    if not os.environ.get("OPENAI_API_KEY") or not os.environ.get("STRATEGY_MODEL"):
        raise RuntimeError("AI configuration required")
    while True:
        auto_create = os.environ.get("STRATEGY_AUTO_CREATION_ENABLED", "true").lower() in {"1", "true", "yes", "on"}
        if not auto_create:
            logging.info("Automatic strategy creation disabled; preserving current catalogue")
        try:
            if auto_create:
                logging.info("Corrected inverse accounts: %s",repair_reversals(path))
        except Exception:
            logging.exception("Inverse account repair failed")
        try:
            from feedback import snapshot
            snapshot(path)
            if not auto_create:
                result={"status":"disabled","run_status":"disabled","accepted_ids":[]}
            else:
                result=generate(path)
            if result.get("status")=="already_attempted":
                logging.info("Daily generation already completed | status=%s",result.get("run_status"))
            else:
                logging.info("Daily generation | status=%s accepted=%d rejected=%d shortfall=%d",result.get("status","complete"),len(result.get("accepted_ids",[])),result.get("rejected",0),result.get("shortfall",0))
            import json,datetime
            day=datetime.datetime.now(datetime.timezone.utc).date().isoformat()
            detail=json.loads(result.get("detail") or "{}") if result.get("status")=="already_attempted" else result
            if auto_create and (result.get("run_status") in ("complete","failed","partial") or "accepted_ids" in result):
                accepted=set(detail.get("accepted_ids",[]))
                for suffix in (":recovery",":schema-recovery",":topup-1",":topup-2",":topup-3",":topup-4"):
                    if len(accepted)>=20: break
                    recovery=generate(path,day+suffix,{"count":20-len(accepted)})
                    prior=json.loads(recovery.get("detail") or "{}") if recovery.get("status")=="already_attempted" else recovery
                    accepted.update(prior.get("accepted_ids",[]))
                    if recovery.get("run_status")=="started": break
                    logging.info("Daily recovery | accepted_total=%d",len(accepted))
        except Exception:
            logging.exception("Daily generation failed")
        try:
            logging.info("Retired overexposed accounts: %s",retire_overexposed(path))
            logging.info("Forward admissions: %s",admit_forward(path))
        except Exception:
            logging.exception("Forward admission failed")
        try:
            from equity import record_history
            logging.info("Equity snapshots: %s",record_history(path,time.time()))
        except Exception:
            logging.exception("Equity history failed")
        time.sleep(300)

if __name__=="__main__":
    main()
