"""Optional forward-only native pricing. No exchange order API."""
import json
import math
import os

def enabled():
    return os.getenv("RESEARCH_NATIVE_PAPER_PRICING","false").lower()=="true"

def native_symbol(symbol):
    return "BITUNIX:"+symbol.split(":",1)[-1].replace("_","").upper()

def ensure_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS research_native_intents(
      id TEXT PRIMARY KEY,signal_symbol TEXT NOT NULL,execution_symbol TEXT NOT NULL,
      signal_ts REAL NOT NULL,stop_pct REAL NOT NULL,target_pct REAL NOT NULL,
      expires_ts REAL NOT NULL,definition TEXT NOT NULL,status TEXT NOT NULL)""")
    db.execute("CREATE INDEX IF NOT EXISTS native_intent_status ON research_native_intents(status,expires_ts)")
    db.commit()

def geometry(spec,features,ts):
    stop,target=spec["stop_pct"],spec["target_pct"]
    mgmt=spec.get("management",{})
    if "atr_frame" in mgmt:
        frame=mgmt["atr_frame"]
        atr=features.get(("atr_pct",frame))
        end=features.get(("_bar_end",frame),-1)
        if atr is None or not 0<=ts-end<frame: return None
        stop=atr/100*mgmt["atr_stop_multiple"]
        target=atr/100*mgmt["atr_target_multiple"]
    return (stop,target) if all(math.isfinite(v) and 0<v<1 for v in (stop,target)) else None

def prepare(db,id,symbol,ts,spec,features):
    """Called in the same transaction that stores the pending signal."""
    levels=geometry(spec,features,ts)
    if levels is None: return False
    from factory import canonical
    deadline=ts+min(30,max(1,(spec.get("hold_seconds") or 3153600000)*.1))
    db.execute("INSERT INTO research_native_intents VALUES(?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING",
      (id,symbol,native_symbol(symbol),ts,*levels,deadline,canonical(spec),"pending"))
    return True

def intent(db,id):
    return db.execute("SELECT * FROM research_native_intents WHERE id=?",(id,)).fetchone()

def finish(db,id,status):
    with db:
        db.execute("UPDATE research_native_intents SET status=? WHERE id=? AND status='pending'",(status,id))
        db.execute("DELETE FROM dynamic_pending WHERE id=?",(id,))

def expire(db,now):
    with db:
        db.execute("DELETE FROM dynamic_pending WHERE id IN (SELECT id FROM research_native_intents WHERE status='pending' AND expires_ts<?)",(now,))
        db.execute("UPDATE research_native_intents SET status='expired_no_native_tick' WHERE status='pending' AND expires_ts<?",(now,))

def fill(worker,p,meta,spec,symbol,ts,price,fresh):
    """Only an actual, fresh, post-signal native tick may fill this intent."""
    from factory import canonical
    if meta["status"]!="pending": return "already_resolved"
    if worker.db.execute("SELECT 1 FROM research_positions WHERE id=?",(p["id"],)).fetchone(): return "filled"
    if symbol!=meta["execution_symbol"] or not symbol.startswith("BITUNIX:"): return "wrong_venue"
    if ts<=meta["signal_ts"]: return "awaiting_native_tick"
    if ts>meta["expires_ts"]: return "expired_no_native_tick"
    if not fresh: return "awaiting_native_tick"
    if not enabled(): return "policy_disabled"
    if not spec or canonical(spec)!=meta["definition"]: return "definition_changed"
    sign=1 if p["side"]=="long" else -1
    fill_price=price*(1+sign*.0005)
    from research_leases import open_claim_key,try_claim
    if worker.lease_holder and not try_claim(worker.db,open_claim_key(p["id"]),worker.lease_holder,worker.fence_token):
        return "claim_unavailable"
    opened=worker.ledger.open(p["id"],p["account_id"],symbol,p["side"],ts,fill_price,
        worker.notional/fill_price,worker.notional*.0006,
        fill_price*(1-sign*meta["stop_pct"]),fill_price*(1+sign*meta["target_pct"]),
        ts+(spec.get("hold_seconds") or 3153600000),execution=spec.get("execution"),
        price_evidence={"symbol":symbol,"ts":ts,"price":price})
    return "filled" if opened else "ledger_rejected"
