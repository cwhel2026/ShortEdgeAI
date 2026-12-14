"""Periodic exchange state observer. Never places orders or enables execution."""
import json
import logging
import os
import time
from decimal import Decimal

from live_exchange_readonly import STALE_SECONDS, fetch_state
from live_protection import normalize_pending_tpsl, protection_verified_for_open_positions
from live_reconciliation import parse_position_quantity, snapshot_reconcile_flags, POSITION_QTY_KEYS

ADVISORY_LOCK=824612063
DEFAULT_INTERVAL=2.0

def ensure_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS live_exchange_snapshots(
        telegram_id TEXT PRIMARY KEY, polled_at REAL NOT NULL,
        account_ts REAL NOT NULL, position_ts REAL NOT NULL, quote_ts REAL NOT NULL,
        state TEXT NOT NULL, raw TEXT NOT NULL)""")
    db.commit()

def load_api_keys(db,owner):
    from cryptography.fernet import Fernet
    row=db.execute("SELECT ciphertext FROM live_credentials WHERE telegram_id=?",(str(owner),)).fetchone()
    if not row: raise ValueError("No credentials")
    return json.loads(Fernet(os.environ["LIVE_CREDENTIAL_KEY"]).decrypt(row["ciphertext"].encode()))

def _unwrap_account(data):
    if isinstance(data,list):
        return next(x for x in data if x.get("marginCoin")=="USDT")
    return data

def _available(account):
    available=Decimal(str(account["available"]))
    if not available.is_finite() or available<0: raise ValueError("Invalid balance")
    return available

def _count_positions(data):
    if not isinstance(data, list):
        raise ValueError("Unrecognized exchange position response")
    count = 0
    for row in data:
        if not isinstance(row,dict) or not any(k in row for k in POSITION_QTY_KEYS) or not (row.get('symbol') or row.get('positionId')):
            raise ValueError('Invalid exchange position row')
        qty, status = parse_position_quantity(row)
        if status == "unknown":
            raise ValueError("Unrecognized exchange position quantity")
        if qty and qty != 0:
            count += 1
    return count

def _pending_orders(data):
    if isinstance(data,list):
        if len(data)>=100: raise ValueError("Pending order list may be truncated")
        rows=data
    elif isinstance(data,dict):
        rows=data.get("orderList",data.get("orders"))
        if not isinstance(rows,list):
            raise ValueError("Unrecognized exchange order response")
        total=data.get("total")
        if total is not None:
            if isinstance(total,bool) or not str(total).isdigit() or int(total)!=len(rows):
                raise ValueError("Incomplete pending order snapshot")
        elif len(rows)>=100:
            raise ValueError("Pending order snapshot may be truncated")
    else:
        raise ValueError("Unrecognized exchange order response")
    if any(not isinstance(row,dict) for row in rows):
        raise ValueError("Invalid pending order row")
    return rows

def normalize_reads(reads,*,paused=False,daily_loss=0,reserved_loss=0,global_enabled=False,
                      reconciled=False,protection_verified=False,pending_unknown=None):
    account=_unwrap_account(reads["account"]["data"])
    account_ts=float(reads["account"]["observed_ts"])
    position_ts=float(reads["positions"]["observed_ts"])
    orders_ts=float(reads["orders"]["observed_ts"])
    quote_ts=min(account_ts,position_ts,orders_ts)
    orders=_pending_orders(reads["orders"]["data"])
    if pending_unknown is None: pending_unknown=bool(orders)
    state={"global_enabled":global_enabled,"paused":paused,"reconciled":reconciled,
           "protection_verified":protection_verified,"account_ts":account_ts,"position_ts":position_ts,
           "quote_ts":quote_ts,"pending_unknown":pending_unknown,"available":str(_available(account)),
           "daily_loss":daily_loss,"reserved_loss":reserved_loss,"positions":_count_positions(reads["positions"]["data"])}
    raw={"account":account,"positions":reads["positions"]["data"],"orders":orders,
         "observed":{"account":account_ts,"positions":position_ts,"orders":orders_ts}}
    return state,raw

def is_fresh(state,now,*,limit=STALE_SECONDS):
    for key in ("account_ts","position_ts","quote_ts"):
        age=Decimal(str(now))-Decimal(str(state[key]))
        if not age.is_finite() or not 0<=age<=limit: return False
    return True

def _write_snapshot(db,owner,polled_at,state,raw):
    db.execute("""INSERT INTO live_exchange_snapshots VALUES(?,?,?,?,?,?,?)
        ON CONFLICT(telegram_id) DO UPDATE SET polled_at=excluded.polled_at,
        account_ts=excluded.account_ts,position_ts=excluded.position_ts,quote_ts=excluded.quote_ts,
        state=excluded.state,raw=excluded.raw""",
        (str(owner),polled_at,state["account_ts"],state["position_ts"],state["quote_ts"],
         json.dumps(state,sort_keys=True),json.dumps(raw,sort_keys=True)))

def persist_snapshot(db,owner,polled_at,state,raw):
    with db:
        _write_snapshot(db,owner,polled_at,state,raw)

def load_snapshot(db,owner):
    row=db.execute("SELECT polled_at,account_ts,position_ts,quote_ts,state,raw FROM live_exchange_snapshots WHERE telegram_id=?",
                   (str(owner),)).fetchone()
    if not row: return None
    return {"polled_at":row["polled_at"],"timestamps":{"account":row["account_ts"],"positions":row["position_ts"],
            "quote":row["quote_ts"]},"state":json.loads(row["state"]),"raw":json.loads(row["raw"])}

def preflight_state(db,owner,now,*,global_enabled=False):
    """Merge persisted exchange observation with pause flag for guard preflight."""
    row=load_snapshot(db,owner)
    if row is None: raise ValueError("No exchange snapshot")
    state=dict(row["state"])
    paused=bool(db.execute("SELECT 1 FROM live_paused WHERE telegram_id=?",(str(owner),)).fetchone())
    state["paused"]=paused
    state["global_enabled"]=global_enabled
    state["fresh"]=is_fresh(state,now)
    return state

def _poll_user_db(db,owner,*,transport=None,now,**normalize_kwargs):
    from live_exchange_private import BitunixPrivateWrite

    credential=db.execute("SELECT updated_ts FROM live_credentials WHERE telegram_id=?",(str(owner),)).fetchone()
    if not credential: raise ValueError("No credentials")
    credential_ts=credential["updated_ts"]
    keys=load_api_keys(db,owner)
    reads=fetch_state(keys["key"],keys["secret"],transport=transport)
    paused=bool(db.execute("SELECT 1 FROM live_paused WHERE telegram_id=?",(str(owner),)).fetchone())
    state,raw=normalize_reads(reads,paused=paused,**normalize_kwargs)
    protection=None
    positions=raw.get("positions") if isinstance(raw.get("positions"),list) else []
    open_count=0
    for row in positions:
        qty,status=parse_position_quantity(row)
        if status=="unknown":
            open_count=-1
            break
        if qty and qty!=0:
            open_count+=1
    if open_count < 0:
        protection = False
    elif open_count>0:
        writer=BitunixPrivateWrite(keys["key"],keys["secret"],transport=transport,clock=lambda:now)
        tpsl=writer.get_pending_tpsl(limit=100)
        if tpsl["outcome"]=="confirmed":
            protection=protection_verified_for_open_positions(
                positions,tpsl.get("data"),now,trigger_source="bitunix_rest",
            )
        else:
            protection=False
            raw.setdefault("protection_notes",[]).append(
                {"outcome":tpsl["outcome"],"notes":tpsl.get("notes"),"msg":"pending_tpsl_rest_ambiguous"},
            )
    flags=snapshot_reconcile_flags(
        db,owner,pending_orders=raw.get("orders"),positions=positions,protection_verified=protection,
    )
    state["reconciled"]=flags["reconciled"]
    state["pending_unknown"]=flags["pending_unknown"]
    state["protection_verified"]=flags["protection_verified"]
    state["journal_unresolved"]=flags["unresolved_intents"]
    state["orphan_pending_orders"]=flags["orphan_pending_orders"]
    state["quantity_unknown"]=flags.get("quantity_unknown",False)
    current=db.execute("SELECT updated_ts FROM live_credentials WHERE telegram_id=?",(str(owner),)).fetchone()
    if not current or current["updated_ts"]!=credential_ts:
        raise ValueError("Credentials changed during exchange poll")
    # Successful authenticated account observation renews read-auth evidence
    # for the same credential revision. It does not certify trading permissions.
    db.execute("""INSERT INTO live_verifications VALUES(?,?,?,?)
      ON CONFLICT(telegram_id) DO UPDATE SET credential_ts=excluded.credential_ts,
      checked_ts=excluded.checked_ts,outcome=excluded.outcome
      WHERE live_verifications.checked_ts<=excluded.checked_ts
      AND (live_verifications.credential_ts<>excluded.credential_ts
        OR live_verifications.outcome<>'verified'
        OR live_verifications.checked_ts<=excluded.checked_ts-300)""",
      (str(owner),credential_ts,state["account_ts"],"verified"))
    _write_snapshot(db,owner,now,state,raw)
    return state

def poll_user(store,owner,*,transport=None,now=None,**normalize_kwargs):
    now=time.time() if now is None else now
    with store.db:
        return _poll_user_db(store.db,owner,transport=transport,now=now,**normalize_kwargs)

def poll_all(store,*,transport=None,now=None):
    now=time.time() if now is None else now
    db=store.db
    ensure_schema(db)
    owners=[r["telegram_id"] for r in db.execute("SELECT telegram_id FROM live_credentials ORDER BY telegram_id").fetchall()]
    if not owners:
        return {"polled":0,"owners":0}
    with db:
        if hasattr(db,"conn"):
            if not db.execute("SELECT pg_try_advisory_xact_lock(?) AS acquired",(ADVISORY_LOCK,)).fetchone()["acquired"]:
                return {"polled":0,"skipped":"lock","owners":len(owners)}
        polled=0
        for owner in owners:
            try:
                _poll_user_db(db,owner,transport=transport,now=now)
                polled+=1
            except Exception:
                logging.warning("Exchange poll failed for %s",owner,exc_info=True)
    return {"polled":polled,"owners":len(owners)}

def main():
    if os.environ.get("LIVE_EXCHANGE_POLLER_ENABLED","").lower() not in ("1","true","yes"):
        raise SystemExit("LIVE_EXCHANGE_POLLER_ENABLED is off")
    logging.basicConfig(level=logging.INFO)
    interval=float(os.environ.get("LIVE_EXCHANGE_POLL_INTERVAL",DEFAULT_INTERVAL))
    path=os.environ["DATABASE_URL"]
    from live_accounts import LiveAccounts
    while True:
        store=None
        try:
            store=LiveAccounts(path)
            result=poll_all(store)
            if result.get("polled"): logging.info("Exchange poll | %s",json.dumps(result,sort_keys=True))
        except Exception:
            logging.error("Exchange poller cycle failed",exc_info=True)
        finally:
            if store: store.close()
        time.sleep(interval)

if __name__=="__main__":
    from logging_setup import configure
    configure()
    main()