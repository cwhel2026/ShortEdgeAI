"""Observe paper signals for opted-in accounts. No exchange access or orders."""
import os,time,logging,json
from live_accounts import LiveAccounts

def scan(store,now=None,contracts=None):
    now=time.time() if now is None else now
    db=store.db
    db.execute("""CREATE TABLE IF NOT EXISTS live_shadow_signals(
        telegram_id TEXT NOT NULL, position_id TEXT NOT NULL, observed_ts REAL NOT NULL,
        snapshot TEXT NOT NULL, PRIMARY KEY(telegram_id,position_id))""")
    db.commit()
    with db:
        rows=db.execute("""SELECT p.telegram_id,p.settings,r.id,r.symbol,r.side,r.entry,r.stop,r.target,r.entry_ts
            FROM live_preferences p JOIN research_positions r ON r.account_id=p.strategy_id
            JOIN live_users u ON u.telegram_id=p.telegram_id
            WHERE r.exit_ts IS NULL AND r.entry_ts>=? AND r.entry_ts<=?
            AND NOT EXISTS(SELECT 1 FROM live_paused s WHERE s.telegram_id=p.telegram_id)
            AND NOT EXISTS(SELECT 1 FROM live_shadow_signals s WHERE s.telegram_id=p.telegram_id AND s.position_id=r.id)
            ORDER BY r.entry_ts LIMIT 500""",(now-60,now)).fetchall()
        count=0
        for row in rows:
            snapshot={k:row[k] for k in ("symbol","side","entry","stop","target","entry_ts")}
            snapshot["settings"]=json.loads(row["settings"])
            snapshot["execution_enabled"]=False
            snapshot["status"]="observed_only"
            if contracts and row["symbol"].startswith("BITUNIX:"):
                from dry_run import preview
                contract=contracts.get(row["symbol"].split(":",1)[1])
                if contract:
                    try:
                        snapshot["preview"]=preview(snapshot["settings"],contract,row["entry"],row["stop"],row["target"],row["side"],snapshot["settings"]["capital"])
                        snapshot["status"]="hypothetical_sized"
                    except (ValueError,ArithmeticError,KeyError,TypeError):
                        snapshot["status"]="sizing_rejected"
            count+=db.execute("INSERT INTO live_shadow_signals VALUES(?,?,?,?) ON CONFLICT DO NOTHING",(row["telegram_id"],row["id"],now,json.dumps(snapshot))).rowcount
        return count

def fetch_contracts():
    import httpx
    with httpx.Client(timeout=10,follow_redirects=False) as client:
        response=client.get("https://fapi.bitunix.com/api/v1/futures/market/trading_pairs")
        response.raise_for_status()
        payload=response.json()
    if str(payload.get("code"))!="0" or not isinstance(payload.get("data"),list):
        raise ValueError("Invalid contract response")
    contracts={x["symbol"]:x for x in payload["data"] if isinstance(x,dict) and x.get("symbol","").endswith("USDT") and x.get("symbolStatus")=="OPEN"}
    if not contracts: raise ValueError("No open contracts")
    return contracts

def main():
    logging.basicConfig(level=logging.INFO)
    contracts={}
    refresh_at=0
    while True:
        if time.monotonic()>=refresh_at:
            try:
                contracts=fetch_contracts()
                refresh_at=time.monotonic()+60
            except Exception:
                contracts={}
                refresh_at=time.monotonic()+15
                logging.warning("Contract metadata unavailable; observation only")
        store=None
        try:
            store=LiveAccounts(os.environ["DATABASE_URL"])
            count=scan(store,contracts=contracts)
            if count: logging.info("Shadow signals recorded: %d",count)
        except Exception:
            logging.error("Shadow scan unavailable")
        finally:
            if store: store.close()
        time.sleep(5)

if __name__=="__main__": main()
