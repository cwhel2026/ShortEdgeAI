"""Observe paper signals for opted-in accounts. No exchange access or orders."""
import os,time,logging,json
from live_accounts import LiveAccounts

def scan(store,now=None):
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
            count+=db.execute("INSERT INTO live_shadow_signals VALUES(?,?,?,?) ON CONFLICT DO NOTHING",(row["telegram_id"],row["id"],now,json.dumps(snapshot))).rowcount
        return count

def main():
    logging.basicConfig(level=logging.INFO)
    while True:
        store=None
        try:
            store=LiveAccounts(os.environ["DATABASE_URL"])
            count=scan(store)
            if count: logging.info("Shadow signals recorded: %d",count)
        except Exception:
            logging.error("Shadow scan unavailable")
        finally:
            if store: store.close()
        time.sleep(5)

if __name__=="__main__": main()
