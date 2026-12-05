"""Marked equity before funding; missing prices are never treated as zero P&L."""
from universal import UniversalLedger

def snapshot(path,now,max_age=30):
    ledger=UniversalLedger(path)
    try:
        db=ledger.db
        db.execute("CREATE TABLE IF NOT EXISTS research_prices(symbol TEXT PRIMARY KEY, ts REAL NOT NULL, price REAL NOT NULL)")
        db.commit()
        result=[]
        for a in db.execute("SELECT * FROM research_accounts").fetchall():
            positions=db.execute("SELECT p.*,m.price AS mark,m.ts AS mark_ts FROM research_positions p LEFT JOIN research_prices m ON p.symbol=m.symbol WHERE p.account_id=? AND p.exit_ts IS NULL",(a["id"],)).fetchall()
            unrealized=0.
            stale=0
            for p in positions:
                if p["mark_ts"] is None or not p["entry_ts"]<=p["mark_ts"]<=now or now-p["mark_ts"]>max_age:
                    stale+=1
                    continue
                sign=1 if p["side"]=="long" else -1
                fill=p["mark"]*(1-sign*.0005)
                unrealized+=(fill-p["entry"])*p["qty"]*sign-fill*p["qty"]*.0006
            result.append({"id":a["id"],"balance":a["balance"],"initial_balance":a["initial_balance"],"open_positions":len(positions),"stale_positions":stale,"equity_before_funding":None if stale else a["balance"]+unrealized,"unrealized_before_funding":None if stale else unrealized})
        return result
    finally:
        ledger.db.close()


def record_history(path,now):
    rows=snapshot(path,now)
    ledger=UniversalLedger(path)
    try:
        ledger.db.execute("CREATE TABLE IF NOT EXISTS research_equity_history(account_id TEXT NOT NULL,ts REAL NOT NULL,balance REAL NOT NULL,equity REAL,stale_positions INTEGER NOT NULL,PRIMARY KEY(account_id,ts))")
        bucket=int(now//300)*300
        with ledger.db:
            for a in rows:
                ledger.db.execute("INSERT INTO research_equity_history VALUES(?,?,?,?,?) ON CONFLICT(account_id,ts) DO NOTHING",(a["id"],bucket,a["balance"],a["equity_before_funding"],a["stale_positions"]))
        return len(rows)
    finally:
        ledger.db.close()
