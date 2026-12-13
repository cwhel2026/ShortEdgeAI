"""Conservative coverage of aggregate IDs actually accepted by paper observer.
Not proof of underlying individual trade coverage or an exchange-side fill.
No continuity claim for providers without documented sequence semantics.
"""
import math
import re

def ensure(db):
    db.execute("""CREATE TABLE IF NOT EXISTS research_sequence_intervals(
        symbol TEXT NOT NULL,first_id BIGINT NOT NULL,last_id BIGINT NOT NULL,
        first_ts REAL NOT NULL,last_ts REAL NOT NULL,PRIMARY KEY(symbol,first_id))""")
    db.commit()

def ident(v):
    if not re.fullmatch(r"[0-9]{1,19}",str(v)):return None
    n=int(v)
    return n if 0<=n<=9223372036854775807 else None

class Coverage:
    def __init__(self,db):
        self.db=db;self.current={};self.dirty={}
        ensure(db)
    def observe(self,symbol,id,ts):
        if not symbol.startswith("BINANCE:"):return
        n=ident(id)
        if n is None or not math.isfinite(ts):return
        if symbol not in self.current:
            row=self.db.execute("SELECT first_id,last_id,first_ts,last_ts FROM research_sequence_intervals WHERE symbol=? ORDER BY first_id DESC LIMIT 1",(symbol,)).fetchone()
            self.current[symbol]=tuple(row[i] for i in range(4)) if row else None
        current=self.current[symbol]
        if current and n<=current[1]:return # replay cannot retroactively repair a gap
        if current and n==current[1]+1 and ts>=current[3]:
            interval=(current[0],n,current[2],ts)
        else:
            interval=(n,n,ts,ts)
        self.current[symbol]=interval
        self.dirty[symbol,interval[0]]=interval
    def write_checkpoint(self):
        if not self.dirty:return
        rows=[(symbol,*row) for (symbol,_),row in sorted(self.dirty.items())]
        for start in range(0,len(rows),150):
            batch=rows[start:start+150]
            self.db.execute("""INSERT INTO research_sequence_intervals VALUES """+",".join(["(?,?,?,?,?)"]*len(batch))+"""
                ON CONFLICT(symbol,first_id) DO UPDATE SET last_id=excluded.last_id,last_ts=excluded.last_ts
                WHERE excluded.last_id>research_sequence_intervals.last_id""",tuple(v for row in batch for v in row))
    def flush(self):
        if not self.dirty:return
        with self.db:
            self.write_checkpoint()
        self.dirty.clear()

def report(db,p):
    from assistant_queries import _exists
    import json
    base={"status":"unavailable","note":"Coverage concerns accepted aggregate IDs, not individual trades, liquidity or real fills."}
    if not p["symbol"].startswith("BINANCE:"):return {**base,"status":"unsupported_sequence"}
    if not _exists(db,"research_sequence_intervals") or not _exists(db,"research_fill_origin"):return base
    origins={}
    for row in db.execute("SELECT leg,payload FROM research_fill_origin WHERE trade_id=?",(p["id"],)):
        origins[row[0]]=json.loads(row[1])
    start=ident(origins.get("entry",{}).get("exchange_trade_id"))
    end=ident(origins.get("exit",{}).get("exchange_trade_id"))
    if start is None or end is None or end<start:return {**base,"reason":"missing_or_invalid_boundary_ids"}
    interval=db.execute("""SELECT first_id,last_id,first_ts,last_ts FROM research_sequence_intervals
        WHERE symbol=? AND first_id<=? AND last_id>=? ORDER BY first_id DESC LIMIT 1""",(p["symbol"],start,end)).fetchone()
    if interval:return {**base,"status":"contiguous_observed_ids","entry_id":str(start),"exit_id":str(end),"aggregate_count":end-start+1}
    a=db.execute("SELECT 1 FROM research_sequence_intervals WHERE symbol=? AND first_id<=? AND last_id>=?",(p["symbol"],start,start)).fetchone()
    b=db.execute("SELECT 1 FROM research_sequence_intervals WHERE symbol=? AND first_id<=? AND last_id>=?",(p["symbol"],end,end)).fetchone()
    return {**base,"status":"gap_detected" if a and b else "coverage_incomplete","entry_id":str(start),"exit_id":str(end)}


def report_open(db,p):
    """Coverage since entry through latest persisted accepted ID, not wall time."""
    import json
    if not p["symbol"].startswith("BINANCE:"):return {"status":"unsupported_sequence"}
    origin=db.execute("SELECT payload FROM research_fill_origin WHERE trade_id=? AND leg='entry'",(p["id"],)).fetchone()
    start=ident(json.loads(origin[0]).get("exchange_trade_id")) if origin else None
    if start is None:return {"status":"coverage_incomplete"}
    latest=db.execute("SELECT first_id,last_id,last_ts FROM research_sequence_intervals WHERE symbol=? ORDER BY first_id DESC LIMIT 1",(p["symbol"],)).fetchone()
    if not latest or latest["last_id"]<start:return {"status":"coverage_incomplete"}
    interval=db.execute("SELECT last_id FROM research_sequence_intervals WHERE symbol=? AND first_id<=? AND last_id>=?",(p["symbol"],start,start)).fetchone()
    if not interval:return {"status":"coverage_incomplete"}
    return {"status":"gap_detected" if interval["last_id"]<latest["last_id"] else "contiguous_through_last_recorded_id","last_ts":latest["last_ts"]}
