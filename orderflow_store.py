"""Dedicated tables only. No legacy strategy or order tables are modified."""
import base64
import gzip
import json
import os
import time
import uuid

from storage import connect

DDL=(
"""CREATE TABLE IF NOT EXISTS oflab_market (venue TEXT NOT NULL,symbol TEXT NOT NULL,updated_at REAL NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(venue,symbol))""",
"""CREATE TABLE IF NOT EXISTS oflab_history (venue TEXT NOT NULL,symbol TEXT NOT NULL,ts REAL NOT NULL,payload TEXT NOT NULL,PRIMARY KEY(venue,symbol,ts))""",
"""CREATE TABLE IF NOT EXISTS oflab_batches (id TEXT PRIMARY KEY,created_at REAL NOT NULL,events INTEGER NOT NULL,compressed TEXT NOT NULL)""",
"""CREATE TABLE IF NOT EXISTS oflab_candidates (id TEXT PRIMARY KEY,symbol TEXT NOT NULL,observed_at REAL NOT NULL,payload TEXT NOT NULL)""",
"""CREATE TABLE IF NOT EXISTS oflab_profiles (id TEXT PRIMARY KEY,venue TEXT NOT NULL,symbol TEXT NOT NULL,created_at REAL NOT NULL,payload TEXT NOT NULL)""",
"""CREATE TABLE IF NOT EXISTS oflab_worker (id INTEGER PRIMARY KEY,updated_at REAL NOT NULL,payload TEXT NOT NULL)""",
"CREATE INDEX IF NOT EXISTS oflab_history_ts ON oflab_history(ts)",
"CREATE INDEX IF NOT EXISTS oflab_batches_ts ON oflab_batches(created_at)",
"CREATE INDEX IF NOT EXISTS oflab_candidates_ts ON oflab_candidates(observed_at)",
"CREATE INDEX IF NOT EXISTS oflab_profiles_ts ON oflab_profiles(created_at)",
)
def encode(data): return json.dumps(data,separators=(",",":"),allow_nan=False,sort_keys=True)

class Store:
    def __init__(self,path,writer=False):
        self.db=connect(path)
        try:
            if writer and hasattr(self.db,"conn"):
                # Dedicated advisory lock on this connection, released at disconnect.
                if not self.db.execute("SELECT pg_try_advisory_lock(701144991)").fetchone()[0]:
                    raise RuntimeError("Order Flow Lab writer already running")
                self.db.execute("SET statement_timeout TO '8s'")
                self.db.execute("SET lock_timeout TO '2s'")
            if writer:
                for sql in DDL: self.db.execute(sql)
                from orderflow_paper import ensure_schema,seed,recover
                ensure_schema(self.db)
                with self.db:
                    seed(self.db,time.time())
                    recover(self.db,time.time())
                self.db.commit()
        except BaseException:
            self.db.close()
            raise
        self.writer=writer
        self.decision_barriers={}
    def close(self): self.db.close()
    def checkpoint_ids(self):
        return {r[0]:json.loads(r[1]).get("last_binance_id") for r in self.db.execute("SELECT symbol,payload FROM oflab_market WHERE venue='BINANCE'")}
    def batch(self,sql,rows):
        if not rows:return
        if hasattr(self.db,"conn"):
            # psycopg executemany uses pipeline mode where available. One
            # round-trip per batch, not one per large JSON snapshot.
            with self.db.conn.cursor() as cur:cur.executemany(sql.replace("?","%s"),rows)
        else:self.db.executemany(sql,rows)
    def write(self,snapshots,events,candidates,profiles,health,history=False,paper_observations=(),paper_candidates=(),publish_health=True):
        if not self.writer: raise RuntimeError("Read only")
        now=health["ts"]
        from orderflow_paper import advance,queue_signals
        # Serialize/compress outside the transaction to shorten lock tenure.
        market_rows=[(s["venue"],s["symbol"],now,encode(s)) for s in snapshots]
        history_rows=[]
        if history:
            for s in snapshots:
                mini={k:s.get(k) for k in ("last_trade","cvd_reported_side","trade_fresh","segment","sessions","run_id")}
                mini["price"]=(s.get("daily") or {}).get("close")
                mini["poc"]=(s.get("daily") or {}).get("poc")
                mini["book"]={k:s["book"].get(k) for k in ("spread_bps","imbalance","microprice")} if s.get("book") else None
                history_rows.append((s["venue"],s["symbol"],now,encode(mini)))
        raw=base64.b64encode(gzip.compress(encode(events).encode(),compresslevel=1)).decode() if events else None
        candidate_rows=[(c["id"],c["symbol"],c["observed_ts"],encode(c)) for c in candidates]
        profile_rows=[(p["id"],p["venue"],p["symbol"],now,encode(p)) for p in profiles]
        with self.db:
            enabled=health.get("paper_orders_enabled",False)
            advance(self.db,paper_observations,now,enabled,self.decision_barriers)
            # Do not timestamp the decision before potentially slow snapshot preparation.
            decision_time=time.time() if health.get("runtime_clock") else now
            queued=queue_signals(self.db,paper_candidates,decision_time) if enabled else []
            self.batch("""INSERT INTO oflab_market VALUES(?,?,?,?) ON CONFLICT(venue,symbol) DO UPDATE
                SET updated_at=excluded.updated_at,payload=excluded.payload""",market_rows)
            self.batch("INSERT INTO oflab_history VALUES(?,?,?,?) ON CONFLICT DO NOTHING",history_rows)
            if raw:self.db.execute("INSERT INTO oflab_batches VALUES(?,?,?,?)",(uuid.uuid4().hex,now,len(events),raw))
            self.batch("INSERT INTO oflab_candidates VALUES(?,?,?,?) ON CONFLICT DO NOTHING",candidate_rows)
            self.batch("INSERT INTO oflab_profiles VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING",profile_rows)
            if publish_health:
                self.db.execute("""INSERT INTO oflab_worker VALUES(1,?,?) ON CONFLICT(id) DO UPDATE
                    SET updated_at=excluded.updated_at,payload=excluded.payload""",(now,encode(health)))
            counts={r[0]:r[1] for r in self.db.execute("SELECT state,COUNT(*) FROM oflab_paper_orders GROUP BY state")}
        if health.get("runtime_clock"):
            committed=time.time()
            self.decision_barriers.update({id:committed for id in queued})
            self.decision_barriers={id:t for id,t in self.decision_barriers.items() if committed-t<=30}
        return counts
    def prune(self,now,raw_hours=6):
        # Bounded deletes; never delete candidate evidence or completed research results.
        raw_hours=max(1,min(48,raw_hours))
        with self.db:
            self.db.execute("DELETE FROM oflab_batches WHERE id IN (SELECT id FROM oflab_batches WHERE created_at<? ORDER BY created_at LIMIT 2000)",(now-raw_hours*3600,))
            self.db.execute("DELETE FROM oflab_history WHERE (venue,symbol,ts) IN (SELECT venue,symbol,ts FROM oflab_history WHERE ts<? ORDER BY ts LIMIT 5000)",(now-7*86400,))
    def snapshot(self,symbol=None,now=None):
        now=time.time() if now is None else now
        # A read does not create any tables on the old production schema.
        if hasattr(self.db,"conn"):
            exists=self.db.execute("SELECT to_regclass('oflab_worker')").fetchone()[0]
        else:
            exists=self.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='oflab_worker'").fetchone()
        if not exists:return {"state":"not_started","paper_only":True,"markets":[],"worker":None,"candidates":[]}
        worker=self.db.execute("SELECT updated_at,payload FROM oflab_worker WHERE id=1").fetchone()
        rows=self.db.execute("SELECT updated_at,payload FROM oflab_market"+(" WHERE symbol=?" if symbol else "")+" ORDER BY symbol,venue",(symbol,) if symbol else ()).fetchall()
        data=[]
        for row in rows:
            s=json.loads(row["payload"])
            age=now-row["updated_at"]
            s["snapshot_age"]=age
            s["trade_fresh"]=bool(s.get("trade_fresh") and s.get("last_trade") is not None and 0<=now-s["last_trade"]<=10 and 0<=age<=15)
            if s.get("book"):s["book"]["fresh"]=0<=now-s["book"]["ts"]<=3 and 0<=age<=15
            data.append(s)
        candidates=[json.loads(r[0]) for r in self.db.execute("SELECT payload FROM oflab_candidates"+(" WHERE symbol=?" if symbol else "")+" ORDER BY observed_at DESC LIMIT 50",(symbol,) if symbol else ())]
        fresh=bool(worker and 0<=now-worker["updated_at"]<=20)
        return {"state":"observing" if fresh else "stale","paper_only":True,"markets":data,
            "worker":json.loads(worker["payload"]) if worker else None,"candidates":candidates}
    def paper(self,limit=100):
        from orderflow_paper import summary
        if hasattr(self.db,"conn"):
            exists=self.db.execute("SELECT to_regclass('oflab_paper_accounts')").fetchone()[0]
        else:
            exists=self.db.execute("SELECT name FROM sqlite_master WHERE type='table' AND name='oflab_paper_accounts'").fetchone()
        if not exists:return {"accounts":[],"orders":[],"mode":"not_started","real_orders_enabled":False}
        return summary(self.db,limit)
    def history(self,symbol,venue,limit=240):
        rows=self.db.execute("SELECT ts,payload FROM oflab_history WHERE symbol=? AND venue=? ORDER BY ts DESC LIMIT ?",(symbol,venue,min(1000,max(1,limit)))).fetchall()
        return [{"ts":r["ts"],**json.loads(r["payload"])} for r in reversed(rows)]
