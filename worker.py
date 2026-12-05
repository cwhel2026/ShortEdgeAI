"""Single-writer paper research worker. No live order execution."""
import hashlib
import time
import json
from research import ResearchEngine
from paper_engine import PaperEngine

class Worker:
    def __init__(self,path,notional=100,buffered=False):
        self.paper=PaperEngine(path)
        self.research=ResearchEngine()
        self.notional=notional
        self.buffered=buffered
        self.marks={}
        self.dirty={}
        self.exposed=set()
        self.loaded=False
        self.previous_features={}
        self.health_count=0
        self.health_at=0
        self.db=self.paper.account.db
        self.db.execute("""CREATE TABLE IF NOT EXISTS pending_signals(
          id TEXT PRIMARY KEY, symbol TEXT NOT NULL, strategy TEXT NOT NULL,
          ts REAL NOT NULL, UNIQUE(symbol,strategy))""")
        self.db.execute('CREATE TABLE IF NOT EXISTS worker_health (id INTEGER PRIMARY KEY, last_processed REAL NOT NULL, events INTEGER NOT NULL)')
        self.db.execute('CREATE TABLE IF NOT EXISTS signal_context (id TEXT PRIMARY KEY, context TEXT NOT NULL)')
        self.db.execute('CREATE TABLE IF NOT EXISTS position_excursions (id TEXT PRIMARY KEY, low REAL NOT NULL, high REAL NOT NULL)')
        self.db.commit()

    def flush(self):
        if not self.dirty: return
        with self.db:
            rows=sorted(self.dirty.items())
            for start in range(0,len(rows),250):
                chunk=rows[start:start+250]
                self.db.execute("INSERT INTO paper_marks VALUES "+",".join(["(?,?,?)"]*len(chunk))+" ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts,price=excluded.price WHERE excluded.ts>=paper_marks.ts",tuple(v for symbol,(ts,price) in chunk for v in (symbol,ts,price)))
        self.dirty.clear()

    def observe(self,symbol,trade):
        if self.buffered:
            if not self.loaded:
                self.exposed={r[0] for r in self.db.execute("SELECT symbol FROM paper_positions WHERE exit_ts IS NULL UNION SELECT symbol FROM pending_signals")}
                self.marks={r[0]:r[1] for r in self.db.execute("SELECT symbol,ts FROM paper_marks")}
                self.loaded=True
            if trade.ts<self.marks.get(symbol,float("-inf")): return {"status":"out_of_order"}
            self.marks[symbol]=trade.ts
            self.dirty[symbol]=(trade.ts,trade.price)
            if symbol not in self.exposed:
                result=self.research.observe(symbol,trade)
                f=result["features"]
                prior=self.previous_features.get(symbol)
                if f: self.previous_features[symbol]=f
                if result["state"]!="qualified" or not f or "accelerating_price" in result["squeeze_flags"]:
                    self.heartbeat()
                    return {"status":"processed","opened":[],"closed":[],"research":result}
                # Qualified markets enter the original execution path.
                self.exposed.add(symbol)
                return self.observe_full(symbol,trade,result,prior)
        return self.observe_full(symbol,trade)

    def observe_full(self,symbol,trade,result=None,prior=None):
        previous=self.db.execute("SELECT ts FROM paper_marks WHERE symbol=?",(symbol,)).fetchone()
        if previous and trade.ts<previous[0]:
            return {"status":"out_of_order"}
        with self.db:
            self.db.execute("""INSERT INTO position_excursions(id,low,high)
                SELECT id,CASE WHEN entry<? THEN entry ELSE ? END,CASE WHEN entry>? THEN entry ELSE ? END
                FROM paper_positions WHERE symbol=? AND exit_ts IS NULL AND entry_ts<?
                ON CONFLICT(id) DO UPDATE SET
                low=CASE WHEN excluded.low<position_excursions.low THEN excluded.low ELSE position_excursions.low END,
                high=CASE WHEN excluded.high>position_excursions.high THEN excluded.high ELSE position_excursions.high END""",
                (trade.price,trade.price,trade.price,trade.price,symbol,trade.ts))
        closed=self.paper.observe(symbol,trade.ts,trade.price)
        opened=[]
        for row in self.db.execute(
            "SELECT id,strategy,ts FROM pending_signals WHERE symbol=?",(symbol,)).fetchall():
            id,strategy,ts=row[0],row[1],row[2]
            if trade.ts<=ts:
                continue
            active=self.db.execute("SELECT 1 FROM paper_positions WHERE symbol=? AND strategy=? AND exit_ts IS NULL",(symbol,strategy)).fetchone()
            if not active and trade.ts-ts<=30:
                if self.paper.enter(id,strategy,symbol,trade.ts,trade.price,self.notional):
                    opened.append(id)
            with self.db:
                self.db.execute("DELETE FROM pending_signals WHERE id=?",(id,))
        if result is None:
            result=self.research.observe(symbol,trade)
            prior=self.previous_features.get(symbol)
        f=result["features"]
        if f:
            self.previous_features[symbol]=f
        retest=bool(prior and f and prior["drawdown_from_60s_peak"]>.01 and f["drawdown_from_60s_peak"]<prior["drawdown_from_60s_peak"] and f["imbalance_15s"]<-.2)
        if result["state"]=="qualified" and f and "accelerating_price" not in result["squeeze_flags"]:
            for strategy,signal in (("aggressive",f["buy_absorption_proxy"]),("balanced",f["flow_flip"]),("conservative",retest)):
                if not signal or f["momentum_decay"]<=.002:
                    continue
                if self.db.execute("SELECT 1 FROM paper_positions WHERE symbol=? AND strategy=? AND exit_ts IS NULL",(symbol,strategy)).fetchone():
                    continue
                id=hashlib.sha256(f"{symbol}:{strategy}:{trade.ts}".encode()).hexdigest()
                with self.db:
                    cur=self.db.execute("INSERT OR IGNORE INTO pending_signals VALUES(?,?,?,?)",(id,symbol,strategy,trade.ts))
                    if cur.rowcount==1:
                        self.db.execute("INSERT INTO signal_context VALUES(?,?) ON CONFLICT(id) DO NOTHING",(id,json.dumps(result,default=str)))
        if self.buffered and not self.db.execute("SELECT symbol FROM paper_positions WHERE symbol=? AND exit_ts IS NULL UNION SELECT symbol FROM pending_signals WHERE symbol=?",(symbol,symbol)).fetchone():
            self.exposed.discard(symbol)
        self.heartbeat()
        return {"status":"processed","opened":opened,"closed":closed,"research":result}

    def heartbeat(self):
        self.health_count+=1
        if time.monotonic()-self.health_at>=5:
            with self.db:
                self.db.execute("INSERT INTO worker_health VALUES(1,?,?) ON CONFLICT(id) DO UPDATE SET last_processed=excluded.last_processed,events=worker_health.events+excluded.events",(time.time(),self.health_count))
            self.health_count=0
            self.health_at=time.monotonic()
