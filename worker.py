"""Single-writer paper research worker. No live order execution."""
import hashlib
import time
from research import ResearchEngine
from paper_engine import PaperEngine

class Worker:
    def __init__(self,path,notional=100):
        self.paper=PaperEngine(path)
        self.research=ResearchEngine()
        self.notional=notional
        self.db=self.paper.account.db
        self.db.execute("""CREATE TABLE IF NOT EXISTS pending_signals(
          id TEXT PRIMARY KEY, symbol TEXT NOT NULL, strategy TEXT NOT NULL,
          ts REAL NOT NULL, UNIQUE(symbol,strategy))""")
        self.db.execute('CREATE TABLE IF NOT EXISTS worker_health (id INTEGER PRIMARY KEY, last_processed REAL NOT NULL, events INTEGER NOT NULL)')
        self.db.commit()

    def observe(self,symbol,trade):
        previous=self.db.execute("SELECT ts FROM paper_marks WHERE symbol=?",(symbol,)).fetchone()
        if previous and trade.ts<previous[0]:
            return {"status":"out_of_order"}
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
        result=self.research.observe(symbol,trade)
        f=result["features"]
        if result["state"]=="qualified" and f and "accelerating_price" not in result["squeeze_flags"]:
            for strategy,signal in (("aggressive",f["buy_absorption_proxy"]),("balanced",f["flow_flip"])):
                if not signal or f["momentum_decay"]<=.002:
                    continue
                if self.db.execute("SELECT 1 FROM paper_positions WHERE symbol=? AND strategy=? AND exit_ts IS NULL",(symbol,strategy)).fetchone():
                    continue
                id=hashlib.sha256(f"{symbol}:{strategy}:{trade.ts}".encode()).hexdigest()
                with self.db:
                    self.db.execute("INSERT OR IGNORE INTO pending_signals VALUES(?,?,?,?)",(id,symbol,strategy,trade.ts))
        with self.db:
            self.db.execute("INSERT INTO worker_health VALUES(1,?,1) ON CONFLICT(id) DO UPDATE SET last_processed=excluded.last_processed,events=worker_health.events+1",(time.time(),))
        return {"status":"processed","opened":opened,"closed":closed,"research":result}
