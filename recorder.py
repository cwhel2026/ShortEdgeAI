"""Local research recorder. One writer per database; no live execution."""
from storage import connect
from reversal import Trade, ReversalRadar
from pump import PumpRadar

class Recorder:
    def __init__(self, path):
        self.db = connect(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS trades (
            symbol TEXT NOT NULL, trade_id TEXT NOT NULL,
            ts REAL NOT NULL, price REAL NOT NULL, size REAL NOT NULL,
            aggressor TEXT NOT NULL, PRIMARY KEY(symbol, trade_id))""")
        self.db.execute("CREATE INDEX IF NOT EXISTS trade_time ON trades(symbol, ts)")
        self.db.execute("CREATE INDEX IF NOT EXISTS trade_global_time ON trades(ts,symbol,trade_id)")
        self.db.commit()

    def append(self, symbol, trade_id, trade):
        if not symbol or not trade_id:
            raise ValueError("Missing identity")
        from math import isfinite
        if not all(isfinite(v) for v in (trade.ts, trade.price, trade.size)) or trade.price <= 0 or trade.size <= 0 or trade.aggressor not in ("buy", "sell"):
            raise ValueError("Invalid trade")
        with self.db:
            cur = self.db.execute("INSERT OR IGNORE INTO trades VALUES (?,?,?,?,?,?)",
                (symbol, trade_id, trade.ts, trade.price, trade.size, trade.aggressor))
        return cur.rowcount == 1

    def replay(self, symbol):
        pump, reversal = PumpRadar(), ReversalRadar()
        for row in self.db.execute(
            "SELECT ts,price,size,aggressor FROM trades WHERE symbol=? ORDER BY ts,rowid", (symbol,)):
            ts,price,size,side=(row[i] for i in range(4))
            trade = Trade(ts, price, size, side)
            pumps = pump.observe(symbol, ts, price)
            yield {"trade": trade, "pumps": pumps, "features": reversal.observe(symbol, trade)}

    def close(self):
        self.db.close()

    def import_batch(self, rows):
        from math import isfinite
        count=0
        values=[]
        for symbol,trade_id,trade in rows:
            if not symbol or not trade_id or not all(isfinite(v) for v in (trade.ts,trade.price,trade.size)) or trade.price<=0 or trade.size<=0 or trade.aggressor not in ("buy","sell"):
                raise ValueError("Invalid historical trade")
            values.append((symbol,trade_id,trade.ts,trade.price,trade.size,trade.aggressor))
        with self.db:
            for start in range(0,len(values),100):
                chunk=values[start:start+100]
                placeholders=",".join(["(?,?,?,?,?,?)"]*len(chunk))
                cur=self.db.execute("INSERT INTO trades VALUES "+placeholders+" ON CONFLICT(symbol,trade_id) DO NOTHING",tuple(v for row in chunk for v in row))
                count+=cur.rowcount
        return count
