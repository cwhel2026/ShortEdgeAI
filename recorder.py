"""Local research recorder. One writer per database; no live execution."""
import sqlite3
from reversal import Trade, ReversalRadar
from pump import PumpRadar

class Recorder:
    def __init__(self, path):
        self.db = sqlite3.connect(path)
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.execute("""CREATE TABLE IF NOT EXISTS trades (
            symbol TEXT NOT NULL, trade_id TEXT NOT NULL,
            ts REAL NOT NULL, price REAL NOT NULL, size REAL NOT NULL,
            aggressor TEXT NOT NULL, PRIMARY KEY(symbol, trade_id))""")
        self.db.execute("CREATE INDEX IF NOT EXISTS trade_time ON trades(symbol, ts)")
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
        last_ts = None
        for ts, price, size, side in self.db.execute(
            "SELECT ts,price,size,aggressor FROM trades WHERE symbol=? ORDER BY ts,rowid", (symbol,)):
            trade = Trade(ts, price, size, side)
            # Pump detector requires strictly increasing timestamps.
            # Equal-time trades still feed the order-flow model.
            pumps = pump.observe(symbol, ts, price) if ts != last_ts else []
            last_ts = ts
            yield {"trade": trade, "pumps": pumps, "features": reversal.observe(symbol, trade)}

    def close(self):
        self.db.close()
