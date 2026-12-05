"""Read-only paper account valuation from durable ledger and market marks."""
import math
from ledger import PaperLedger

class PaperAccount(PaperLedger):
    def __init__(self,path):
        super().__init__(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS paper_marks(
          symbol TEXT PRIMARY KEY, ts REAL NOT NULL, price REAL NOT NULL)""")
        self.db.commit()

    def mark(self,symbol,ts,price):
        if not symbol or not math.isfinite(ts) or not math.isfinite(price) or price<=0:
            raise ValueError("Invalid market mark")
        with self.db:
            self.db.execute("""INSERT INTO paper_marks VALUES(?,?,?)
              ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts,price=excluded.price
              WHERE excluded.ts>=paper_marks.ts""",(symbol,ts,price))

    def snapshot(self,now,stale_after=30,exit_fee_bps=6):
        if not math.isfinite(now) or stale_after<=0 or exit_fee_bps<0:
            raise ValueError("Invalid valuation settings")
        rows=[]
        with self.db:
            if not hasattr(self.db, "conn"):
                self.db.execute("BEGIN")
            summary=self.summary()
            for row in self.db.execute("""SELECT p.*,m.ts AS mark_ts,m.price AS mark
                FROM paper_positions p LEFT JOIN paper_marks m ON p.symbol=m.symbol
                WHERE p.exit_ts IS NULL ORDER BY p.entry_ts,p.id"""):
                p=dict(row)
                fresh=p["mark_ts"] is not None and p["entry_ts"]<=p["mark_ts"]<=now and now-p["mark_ts"]<=stale_after
                p["price_status"]="fresh" if fresh else "stale_or_missing"
                p["unrealized_before_funding"]=(p["entry"]-p["mark"])*p["qty"]-p["entry_fee"]-p["mark"]*p["qty"]*exit_fee_bps/10000 if fresh else None
                rows.append(p)
        complete=all(p["price_status"]=="fresh" for p in rows)
        return {**summary,"positions":rows,"valuation_complete":complete,
                "unrealized_before_funding":sum(p["unrealized_before_funding"] for p in rows) if complete else None}
