"""Persistent simulated fills; no live exchange execution."""
import sqlite3
import math

class PaperLedger:
    def __init__(self,path):
        self.db=sqlite3.connect(path,timeout=30)
        self.db.row_factory=sqlite3.Row
        self.db.execute("PRAGMA journal_mode=WAL")
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS paper_positions(
          id TEXT PRIMARY KEY, strategy TEXT NOT NULL, symbol TEXT NOT NULL,
          entry_ts REAL NOT NULL, entry REAL NOT NULL, qty REAL NOT NULL,
          entry_fee REAL NOT NULL, stop REAL NOT NULL, target REAL NOT NULL,
          exit_ts REAL, exit REAL, exit_fee REAL, funding REAL, reason TEXT,
          realized REAL);
        CREATE UNIQUE INDEX IF NOT EXISTS one_open_position
          ON paper_positions(strategy,symbol) WHERE exit_ts IS NULL;
        """)
        self.db.commit()

    def open(self,id,strategy,symbol,ts,price,qty,fee,stop,target):
        if not all(math.isfinite(x) for x in (ts,price,qty,fee,stop,target)) or not (0<target<price<stop and qty>0 and fee>=0):
            raise ValueError("Invalid simulated fill")
        with self.db:
            cur=self.db.execute("""INSERT INTO paper_positions
              (id,strategy,symbol,entry_ts,entry,qty,entry_fee,stop,target)
              VALUES (?,?,?,?,?,?,?,?,?) ON CONFLICT(id) DO NOTHING""",
              (id,strategy,symbol,ts,price,qty,fee,stop,target))
        return cur.rowcount==1

    def close(self,id,ts,price,fee,funding,reason):
        if not all(math.isfinite(x) for x in (ts,price,fee,funding)) or price<=0 or fee<0 or not reason:
            raise ValueError("Invalid simulated exit")
        with self.db:
            cur=self.db.execute("""UPDATE paper_positions SET
              exit_ts=?,exit=?,exit_fee=?,funding=?,reason=?,
              realized=(entry-?)*qty-entry_fee-?-?
              WHERE id=? AND exit_ts IS NULL AND entry_ts<=?""",
              (ts,price,fee,funding,reason,price,fee,funding,id,ts))
        return cur.rowcount==1

    def positions(self):
        return [dict(row) for row in self.db.execute("SELECT * FROM paper_positions ORDER BY entry_ts,id")]

    def summary(self):
        return dict(self.db.execute("""SELECT count(*) AS total,
          count(exit_ts) AS closed, count(*)-count(exit_ts) AS open,
          coalesce(sum(realized),0) AS realized_pnl,
          coalesce(sum(CASE WHEN realized>0 THEN 1 ELSE 0 END),0) AS wins
          FROM paper_positions""").fetchone())
