"""Order journal primitives. No network calls or real execution."""
from storage import connect, Postgres
import time
from live_execution_guard import client_order_id

class OrderJournal:
    def __init__(self,path):
        self.db=connect(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS order_intents(
            client_id TEXT PRIMARY KEY, owner TEXT NOT NULL, signal TEXT NOT NULL,
            leg TEXT NOT NULL, state TEXT NOT NULL, exchange_id TEXT,
            updated REAL NOT NULL, UNIQUE(owner,signal,leg))""")
        self.db.commit()
    def reserve(self,owner,signal,leg):
        cid=client_order_id(owner,signal,leg)
        with self.db:
            if isinstance(self.db,Postgres):
                self.db.execute("SELECT pg_advisory_xact_lock(hashtext(?))",("live-order:"+str(owner),))
            else:
                self.db.execute("BEGIN IMMEDIATE")
            if self.db.execute(
                "SELECT 1 FROM order_intents WHERE owner=? AND state IN ('reserved','unknown','submitted','partial','open')",
                (str(owner),),
            ).fetchone():
                raise ValueError("Unresolved order blocks new intent")
            cur=self.db.execute("INSERT INTO order_intents VALUES(?,?,?,?,?,?,?) ON CONFLICT DO NOTHING",
                (cid,str(owner),str(signal),leg,"reserved",None,time.time()))
            if cur.rowcount!=1: raise ValueError("Duplicate intent")
        return cid
    def transition(self,cid,expected,new,exchange_id=None):
        allowed={
            "reserved": {"unknown", "submitted"},
            "unknown": {"submitted", "filled", "cancelled", "rejected", "open", "partial"},
            "submitted": {"unknown", "filled", "cancelled", "rejected", "open", "partial"},
            "open": {"partial", "filled", "cancelled"},
            "partial": {"partial", "filled", "cancelled"},
        }
        if new not in allowed.get(expected,set()): raise ValueError("Invalid transition")
        if new in ("submitted","filled") and not exchange_id: raise ValueError("Exchange ID required")
        with self.db:
            cur=self.db.execute("UPDATE order_intents SET state=?,exchange_id=COALESCE(?,exchange_id),updated=? WHERE client_id=? AND state=?",
                (new,exchange_id,time.time(),cid,expected))
            if cur.rowcount!=1: raise ValueError("Concurrent or missing transition")
    def unresolved(self,owner):
        return self.db.execute(
            "SELECT client_id,state,exchange_id FROM order_intents WHERE owner=? AND state IN ('reserved','unknown','submitted','partial','open')",
            (str(owner),),
        ).fetchall()
    def close(self):
        self.db.close()
