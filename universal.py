"""Single-writer research accounts. No exchange order execution."""
import math
from storage import connect

class UniversalLedger:
    def __init__(self,path):
        self.db=connect(path)
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS research_accounts(
          id TEXT PRIMARY KEY, initial_balance REAL NOT NULL, balance REAL NOT NULL,
          max_exposure REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS research_positions(
          id TEXT PRIMARY KEY, account_id TEXT NOT NULL REFERENCES research_accounts(id),
          symbol TEXT NOT NULL, side TEXT NOT NULL CHECK(side IN ('long','short')),
          entry_ts REAL NOT NULL, entry REAL NOT NULL, qty REAL NOT NULL,
          entry_fee REAL NOT NULL, stop REAL NOT NULL, target REAL NOT NULL,
          expires REAL NOT NULL, exit_ts REAL, exit_price REAL, exit_fee REAL,
          funding REAL, realized REAL, reason TEXT);
        CREATE UNIQUE INDEX IF NOT EXISTS research_one_open
          ON research_positions(account_id,symbol) WHERE exit_ts IS NULL;
        """)
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS research_exits(
          id TEXT PRIMARY KEY,position_id TEXT NOT NULL REFERENCES research_positions(id),
          ts REAL NOT NULL,qty REAL NOT NULL,price REAL NOT NULL,entry_fee REAL NOT NULL,
          exit_fee REAL NOT NULL,funding REAL NOT NULL,realized REAL NOT NULL,reason TEXT NOT NULL);
        CREATE INDEX IF NOT EXISTS research_exit_position ON research_exits(position_id,ts);
        CREATE TABLE IF NOT EXISTS position_management(id TEXT PRIMARY KEY,definition TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS account_risk(id TEXT PRIMARY KEY,max_positions INTEGER NOT NULL,
          cooldown REAL NOT NULL,risk_fraction REAL NOT NULL,max_drawdown REAL NOT NULL);
        """)
        self.db.commit()

    def account(self,id,balance=10000,max_exposure=2000):
        if not all(math.isfinite(x) for x in (balance,max_exposure)) or not 0<max_exposure<=balance:
            raise ValueError("Invalid account")
        with self.db:
            self.db.execute("INSERT INTO research_accounts VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING",(id,balance,balance,max_exposure))

    def open(self,id,account,symbol,side,ts,price,qty,fee,stop,target,expires):
        if side not in ("long","short") or not all(math.isfinite(x) for x in (ts,price,qty,fee,stop,target,expires)):
            raise ValueError("Invalid fill")
        if not (qty>0 and fee>=0 and expires>ts and (0<stop<price<target if side=="long" else 0<target<price<stop)):
            raise ValueError("Invalid risk")
        with self.db:
            self.db.execute("UPDATE research_accounts SET balance=balance WHERE id=?",(account,))
            a=self.db.execute("SELECT * FROM research_accounts WHERE id=?",(account,)).fetchone()
            if a is None:
                raise ValueError("Unknown account")
            used=self.db.execute("SELECT coalesce(sum(entry*qty),0) FROM research_positions WHERE account_id=? AND exit_ts IS NULL",(account,)).fetchone()[0]
            risk=self.db.execute("SELECT * FROM account_risk WHERE id=?",(account,)).fetchone()
            if risk:
                opened=self.db.execute("SELECT count(*) FROM research_positions WHERE account_id=? AND exit_ts IS NULL",(account,)).fetchone()[0]
                last=self.db.execute("SELECT max(exit_ts) FROM research_positions WHERE account_id=? AND symbol=?",(account,symbol)).fetchone()[0]
                if opened>=risk['max_positions'] or (last is not None and ts-last<risk['cooldown']): return False
                if a['balance']<=a['initial_balance']*(1-risk['max_drawdown']): return False
            if used+price*qty>min(a["max_exposure"],a["balance"]-fee):
                return False
            cur=self.db.execute("""INSERT INTO research_positions
              (id,account_id,symbol,side,entry_ts,entry,qty,entry_fee,stop,target,expires)
              VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING""",
              (id,account,symbol,side,ts,price,qty,fee,stop,target,expires))
            if cur.rowcount!=1:
                return False
            self.db.execute("UPDATE research_accounts SET balance=balance-? WHERE id=?",(fee,account))
            return True

    def configure(self,account,max_positions=20,cooldown=0,risk_fraction=0,max_drawdown=.2):
        if type(max_positions) is not int or not 1<=max_positions<=1000 or not 0<=cooldown<=86400 or not 0<=risk_fraction<=.05 or not 0<max_drawdown<1:
            raise ValueError('Invalid risk settings')
        with self.db:
            self.db.execute("INSERT INTO account_risk VALUES(?,?,?,?,?) ON CONFLICT(id) DO UPDATE SET max_positions=excluded.max_positions,cooldown=excluded.cooldown,risk_fraction=excluded.risk_fraction,max_drawdown=excluded.max_drawdown",(account,max_positions,cooldown,risk_fraction,max_drawdown))

    def close(self,id,ts,price,fee,funding,reason):
        return self.exit(id, id+':final', ts, price, fee, funding, reason)

    def exit(self,id,event_id,ts,price,fee,funding,reason,quantity=None):
        if not all(math.isfinite(x) for x in (ts,price,fee,funding)) or price<=0 or fee<0 or not reason:
            raise ValueError("Invalid exit")
        with self.db:
            # Lock account first, same order as open(), then reread remaining quantity.
            identity=self.db.execute("SELECT account_id FROM research_positions WHERE id=?",(id,)).fetchone()
            if identity is None: return False
            self.db.execute("UPDATE research_accounts SET balance=balance WHERE id=?",(identity[0],))
            p=self.db.execute("SELECT * FROM research_positions WHERE id=?",(id,)).fetchone()
            if p['exit_ts'] is not None or ts<p['entry_ts']: return False
            if self.db.execute("SELECT 1 FROM research_exits WHERE id=?",(event_id,)).fetchone(): return False
            q=p['qty'] if quantity is None else quantity
            if not math.isfinite(q) or not 0<q<=p['qty']: raise ValueError('Invalid exit quantity')
            allocated=p['entry_fee']*q/p['qty']
            gross=(price-p['entry'])*q*(1 if p['side']=='long' else -1)
            net=gross-allocated-fee-funding
            self.db.execute("INSERT INTO research_exits VALUES(?,?,?,?,?,?,?,?,?,?)",(event_id,id,ts,q,price,allocated,fee,funding,net,reason))
            if q==p['qty']:
                total=self.db.execute("SELECT sum(realized) FROM research_exits WHERE position_id=?",(id,)).fetchone()[0]
                self.db.execute("UPDATE research_positions SET exit_ts=?,exit_price=?,exit_fee=?,funding=?,realized=?,reason=? WHERE id=?",(ts,price,fee,funding,total,reason,id))
            else:
                self.db.execute("UPDATE research_positions SET qty=qty-?,entry_fee=entry_fee-?,realized=coalesce(realized,0)+? WHERE id=?",(q,allocated,net,id))
            self.db.execute("UPDATE research_accounts SET balance=balance+? WHERE id=?",(gross-fee-funding,p['account_id']))
            return True
