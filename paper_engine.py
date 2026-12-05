"""Research-only position lifecycle. Funding is not yet modelled."""
import math
from paper_view import PaperAccount

class PaperEngine:
    def __init__(self,path,fee_bps=6,slippage_bps=5,max_hold=3600):
        if not (0<=fee_bps<10000 and 0<=slippage_bps<10000 and max_hold>0):
            raise ValueError("Invalid simulation settings")
        self.account=PaperAccount(path)
        self.fee=fee_bps/10000
        self.slip=slippage_bps/10000
        self.max_hold=max_hold

    def enter(self,signal_id,strategy,symbol,ts,price,notional,stop_pct=.03,target_pct=.06):
        fill=price*(1-self.slip)
        qty=notional/fill
        return self.account.open(signal_id,strategy,symbol,ts,fill,qty,
            notional*self.fee,fill*(1+stop_pct),fill*(1-target_pct))

    def observe(self,symbol,ts,price):
        if not math.isfinite(ts) or not math.isfinite(price) or price<=0:
            raise ValueError("Invalid market observation")
        previous=self.account.db.execute("SELECT ts FROM paper_marks WHERE symbol=?",(symbol,)).fetchone()
        if previous and ts<previous[0]:
            return []
        self.account.mark(symbol,ts,price)
        closed=[]
        for p in self.account.positions():
            if p["symbol"]!=symbol or p["exit_ts"] is not None or ts<=p["entry_ts"]:
                continue
            reason=("stop" if price>=p["stop"] else "target" if price<=p["target"]
                    else "timeout" if ts-p["entry_ts"]>=self.max_hold else None)
            if reason:
                fill=price*(1+self.slip)
                if self.account.close(p["id"],ts,fill,fill*p["qty"]*self.fee,0,reason):
                    closed.append(p["id"])
        return closed
