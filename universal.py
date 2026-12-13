"""Single-writer research accounts. No exchange order execution."""
import math
import os
import time
from storage import connect

def simulated_liquidation_price(entry,side,leverage=10,maintenance=.005):
    # Simplified isolated-margin model, not exchange liquidation rules.
    if not 0<=maintenance<1/leverage: raise ValueError("Invalid maintenance assumption")
    return entry*(1-1/leverage)/(1-maintenance) if side=="long" else entry*(1+1/leverage)/(1+maintenance)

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
        CREATE TABLE IF NOT EXISTS research_paused(id TEXT PRIMARY KEY);
        CREATE TABLE IF NOT EXISTS research_retired(id TEXT PRIMARY KEY, retired_ts REAL NOT NULL, reason TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS research_position_risk(id TEXT PRIMARY KEY, planned_risk REAL NOT NULL, initial_stop REAL NOT NULL, margin REAL NOT NULL, leverage REAL NOT NULL);
        CREATE UNIQUE INDEX IF NOT EXISTS research_one_open
          ON research_positions(account_id,symbol) WHERE exit_ts IS NULL;
        """)
        from price_integrity import ensure_schema
        ensure_schema(self.db)
        from research_reverse import DDL
        self.db.execute(DDL)
        self.db.commit()
        from research_stats_incremental import ensure_schema as ensure_stats
        from research_evolution import ensure_pending_schema,ensure_schema as ensure_profiles
        ensure_stats(self.db)
        ensure_profiles(self.db)
        ensure_pending_schema(self.db)
        from research_exit_ownership import ensure_schema as ensure_exit_fence
        ensure_exit_fence(self.db)
        self._rejection_log={}
        self.last_entry_rejection=None

    def _log_rejection(self,account,reason,interval=60):
        self.last_entry_rejection=reason
        now=time.monotonic()
        key=(account,reason)
        previous=self._rejection_log.get(key)
        if previous is None or now-previous>=interval:
            self._rejection_log[key]=now
            __import__("logging").getLogger(__name__).info("ENTRY REJECTED | strategy=%s reason=%s",account[:12],reason)

    def account(self,id,balance=1000,max_exposure=1000):
        if not all(math.isfinite(x) for x in (balance,max_exposure)) or not 0<max_exposure<=balance:
            raise ValueError("Invalid account")
        with self.db:
            self.db.execute("INSERT INTO research_accounts VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING",(id,balance,balance,max_exposure))

    def open(self,id,account,symbol,side,ts,price,qty,fee,stop,target,expires,execution=None,price_evidence=None):
        self.last_entry_rejection=None
        from factory import validate_execution
        config=validate_execution(execution or {})
        leverage=config.get("leverage",10)
        if side not in ("long","short") or not all(math.isfinite(x) for x in (ts,price,qty,fee,stop,target,expires)):
            raise ValueError("Invalid fill")
        if not (qty>0 and fee>=0 and expires>ts and (0<stop<price<target if side=="long" else 0<target<price<stop)):
            raise ValueError("Invalid risk")
        from research_account_guard import lock_strategy_account_for_entry, release_strategy_account_lock
        from research_account_limits import account_risk_snapshot
        with self.db:
            entry_lock = lock_strategy_account_for_entry(self.db, account)
            try:
                self.db.execute("UPDATE research_accounts SET balance=balance WHERE id=?",(account,))
                a=self.db.execute("SELECT * FROM research_accounts WHERE id=?",(account,)).fetchone()
                if a is None:
                    raise ValueError("Unknown account")
                if self.db.execute("SELECT 1 FROM research_retired WHERE id=?",(account,)).fetchone():
                    self._log_rejection(account,"retired_account")
                    return False
                if self.db.execute("SELECT 1 FROM research_paused WHERE id=?",(account,)).fetchone():
                    self._log_rejection(account,"paused_account")
                    return False
                snap=account_risk_snapshot(self.db, account, ts, leverage=config.get("leverage",10))
                if snap is None:
                    self._log_rejection(account,"missing_account_snapshot")
                    return False
                daily_limit=config.get("daily_max",6)
                if daily_limit and snap["daily_trades"]>=daily_limit:
                    self._log_rejection(account,"daily_limit")
                    return False
                daily_loss_cap=config.get("daily_loss_pct")
                if daily_loss_cap is not None:
                    cap_usd=snap["initial_balance"]*float(daily_loss_cap)/100
                    if snap["daily_loss"]>=cap_usd:
                        self._log_rejection(account,"daily_loss_limit")
                        return False
                used,count=snap["open_notional"],snap["open_positions"]
                if count>=config.get("max_positions",max(1,int(os.environ.get("MAX_OPEN_POSITIONS","3")))):
                    self._log_rejection(account,"position_limit")
                    return False
                raw=symbol.split(":",1)[-1].replace("_","")
                aliases=(raw,"BITUNIX:"+raw,"BINANCE:"+raw,"MEXC:"+raw)
                if self.db.execute("SELECT 1 FROM research_positions WHERE account_id=? AND symbol IN (?,?,?,?) AND exit_ts IS NULL",(account,*aliases)).fetchone():
                    self._log_rejection(account,"symbol_position_open")
                    return False
                hold=expires-ts
                cooldown=config.get("cooldown",60 if hold<=300 else 900 if hold<=14400 else 3600)
                day_start=math.floor(ts/86400)*86400
                if config.get("one_per_day") and self.db.execute("SELECT 1 FROM research_positions WHERE account_id=? AND symbol IN (?,?,?,?) AND entry_ts>=? AND entry_ts<?",(account,*aliases,day_start,day_start+86400)).fetchone():
                    self._log_rejection(account,"symbol_daily_limit")
                    return False
                last=self.db.execute("SELECT max(exit_ts) FROM research_positions WHERE account_id=? AND symbol IN (?,?,?,?)",(account,*aliases)).fetchone()[0]
                if last is not None and ts-last<cooldown:
                    self._log_rejection(account,"cooldown")
                    return False
                # Legacy accounts are preserved but cannot take new entries.
                if a["initial_balance"]!=1000 or a["balance"]<=0:
                    self._log_rejection(account,"ineligible_balance")
                    return False
                sign=1 if side=="long" else -1
                stop_fill=stop*(1-sign*.0005)
                risk_per_unit=abs(price-stop_fill)+.0006*(price+stop_fill)
                if abs(price-stop_fill)/price>=.9/leverage:
                    self._log_rejection(account,"liquidation_distance")
                    return False
                qty=config.get("risk_pct",.05)*a["balance"]/risk_per_unit
                from native_paper import is_native
                native=is_native(self.db,account)
                if native and (not symbol.startswith("BITUNIX:") or not price_evidence or not price_evidence.get("native_policy")):
                    self._log_rejection(account,"native_paper_only")
                    return False
                if price_evidence and price_evidence.get("native_policy"):
                    if not native:
                        self._log_rejection(account,"native_account_required")
                        return False
                    import time
                    guard=self.db.execute("UPDATE native_paper_intents SET status=status WHERE id=? AND account_id=? AND execution_symbol=? AND status='pending' AND expires_ts>=?",(id,account,symbol,time.time()))
                    if guard.rowcount!=1:
                        self._log_rejection(account,"native_intent_invalid_or_expired")
                        return False
                    from native_paper import size_guard
                    qty=size_guard(price_evidence.get("native_contract"),price_evidence.get("book"),side,qty,price,stop,leverage,symbol,ts,price_evidence["price"],on_reject=lambda reason:self._log_rejection(account,reason))
                    if qty is None:
                        return False
                fee=qty*price*.0006
                margin_needed=(used+price*qty)/leverage
                if margin_needed>a["max_exposure"] or margin_needed+fee>a["balance"]:
                    self._log_rejection(account,"margin_limit")
                    return False
                cur=self.db.execute("""INSERT INTO research_positions
                  (id,account_id,symbol,side,entry_ts,entry,qty,entry_fee,stop,target,expires)
                  VALUES(?,?,?,?,?,?,?,?,?,?,?) ON CONFLICT DO NOTHING""",
                  (id,account,symbol,side,ts,price,qty,fee,stop,target,expires))
                if cur.rowcount!=1:
                    self._log_rejection(account,"duplicate_fill")
                    return False
                from price_integrity import record
                if price_evidence is not None:
                    from research_liquidity import assess
                    price_evidence={**price_evidence,"liquidity":assess(price_evidence.get("book"),symbol,price_evidence["ts"],side,"entry",qty,price,price_evidence.get("limit_entry",False))}
                record(self.db,id,"entry",price_evidence,price)
                self.db.execute("INSERT INTO research_position_risk VALUES(?,?,?,?,?)",(id,qty*risk_per_unit,stop,price*qty/leverage,leverage))
                self.db.execute("UPDATE research_accounts SET balance=balance-? WHERE id=?",(fee,account))
                if native:
                    self.db.execute("UPDATE native_paper_intents SET status='filled' WHERE id=?",(id,))
                    self.db.execute("DELETE FROM dynamic_pending WHERE id=?",(id,))
                return True
            finally:
                release_strategy_account_lock(entry_lock)

    def close(self,id,ts,price,fee,funding,reason,price_evidence=None,expected_position=None):
        if not all(math.isfinite(x) for x in (ts,price,fee,funding)) or price<=0 or fee<0 or not reason:
            raise ValueError("Invalid exit")
        with self.db:
            from research_exit_ownership import lock_position,research_authorized
            p=lock_position(self.db,id)
            if p is None or p["exit_ts"] is not None or ts<p["entry_ts"]:
                return False
            if not research_authorized(self.db,id):
                return False
            if expected_position is not None and any(p[k]!=expected_position[k] for k in ("stop","target","expires","entry_ts","side","symbol")):
                return False
            return self._close_locked(p,ts,price,fee,funding,reason,price_evidence)

    def _close_locked(self,p,ts,price,fee,funding,reason,price_evidence):
        """Caller must own position row lock, transaction and execution fence."""
        id=p["id"]
        gross=(price-p["entry"])*p["qty"]*(1 if p["side"]=="long" else -1)
        net=gross-p["entry_fee"]-fee-funding
        cur=self.db.execute("""UPDATE research_positions SET exit_ts=?,exit_price=?,exit_fee=?,funding=?,realized=?,reason=?
          WHERE id=? AND exit_ts IS NULL AND stop=? AND target=? AND expires=?""",(ts,price,fee,funding,net,reason,id,p["stop"],p["target"],p["expires"]))
        if cur.rowcount!=1:
            return False
        self.db.execute("UPDATE research_accounts SET balance=balance+? WHERE id=?",(gross-fee-funding,p["account_id"]))
        from price_integrity import record
        if price_evidence is not None:
            from research_liquidity import assess
            price_evidence={**price_evidence,"liquidity":assess(price_evidence.get("book"),p["symbol"],price_evidence["ts"],p["side"],"exit",p["qty"],price)}
        record(self.db,id,"exit",price_evidence,price)
        from research_stats_incremental import record_close
        from research_evolution import enqueue_profile
        record_close(self.db,p["account_id"],net,now=ts,initialize=False)
        enqueue_profile(self.db,p["account_id"])
        return True
