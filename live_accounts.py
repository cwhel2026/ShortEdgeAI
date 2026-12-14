"""Live onboarding foundation. No order submission capability."""
import hashlib
import os
import secrets
import time
from storage import connect
from live_activation import (
    activation_status,
    activate_user,
    clear_user,
    ensure_schema as ensure_activation_schema,
    live_trading_enabled,
    platform_global_enabled,
    revoke_user,
    set_platform_global,
    verify_phrase,
)
from live_execution_profile import execution_profile, format_profile_summary, format_readiness_telegram
from live_readiness_collector import collect_and_persist, load_report

def digest(token):
    return hashlib.sha256(token.encode()).hexdigest()

class LiveAccounts:
    def __init__(self,path):
        self.db=connect(path)
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS live_users(telegram_id TEXT PRIMARY KEY, created_ts REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS live_tokens(token_hash TEXT PRIMARY KEY, purpose TEXT NOT NULL, owner_id TEXT NOT NULL, expires REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS live_credentials(telegram_id TEXT PRIMARY KEY, ciphertext TEXT NOT NULL, updated_ts REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS live_preferences(telegram_id TEXT PRIMARY KEY, strategy_id TEXT NOT NULL, settings TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS live_strategy_preferences(
          telegram_id TEXT NOT NULL,
          strategy_id TEXT NOT NULL,
          settings TEXT NOT NULL,
          created_ts REAL NOT NULL,
          updated_ts REAL NOT NULL,
          PRIMARY KEY(telegram_id, strategy_id)
        );
        CREATE TABLE IF NOT EXISTS live_verifications(telegram_id TEXT PRIMARY KEY, credential_ts REAL NOT NULL, checked_ts REAL NOT NULL, outcome TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS live_paused(telegram_id TEXT PRIMARY KEY);
        """)
        ensure_activation_schema(self.db)
        # Preserve existing single-strategy bindings while moving to a normalized
        # per-account, per-strategy table.  The legacy row remains the current
        # strategy for older callers.
        self.db.execute("""INSERT INTO live_strategy_preferences(telegram_id,strategy_id,settings,created_ts,updated_ts)
          SELECT telegram_id,strategy_id,settings,?,? FROM live_preferences
          WHERE NOT EXISTS (SELECT 1 FROM live_strategy_preferences p
                            WHERE p.telegram_id=live_preferences.telegram_id
                              AND p.strategy_id=live_preferences.strategy_id)""", (time.time(), time.time()))
        self.db.commit()

    def _execution_enabled(self, owner):
        return live_trading_enabled(self.db, owner)
    def close(self):
        self.db.close()
    def issue(self,owner,purpose,ttl=300):
        if purpose not in ("invite","connect"): raise ValueError("Invalid purpose")
        if purpose=="connect" and not self.member(owner): raise ValueError("Not enrolled")
        token=secrets.token_urlsafe(32)
        with self.db:
            self.db.execute("DELETE FROM live_tokens WHERE expires<?",(time.time(),))
            self.db.execute("INSERT INTO live_tokens VALUES(?,?,?,?)",(digest(token),purpose,str(owner),time.time()+ttl))
        return token
    def member(self,owner):
        return bool(self.db.execute("SELECT 1 FROM live_users WHERE telegram_id=?",(str(owner),)).fetchone())
    def enroll(self,owner,token):
        with self.db:
            row=self.db.execute("DELETE FROM live_tokens WHERE token_hash=? AND purpose=? AND expires>? RETURNING owner_id",(digest(token),"invite",time.time())).fetchone()
            if not row: raise ValueError("Invalid or expired invitation")
            self.db.execute("INSERT INTO live_users VALUES(?,?) ON CONFLICT DO NOTHING",(str(owner),time.time()))
    def save(self,token,key,secret):
        from cryptography.fernet import Fernet
        if not 8<=len(key)<=512 or not 8<=len(secret)<=512: raise ValueError("Invalid credential length")
        import json
        cipher=Fernet(os.environ["LIVE_CREDENTIAL_KEY"]).encrypt(json.dumps({"key":key,"secret":secret}).encode()).decode()
        with self.db:
            row=self.db.execute("DELETE FROM live_tokens WHERE token_hash=? AND purpose=? AND expires>? RETURNING owner_id",(digest(token),"connect",time.time())).fetchone()
            if not row or not self.member(row["owner_id"]): raise ValueError("Invalid or expired connection")
            self.db.execute("INSERT INTO live_credentials VALUES(?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET ciphertext=excluded.ciphertext,updated_ts=excluded.updated_ts",(row["owner_id"],cipher,time.time()))
    def status(self,owner):
        row=self.db.execute("SELECT v.checked_ts,v.outcome FROM live_verifications v JOIN live_credentials c ON c.telegram_id=v.telegram_id AND c.updated_ts=v.credential_ts WHERE v.telegram_id=?",(str(owner),)).fetchone()
        verified=bool(row and row["outcome"]=="verified" and 0<=time.time()-row["checked_ts"]<900)
        return {"enrolled":self.member(owner),"credentials_saved":bool(self.db.execute("SELECT 1 FROM live_credentials WHERE telegram_id=?",(str(owner),)).fetchone()),"exchange_verified":verified,"verification_checked_at":row["checked_ts"] if row else None,"verification_outcome":row["outcome"] if row else "not_checked",**activation_status(self.db,owner)}
    def disconnect(self,owner):
        with self.db:
            self.db.execute("DELETE FROM live_credentials WHERE telegram_id=?",(str(owner),))
            self.db.execute("DELETE FROM live_preferences WHERE telegram_id=?",(str(owner),))
            self.db.execute("DELETE FROM live_strategy_preferences WHERE telegram_id=?",(str(owner),))
            self.db.execute("INSERT INTO live_paused VALUES(?) ON CONFLICT DO NOTHING",(str(owner),))
            self.db.execute("DELETE FROM live_tokens WHERE owner_id=? AND purpose='connect'",(str(owner),))
            clear_user(self.db,owner)

    def balance(self,owner):
        row=self.db.execute("SELECT updated_ts FROM live_credentials WHERE telegram_id=?",(str(owner),)).fetchone()
        if not row: raise ValueError("No credentials")
        try:
            result=self._balance(owner)
        except Exception:
            self._record_verification(owner,row["updated_ts"],"failed")
            raise ValueError("Bitunix verification failed; check credentials, permissions and IP restrictions") from None
        self._record_verification(owner,row["updated_ts"],"verified")
        return result

    def _record_verification(self,owner,credential_ts,outcome):
        with self.db:
            self.db.execute("INSERT INTO live_verifications VALUES(?,?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET credential_ts=excluded.credential_ts,checked_ts=excluded.checked_ts,outcome=excluded.outcome",(str(owner),credential_ts,time.time(),outcome))

    def _balance(self,owner):
        import json,httpx
        from cryptography.fernet import Fernet
        from decimal import Decimal
        row=self.db.execute("SELECT ciphertext FROM live_credentials WHERE telegram_id=?",(str(owner),)).fetchone()
        if not row: raise ValueError("No credentials")
        keys=json.loads(Fernet(os.environ["LIVE_CREDENTIAL_KEY"]).decrypt(row["ciphertext"].encode()))
        from live_exchange_sign import auth_headers
        nonce=secrets.token_hex(8)
        ts=str(int(time.time()*1000))
        params={"marginCoin":"USDT"}
        with httpx.Client(timeout=10,follow_redirects=False,trust_env=False) as client:
            response=client.get("https://fapi.bitunix.com/api/v1/futures/account",params=params,
                headers=auth_headers(keys["key"],keys["secret"],query_params=params,nonce=nonce,timestamp=ts))
            response.raise_for_status()
            payload=response.json()
        if str(payload.get("code"))!="0": raise ValueError("Exchange rejected connection")
        data=payload["data"]
        if isinstance(data,list): data=next(x for x in data if x.get("marginCoin")=="USDT")
        available=Decimal(str(data["available"]))
        if not available.is_finite() or available<0: raise ValueError("Invalid balance")
        return {"available_usdt":str(available),"verified_at":time.time(),"execution_enabled":self._execution_enabled(owner)}

    def connection_test(self, owner):
        """Run a non-mutating live-route test against Bitunix.

        This deliberately performs no order placement. It verifies the saved
        credentials through the authenticated account endpoint and reports the
        same worker gates that must be green before an order can be submitted.
        """
        if not self.member(owner):
            raise ValueError("Not enrolled")
        result = self.balance(owner)
        from live_exchange_poller import load_snapshot
        snap = load_snapshot(self.db, owner)
        profile = execution_profile(self.db, owner)
        age = None
        reconciled = False
        protected = False
        pending_unknown = None
        if snap:
            age = max(0.0, time.time() - float(snap.get("polled_at") or time.time()))
            state = snap.get("state") or {}
            reconciled = bool(state.get("reconciled"))
            protected = bool(state.get("protection_verified"))
            pending_unknown = state.get("pending_unknown")
        return {
            "available_usdt": result["available_usdt"],
            "credentials_verified": True,
            "snapshot_present": bool(snap),
            "snapshot_age_seconds": age,
            "reconciled": reconciled,
            "protection_verified": protected,
            "pending_unknown": pending_unknown,
            "worker_should_execute": bool(profile.get("worker_should_execute")),
            "execution_enabled": bool(profile.get("live_trading_enabled")),
            "orders_submitted": False,
        }

    def configure(self,owner,strategy,capital,risk,leverage,positions,loss,sizing_mode="risk_based",sizing_value=None):
        return self.configure_many(owner,[strategy],capital,risk,leverage,positions,loss,sizing_mode,sizing_value)[0]

    def configure_many(self,owner,strategies,capital,risk,leverage,positions,loss,sizing_mode="risk_based",sizing_value=None,*,existing_only=False,new_only=False):
        """Validate the entire selection before writing; serialize writes per owner."""
        import math,json
        if not self.member(owner): raise ValueError("Not enrolled")
        if type(leverage) is not int or type(positions) is not int: raise ValueError("Leverage and positions must be integers")
        if not all(math.isfinite(x) for x in (capital,risk,loss)) or not (0<capital<=100000 and 0<risk<=5 and 0<loss<=10 and 1<=leverage<=20 and 1<=positions<=5): raise ValueError("Invalid risk settings")
        if sizing_mode not in ("risk_based", "fixed_usdt", "account_pct"):
            raise ValueError("Invalid sizing mode")
        if sizing_mode=="fixed_usdt" and (sizing_value is None or not math.isfinite(float(sizing_value)) or not 0<float(sizing_value)<=100000):
            raise ValueError("Invalid fixed size")
        if sizing_mode=="account_pct" and (sizing_value is None or not math.isfinite(float(sizing_value)) or not 0<float(sizing_value)<=100):
            raise ValueError("Invalid account percentage")
        from live_binding_identity import identities
        owner=str(owner)
        strategies=list(dict.fromkeys(strategies))
        if not strategies:
            raise ValueError("Select at least one strategy")
        settings={"capital":capital,"risk_pct":risk,"leverage":leverage,"max_positions":positions,"daily_loss_pct":loss,
                  "sizing_mode":sizing_mode,"sizing_value":None if sizing_value is None else float(sizing_value),"execution_enabled":False}
        now=time.time()
        with self.db:
            # A row write serializes concurrent configuration for the same owner
            # on PostgreSQL and obtains a write lock on SQLite.
            self.db.execute("UPDATE live_users SET created_ts=created_ts WHERE telegram_id=?",(owner,))
            existing={row["strategy_id"] for row in self.strategy_preferences(owner)}
            if existing_only and not set(strategies)<=existing:
                raise ValueError("Existing assignment no longer available")
            if new_only and set(strategies)&existing:
                raise ValueError("Strategy already assigned; use the individual editor")
            keys=identities(self.db,existing|set(strategies))
            seen={keys[sid] for sid in existing if sid in keys}
            for strategy in strategies:
                from native_paper import is_native
                if is_native(self.db,strategy):raise ValueError("Bitunix native pilot is paper only")
                row=self.db.execute("SELECT initial_balance FROM research_accounts WHERE id=?",(strategy,)).fetchone()
                if not row or row["initial_balance"]!=1000: raise ValueError("Unknown strategy")
                if self.db.execute("SELECT 1 FROM research_retired WHERE id=? UNION SELECT 1 FROM research_paused WHERE id=?",(strategy,strategy)).fetchone():
                    raise ValueError("Strategy is paused or retired")
                if strategy not in existing and strategy in keys:
                    key=keys[strategy]
                    if key in seen:
                        raise ValueError("An equivalent strategy is already assigned or selected")
                    seen.add(key)
            for strategy in strategies:
                self.db.execute("""INSERT INTO live_strategy_preferences VALUES(?,?,?,?,?)
                  ON CONFLICT(telegram_id,strategy_id) DO UPDATE SET settings=excluded.settings,updated_ts=excluded.updated_ts""",
                  (owner,strategy,json.dumps(settings),now,now))
                self.db.execute("INSERT INTO live_preferences VALUES(?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET strategy_id=excluded.strategy_id,settings=excluded.settings",(owner,strategy,json.dumps(settings)))
        return [{"settings":settings,"strategy_id":strategy,"live_execution_intent":strategy,"execution_enabled":self._execution_enabled(owner),"note":"Configuration does not change activation; exchange safeguards remain required."} for strategy in strategies]

    def strategy_preferences(self, owner):
        import json
        rows=self.db.execute("SELECT strategy_id,settings,created_ts,updated_ts FROM live_strategy_preferences WHERE telegram_id=? ORDER BY created_ts,strategy_id",(str(owner),)).fetchall()
        if not rows:
            row=self.db.execute("SELECT strategy_id,settings FROM live_preferences WHERE telegram_id=?",(str(owner),)).fetchone()
            rows=[row] if row else []
        return [{"strategy_id":r["strategy_id"],"settings":json.loads(r["settings"]),"created_ts":r["created_ts"] if "created_ts" in r.keys() else None,"updated_ts":r["updated_ts"] if "updated_ts" in r.keys() else None} for r in rows]

    def remove_bindings(self,owner,expected):
        """Remove only the confirmed live assignments, after verifying a flat account.
        Preserve credentials, paper accounts, shadow records and the order journal.
        Disarm the account atomically; a new explicit activation is required.
        """
        import json
        from assistant_queries import _exists
        from live_execution_worker import ADVISORY_LOCK
        from live_exchange_poller import load_snapshot,is_fresh
        from live_reconciliation import parse_position_quantity
        owner=str(owner)
        if not self.member(owner): raise ValueError("Not enrolled")
        expected=dict(expected)
        if not expected: raise ValueError("No assignments selected")
        with self.db:
            if hasattr(self.db,"conn"):
                if not self.db.execute("SELECT pg_try_advisory_xact_lock(?) AS acquired",(ADVISORY_LOCK,)).fetchone()["acquired"]:
                    raise ValueError("Live worker is busy. No assignments changed; retry.")
            self.db.execute("UPDATE live_users SET created_ts=created_ts WHERE telegram_id=?",(owner,))
            bindings={r["strategy_id"]:r for r in self.strategy_preferences(owner)}
            if any(sid not in bindings or bindings[sid]["updated_ts"]!=stamp for sid,stamp in expected.items()):
                raise ValueError("Assignments changed. Open My live strategies again.")
            if _exists(self.db,"order_intents") and self.db.execute(
                "SELECT 1 FROM order_intents WHERE owner=? AND state IN ('reserved','unknown','submitted','partial','open') LIMIT 1",(owner,)).fetchone():
                raise ValueError("Unresolved live orders. Reconcile them on Bitunix before removing assignments.")
            if self.db.execute("SELECT 1 FROM live_credentials WHERE telegram_id=?",(owner,)).fetchone():
                snap=load_snapshot(self.db,owner) if _exists(self.db,"live_exchange_snapshots") else None
                if not snap or not is_fresh(snap["state"],time.time()):
                    raise ValueError("Fresh Bitunix snapshot required. Check Exchange status and retry.")
                state=snap["state"];raw=snap.get("raw") or {}
                positions=raw.get("positions");orders=raw.get("orders")
                if (state.get("reconciled") is not True or state.get("pending_unknown") is not False
                    or state.get("positions")!=0 or not isinstance(positions,list)
                    or not isinstance(orders,list) or orders
                    or any(status=="unknown" or qty!=0 for qty,status in map(parse_position_quantity,positions))):
                    raise ValueError("Bitunix must be flat and reconciled with no pending orders. No orders were cancelled.")
            self.db.execute("UPDATE live_activation SET execution_enabled=0,live_activation_at=NULL WHERE telegram_id=?",(owner,))
            self.db.execute("INSERT INTO live_paused VALUES(?) ON CONFLICT DO NOTHING",(owner,))
            for sid in expected:
                self.db.execute("DELETE FROM live_strategy_preferences WHERE telegram_id=? AND strategy_id=?",(owner,sid))
            # Delete the compatibility row before rebuilding it: otherwise the
            # next LiveAccounts construction can resurrect a removed strategy.
            self.db.execute("DELETE FROM live_preferences WHERE telegram_id=?",(owner,))
            remaining=self.db.execute("SELECT strategy_id,settings FROM live_strategy_preferences WHERE telegram_id=? ORDER BY created_ts DESC,strategy_id DESC LIMIT 1",(owner,)).fetchone()
            if remaining:
                self.db.execute("INSERT INTO live_preferences VALUES(?,?,?)",(owner,remaining["strategy_id"],remaining["settings"]))
            if _exists(self.db,"live_risk_dialogs"):
                self.db.execute("DELETE FROM live_risk_dialogs WHERE telegram_id=?",(owner,))
        return len(expected)

    def preferences(self,owner):
        import json
        bindings=self.strategy_preferences(owner)
        row=bindings[-1] if bindings else None
        paused=bool(self.db.execute("SELECT 1 FROM live_paused WHERE telegram_id=?",(str(owner),)).fetchone())
        strategy_id=row["strategy_id"] if row else None
        return {"strategy_id":strategy_id,"strategy_ids":[x["strategy_id"] for x in bindings],"strategies":bindings,"live_execution_intent":strategy_id,"settings":row["settings"] if row else None,"paused":paused,"execution_enabled":self._execution_enabled(owner),"execution_profile":execution_profile(self.db,owner)}

    def readiness_collect(self,owner,now=None):
        if not self.member(owner): raise ValueError("Not enrolled")
        report,evidence=collect_and_persist(self.db,owner,now=now)
        return report

    def readiness_latest(self,owner):
        if not self.member(owner): raise ValueError("Not enrolled")
        # Readiness is live operational evidence, not a static dashboard
        # result. Recollect on every review so a newly healthy exchange poller
        # or worker journal is reflected immediately. Keep the last report as
        # a diagnostic fallback if the database is temporarily unavailable.
        try:
            return self.readiness_collect(owner)
        except Exception:
            saved=load_report(self.db,owner)
            if saved: return saved["report"]
            raise

    def readiness_text(self,owner):
        report=self.readiness_latest(owner)
        return format_readiness_telegram(report,execution_profile(self.db,owner))

    def live_fills_text(self, owner):
        from live_execution_worker import format_live_fills_telegram

        if not self._execution_enabled(owner):
            raise ValueError("Live trading not enabled")
        return format_live_fills_telegram(self.db, owner)

    def exchange_status_text(self,owner):
        from live_exchange_poller import load_snapshot
        snap=load_snapshot(self.db,owner)
        if not snap:
            return "📈 EXCHANGE STATUS\nNo Bitunix snapshot yet. Run the exchange poller (LIVE_EXCHANGE_POLLER_ENABLED).\nThis is not shadow data."
        state=snap["state"]
        raw = snap.get("raw") or {}
        pending_n = len(raw.get("orders") or [])
        return ("\n".join([
            "📈 EXCHANGE STATUS (Bitunix poll — exchange-confirmed)",
            f"Available USDT: {state.get('available','?')}",
            f"Open positions: {state.get('positions',0)}",
            f"Exchange pending orders: {pending_n}",
            f"Journal unresolved intents: {state.get('journal_unresolved', '?')}",
            f"Unexplained pending (orphan): {state.get('orphan_pending_orders', '?')}",
            f"Reconciled: {state.get('reconciled')} | Protection verified: {state.get('protection_verified')}",
            f"Pending unknown flag: {state.get('pending_unknown')}",
            f"Snapshot age (s): {round(time.time()-snap['polled_at'],1)}",
            "👻 Shadow signals (/mytrades) are hypothetical — this view is exchange polling only.",
        ]))

    def profile_summary(self,owner):
        return format_profile_summary(execution_profile(self.db,owner))

    def confirm_activation(self,owner,phrase=None,*,button_confirm=False,now=None):
        if not self.member(owner): raise ValueError("Not enrolled")
        if not button_confirm and not verify_phrase(phrase or ""): raise ValueError("Invalid activation phrase")
        # Readiness is mandatory for a new activation. The independent
        # platform gate cannot be changed by a per-account confirmation.
        status=activation_status(self.db,owner)
        if status["execution_enabled"]:
            return status
        report,_=collect_and_persist(self.db,owner,now=now)
        if not report["preflight_ready"]:
            raise ValueError("Readiness incomplete: "+", ".join(report["missing"]))
        activate_user(self.db,owner,now=now)
        return activation_status(self.db,owner)

    def revoke_activation(self,owner):
        if not self.member(owner): raise ValueError("Not enrolled")
        revoke_user(self.db,owner)
        return activation_status(self.db,owner)

    def set_global_execution(self,enabled,phrase=None,*,now=None):
        from live_activation import env_global_armed, platform_global_enabled
        if not verify_phrase(phrase or ""): raise ValueError("Invalid activation phrase")
        set_platform_global(self.db,enabled,now=now)
        return {"global_enabled":platform_global_enabled(self.db),"env_global_armed":env_global_armed()}

    def emergency_disarm(self,owner):
        """Stop new automation without deleting credentials or touching exchange orders.
        Serialize with the execution worker so success means its prior cycle ended.
        This is not an exchange flatten or cancellation procedure.
        """
        from live_execution_worker import ADVISORY_LOCK
        owner=str(owner)
        if not self.member(owner): raise ValueError("Not enrolled")
        with self.db:
            if hasattr(self.db,"conn"):
                if not self.db.execute("SELECT pg_try_advisory_xact_lock(?) AS acquired",(ADVISORY_LOCK,)).fetchone()["acquired"]:
                    raise ValueError("Live worker busy; stop unconfirmed. Check Bitunix directly and retry.")
            self.db.execute("UPDATE live_users SET created_ts=created_ts WHERE telegram_id=?",(owner,))
            self.db.execute("UPDATE live_activation SET execution_enabled=0,live_activation_at=NULL WHERE telegram_id=?",(owner,))
            self.db.execute("INSERT INTO live_paused VALUES(?) ON CONFLICT DO NOTHING",(owner,))
        return {"new_entries_disarmed":True,"exchange_orders_changed":False}

    def pause(self,owner,paused=True):
        if not self.member(owner): raise ValueError("Not enrolled")
        with self.db:
            if paused: self.db.execute("INSERT INTO live_paused VALUES(?) ON CONFLICT DO NOTHING",(str(owner),))
            else: self.db.execute("DELETE FROM live_paused WHERE telegram_id=?",(str(owner),))
