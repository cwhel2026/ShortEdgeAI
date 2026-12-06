"""Live onboarding foundation. No order submission capability."""
import hashlib
import os
import secrets
import time
from storage import connect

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
        CREATE TABLE IF NOT EXISTS live_verifications(telegram_id TEXT PRIMARY KEY, credential_ts REAL NOT NULL, checked_ts REAL NOT NULL, outcome TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS live_paused(telegram_id TEXT PRIMARY KEY);
        """)
        self.db.commit()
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
        return {"enrolled":self.member(owner),"credentials_saved":bool(self.db.execute("SELECT 1 FROM live_credentials WHERE telegram_id=?",(str(owner),)).fetchone()),"exchange_verified":verified,"verification_checked_at":row["checked_ts"] if row else None,"verification_outcome":row["outcome"] if row else "not_checked","execution_enabled":False}
    def disconnect(self,owner):
        with self.db:
            self.db.execute("DELETE FROM live_credentials WHERE telegram_id=?",(str(owner),))
            self.db.execute("DELETE FROM live_preferences WHERE telegram_id=?",(str(owner),))
            self.db.execute("INSERT INTO live_paused VALUES(?) ON CONFLICT DO NOTHING",(str(owner),))
            self.db.execute("DELETE FROM live_tokens WHERE owner_id=? AND purpose='connect'",(str(owner),))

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
        nonce=secrets.token_hex(8)
        ts=str(int(time.time()*1000))
        signature=digest(digest(nonce+ts+keys["key"]+"marginCoinUSDT")+keys["secret"])
        with httpx.Client(timeout=10,follow_redirects=False,trust_env=False) as client:
            response=client.get("https://fapi.bitunix.com/api/v1/futures/account",params={"marginCoin":"USDT"},headers={"api-key":keys["key"],"nonce":nonce,"timestamp":ts,"sign":signature,"Content-Type":"application/json"})
            response.raise_for_status()
            payload=response.json()
        if str(payload.get("code"))!="0": raise ValueError("Exchange rejected connection")
        data=payload["data"]
        if isinstance(data,list): data=next(x for x in data if x.get("marginCoin")=="USDT")
        available=Decimal(str(data["available"]))
        if not available.is_finite() or available<0: raise ValueError("Invalid balance")
        return {"available_usdt":str(available),"verified_at":time.time(),"execution_enabled":False}

    def configure(self,owner,strategy,capital,risk,leverage,positions,loss):
        import math,json
        if not self.member(owner): raise ValueError("Not enrolled")
        if type(leverage) is not int or type(positions) is not int: raise ValueError("Leverage and positions must be integers")
        if not all(math.isfinite(x) for x in (capital,risk,loss)) or not (0<capital<=100000 and 0<risk<=5 and 0<loss<=10 and 1<=leverage<=10 and 1<=positions<=5): raise ValueError("Invalid risk settings")
        row=self.db.execute("SELECT initial_balance FROM research_accounts WHERE id=?",(strategy,)).fetchone()
        if not row or row["initial_balance"]!=1000: raise ValueError("Unknown strategy")
        if self.db.execute("SELECT 1 FROM research_retired WHERE id=? UNION SELECT 1 FROM research_paused WHERE id=?",(strategy,strategy)).fetchone():
            raise ValueError("Strategy is paused or retired")
        settings={"capital":capital,"risk_pct":risk,"leverage":leverage,"max_positions":positions,"daily_loss_pct":loss,"execution_enabled":False}
        with self.db:
            self.db.execute("INSERT INTO live_preferences VALUES(?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET strategy_id=excluded.strategy_id,settings=excluded.settings",(str(owner),strategy,json.dumps(settings)))
        return settings

    def preferences(self,owner):
        import json
        row=self.db.execute("SELECT strategy_id,settings FROM live_preferences WHERE telegram_id=?",(str(owner),)).fetchone()
        paused=bool(self.db.execute("SELECT 1 FROM live_paused WHERE telegram_id=?",(str(owner),)).fetchone())
        return {"strategy_id":row["strategy_id"] if row else None,"settings":json.loads(row["settings"]) if row else None,"paused":paused,"execution_enabled":False}

    def pause(self,owner,paused=True):
        if not self.member(owner): raise ValueError("Not enrolled")
        with self.db:
            if paused: self.db.execute("INSERT INTO live_paused VALUES(?) ON CONFLICT DO NOTHING",(str(owner),))
            else: self.db.execute("DELETE FROM live_paused WHERE telegram_id=?",(str(owner),))
