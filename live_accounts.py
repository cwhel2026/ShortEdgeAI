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
        return {"enrolled":self.member(owner),"credentials_saved":bool(self.db.execute("SELECT 1 FROM live_credentials WHERE telegram_id=?",(str(owner),)).fetchone()),"exchange_verified":False,"execution_enabled":False}
    def disconnect(self,owner):
        with self.db:
            self.db.execute("DELETE FROM live_credentials WHERE telegram_id=?",(str(owner),))
            self.db.execute("DELETE FROM live_tokens WHERE owner_id=? AND purpose='connect'",(str(owner),))
