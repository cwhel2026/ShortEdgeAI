"""Storage compatibility for the existing single-writer research engine."""
import sqlite3
import re
import time

class Postgres:
    def __init__(self,url):
        import psycopg
        from psycopg.rows import dict_row
        self.conn=psycopg.connect(url,autocommit=True,row_factory=dict_row,connect_timeout=10,keepalives=1,keepalives_idle=30,keepalives_interval=10,keepalives_count=3)
    def execute(self,sql,params=()):
        sql=re.sub(r"\bREAL\b","DOUBLE PRECISION",sql)
        sql=sql.replace("?", "%s").replace("ORDER BY ts,rowid","ORDER BY ts,trade_id")
        if "INSERT OR IGNORE INTO" in sql:
            sql=sql.replace("INSERT OR IGNORE INTO","INSERT INTO")+" ON CONFLICT DO NOTHING"
        return Cursor(self.conn.execute(sql,params))
    def executescript(self,sql):
        for statement in sql.split(";"):
            if statement.strip():
                self.execute(statement)
    def __enter__(self):
        if self.conn.info.transaction_status == 0:
            self.conn.execute("BEGIN")
        return self
    def __exit__(self,t,v,b):
        if t and self.conn.broken:
            return False
        self.conn.execute("ROLLBACK" if t else "COMMIT")
    def commit(self):
        self.conn.commit()
    def close(self):
        self.conn.close()

class Row(dict):
    def __getitem__(self,key):
        return tuple(self.values())[key] if isinstance(key,int) else super().__getitem__(key)

class Cursor:
    def __init__(self,cursor):
        self.cursor=cursor
        self.rowcount=cursor.rowcount
    def fetchone(self):
        row=self.cursor.fetchone()
        return Row(row) if row is not None else None
    def fetchall(self):
        return [Row(r) for r in self.cursor.fetchall()]
    def __iter__(self):
        return (Row(r) for r in self.cursor)

def connect(path):
    if str(path).startswith(("postgresql://","postgres://")):
        return Postgres(str(path))
    db=sqlite3.connect(path,timeout=30)
    db.row_factory=sqlite3.Row
    deadline=time.monotonic()+30
    while True:
        try:
            db.execute("PRAGMA journal_mode=WAL").fetchone()
            break
        except sqlite3.OperationalError as exc:
            if "locked" not in str(exc).lower() or time.monotonic()>=deadline:
                db.close()
                raise
            time.sleep(.05)
    return db
