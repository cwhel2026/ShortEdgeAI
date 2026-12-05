"""Storage compatibility for the existing single-writer research engine."""
import sqlite3
import re

class Postgres:
    def __init__(self,url):
        import psycopg
        from psycopg.rows import dict_row
        self.conn=psycopg.connect(url,autocommit=True,row_factory=dict_row)
        self.transactions=[]
    def execute(self,sql,params=()):
        sql=re.sub(r"\bREAL\b","DOUBLE PRECISION",sql)
        sql=sql.replace("?", "%s").replace("ORDER BY ts,rowid","ORDER BY ts,trade_id")
        if "INSERT OR IGNORE INTO" in sql:
            sql=sql.replace("INSERT OR IGNORE INTO","INSERT INTO")+" ON CONFLICT DO NOTHING"
        if sql.lstrip().upper().startswith('CREATE '):
            # PostgreSQL IF NOT EXISTS alone does not serialize concurrent catalog creation.
            with self.conn.transaction():
                self.conn.execute('SELECT pg_advisory_xact_lock(734820192)')
                return Cursor(self.conn.execute(sql,params))
        return Cursor(self.conn.execute(sql,params))
    def executescript(self,sql):
        for statement in sql.split(";"):
            if statement.strip():
                self.execute(statement)
    def __enter__(self):
        transaction = self.conn.transaction()
        transaction.__enter__()
        self.transactions.append(transaction)
        return self
    def __exit__(self,t,v,b):
        return self.transactions.pop().__exit__(t,v,b)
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

class SQLite(sqlite3.Connection):
    """Nested contexts use savepoints; inner writes cannot commit an outer unit."""
    def __enter__(self):
        depth=getattr(self,'depth',0)
        if depth==0:
            # Serialize writers early, avoiding deferred read->write upgrade races.
            if not self.in_transaction: self.execute('BEGIN IMMEDIATE')
        else: self.execute('SAVEPOINT nested_'+str(depth))
        self.depth=depth+1
        return self
    def __exit__(self,t,v,b):
        self.depth-=1
        if self.depth:
            name='nested_'+str(self.depth)
            if t: self.execute('ROLLBACK TO SAVEPOINT '+name)
            self.execute('RELEASE SAVEPOINT '+name)
        else:
            self.rollback() if t else self.commit()
        return False

def connect(path):
    if str(path).startswith(("postgresql://","postgres://")):
        return Postgres(str(path))
    db=sqlite3.connect(path,timeout=30,factory=SQLite)
    db.row_factory=sqlite3.Row
    db.execute("PRAGMA journal_mode=WAL")
    db.execute("PRAGMA foreign_keys=ON")
    return db


def trade_pages(db, start, end, batch_size=5000):
    """Keyset pagination bounds driver memory and releases read transactions per page."""
    cursor = None
    while True:
        if cursor is None:
            rows = db.execute("SELECT * FROM trades WHERE ts>=? AND ts<? ORDER BY ts,symbol,trade_id LIMIT ?", (start,end,batch_size)).fetchall()
        else:
            rows = db.execute("SELECT * FROM trades WHERE ts>=? AND ts<? AND (ts,symbol,trade_id)>(?,?,?) ORDER BY ts,symbol,trade_id LIMIT ?", (start,end,*cursor,batch_size)).fetchall()
        if not rows:
            return
        yield from rows
        last = rows[-1]
        cursor = (last['ts'],last['symbol'],last['trade_id'])
