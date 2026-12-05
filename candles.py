"""Historical OHLCV storage, deliberately separate from individual trades."""
import csv
import math
from storage import connect

class Candles:
    def __init__(self,path):
        self.db=connect(path)
        self.db.execute("""CREATE TABLE IF NOT EXISTS historical_candles(
          symbol TEXT NOT NULL, frame INTEGER NOT NULL, ts REAL NOT NULL,
          open REAL NOT NULL, high REAL NOT NULL, low REAL NOT NULL,
          close REAL NOT NULL, volume REAL NOT NULL,
          PRIMARY KEY(symbol,frame,ts))""")
        self.db.execute("CREATE TABLE IF NOT EXISTS candle_progress(symbol TEXT NOT NULL,frame INTEGER NOT NULL,updated REAL NOT NULL,status TEXT NOT NULL,PRIMARY KEY(symbol,frame))")
        self.db.commit()

    def ingest(self,symbol,frame,rows,as_of):
        if not symbol or type(frame) is not int or frame<=0 or not math.isfinite(as_of):
            raise ValueError("Invalid candle series")
        count=0
        with self.db:
            for row in rows:
                ts,o,h,l,c,v=map(float,row)
                if not all(math.isfinite(x) for x in (ts,o,h,l,c,v)) or ts<0 or ts%frame or min(o,h,l,c)<=0 or l>min(o,c) or h<max(o,c) or v<0:
                    raise ValueError("Invalid OHLCV")
                if ts+frame>as_of: continue
                cur=self.db.execute("INSERT INTO historical_candles VALUES(?,?,?,?,?,?,?,?) ON CONFLICT(symbol,frame,ts) DO NOTHING",(symbol,frame,ts,o,h,l,c,v))
                count+=cur.rowcount
        return count

    def series(self,symbol,frame,start,end):
        return self.db.execute("SELECT * FROM historical_candles WHERE symbol=? AND frame=? AND ts>=? AND ts+frame<=? ORDER BY ts",(symbol,frame,start,end))

    def gaps(self,symbol,frame,start,end,limit=20):
        rows=self.db.execute("""SELECT ts,prior FROM (SELECT ts,lag(ts) OVER (ORDER BY ts) AS prior
          FROM historical_candles WHERE symbol=? AND frame=? AND ts>=? AND ts<?) t
          WHERE ts-prior>? ORDER BY ts DESC LIMIT ?""",(symbol,frame,start,end,frame,limit)).fetchall()
        return [(r['prior']+frame,r['ts']) for r in rows]

    def coverage(self):
        rows=[dict(r) for r in self.db.execute("SELECT symbol,frame,min(ts) AS first_ts,max(ts) AS last_ts,count(*) AS bars FROM historical_candles GROUP BY symbol,frame ORDER BY symbol,frame")]
        for r in rows:
            expected=int((r['last_ts']-r['first_ts'])/r['frame'])+1
            r.update(missing_within_bounds=max(0,expected-r['bars']),coverage_fraction=r['bars']/expected)
        return rows

    def close(self):
        self.db.close()

def import_csv(path,symbol,frame,filename,as_of):
    store=Candles(path)
    try:
        with open(filename,newline="",encoding="utf-8") as f:
            return store.ingest(symbol,frame,([r[k] for k in ("ts","open","high","low","close","volume")] for r in csv.DictReader(f)),as_of)
    finally:
        store.close()
