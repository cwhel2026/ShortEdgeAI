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
        from db_indexes import ensure_indexes

        ensure_indexes(self.db)
        self.db.commit()

    def ingest(self,symbol,frame,rows,as_of):
        if not symbol or type(frame) is not int or frame<=0 or not math.isfinite(as_of):
            raise ValueError("Invalid candle series")
        batch=[]
        for row in rows:
            ts,o,h,l,c,v=map(float,row)
            if not all(math.isfinite(x) for x in (ts,o,h,l,c,v)) or ts<0 or ts%frame or min(o,h,l,c)<=0 or l>min(o,c) or h<max(o,c) or v<0:
                raise ValueError("Invalid OHLCV")
            if ts+frame>as_of: continue
            batch.append((symbol,frame,ts,o,h,l,c,v))
        count=0
        chunk_size=500 if hasattr(self.db,'conn') else 100
        with self.db:
            for i in range(0,len(batch),chunk_size):
                chunk=batch[i:i+chunk_size]
                sql="INSERT INTO historical_candles VALUES "+",".join(["(?,?,?,?,?,?,?,?)"]*len(chunk))+" ON CONFLICT(symbol,frame,ts) DO NOTHING"
                count+=self.db.execute(sql,tuple(v for row in chunk for v in row)).rowcount
        return count

    def series(self,symbol,frame,start,end):
        return self.db.execute("SELECT * FROM historical_candles WHERE symbol=? AND frame=? AND ts>=? AND ts<=? ORDER BY ts",(symbol,frame,start,end-frame))

    def recent_series(self,symbol,frame,as_of,limit=256):
        """Return the newest completed, validated window in chronological order.

        Coverage scans used to hydrate from first_ts through last_ts.  A stale
        tail or a gap in that range could leave the in-memory frame hydrated
        with old candles, making readiness fall to zero even when fresh rows
        existed.  Hydration must always start from the newest closed bucket.
        """
        if not symbol or type(frame) is not int or frame <= 0 or not math.isfinite(as_of):
            raise ValueError("Invalid candle query")
        end=int(as_of//frame)*frame
        rows=self.db.execute(
            "SELECT * FROM historical_candles WHERE symbol=? AND frame=? AND ts<? ORDER BY ts DESC LIMIT ?",
            (symbol,frame,end,int(limit)),
        ).fetchall()
        return list(reversed(rows))

    def coverage(self):
        return [dict(r) for r in self.db.execute("SELECT symbol,frame,min(ts) AS first_ts,max(ts) AS last_ts,count(*) AS bars FROM historical_candles GROUP BY symbol,frame ORDER BY symbol,frame")]

    def close(self):
        self.db.close()

def import_csv(path,symbol,frame,filename,as_of):
    store=Candles(path)
    try:
        with open(filename,newline="",encoding="utf-8") as f:
            return store.ingest(symbol,frame,([r[k] for k in ("ts","open","high","low","close","volume")] for r in csv.DictReader(f)),as_of)
    finally:
        store.close()
