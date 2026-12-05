"""Import actual historical trades, not synthetic ticks reconstructed from candles."""
import argparse
import csv
from recorder import Recorder
from reversal import Trade

def ingest(path,filename):
    recorder=Recorder(path)
    count=0
    batch=[]
    try:
        with open(filename,newline="",encoding="utf-8") as file:
            for row in csv.DictReader(file):
                batch.append((row["symbol"],row["trade_id"],Trade(float(row["ts"]),float(row["price"]),float(row["size"]),row["aggressor"].lower())))
                if len(batch)>=1000:
                    count+=recorder.import_batch(batch)
                    batch=[]
            if batch: count+=recorder.import_batch(batch)
        return count
    finally:
        recorder.close()

if __name__=="__main__":
    p=argparse.ArgumentParser()
    p.add_argument("database")
    p.add_argument("csv")
    a=p.parse_args()
    print({"imported":ingest(a.database,a.csv)})
