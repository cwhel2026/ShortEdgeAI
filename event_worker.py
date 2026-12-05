"""Single execution consumer; do not run alongside direct execution."""
import os
import time
import logging
import redis
from recorder import Recorder
from reversal import Trade
from worker import Worker
from dynamic import DynamicWorker
from features import Features

STREAM="shortedge:trades"
GROUP="execution"
def main():
    logging.basicConfig(level=logging.INFO)
    log=logging.getLogger(__name__)
    path=os.environ["DATABASE_URL"]
    bus=redis.Redis.from_url(os.environ["REDIS_URL"],decode_responses=True)
    try: bus.xgroup_create(STREAM,GROUP,id="0",mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e): raise
    recorder=Recorder(path)
    worker=Worker(path)
    dynamic=DynamicWorker(path)
    features=Features()
    count=0
    last=time.monotonic()
    log.info("Redis execution worker started; single replica required")
    try:
        while True:
            pending=bus.xreadgroup(GROUP,"primary",{STREAM:"0"},count=100)
            rows=pending[0][1] if pending else []
            if not rows:
                incoming=bus.xreadgroup(GROUP,"primary",{STREAM:">"},count=100,block=1000)
                rows=incoming[0][1] if incoming else []
            for event_id,data in rows:
                trade=Trade(float(data["ts"]),float(data["price"]),float(data["size"]),data["aggressor"])
                symbol=data["symbol"]
                recorder.append(symbol,data["id"],trade)
                worker.observe(symbol,trade)
                dynamic.observe(symbol,trade.ts,trade.price,features.observe(symbol,trade))
                bus.xack(STREAM,GROUP,event_id)
                bus.xdel(STREAM,event_id)
                count+=1
            if time.monotonic()-last>=60:
                log.info("EXECUTION | processed=%d | queue=%d",count,bus.xlen(STREAM))
                count=0
                last=time.monotonic()
    finally:
        recorder.close()
        worker.paper.account.db.close()
        dynamic.db.close()
        bus.close()
if __name__=="__main__":
    main()
