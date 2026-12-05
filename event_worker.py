"""Single execution consumer; do not run alongside direct execution."""
import os
import time
import logging
import json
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
    from storage import connect
    guard=connect(path)
    if not guard.execute("SELECT pg_try_advisory_lock(734820191)").fetchone()[0]:
        log.warning("Another execution worker holds the database lock; waiting")
        guard.execute("SELECT pg_advisory_lock(734820191)")
    bus=redis.Redis.from_url(os.environ["REDIS_URL"],decode_responses=True)
    try: bus.xgroup_create(STREAM,GROUP,id="0",mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e): raise
    recorder=Recorder(path)
    worker=Worker(path,buffered=True)
    dynamic=DynamicWorker(path,buffered=True)
    from operations import initialize,heartbeat
    initialize(path)
    features=Features()
    dynamic.db.executescript("""
    CREATE TABLE IF NOT EXISTS execution_checkpoint(id INTEGER PRIMARY KEY,event_id TEXT NOT NULL);
    CREATE TABLE IF NOT EXISTS feature_checkpoints(symbol TEXT PRIMARY KEY,state TEXT NOT NULL);
    """)
    dynamic.db.commit()
    for state in dynamic.db.execute('SELECT * FROM feature_checkpoints'):
        features.restore_symbol(state['symbol'],json.loads(state['state']))
    checkpoint=dynamic.db.execute('SELECT event_id FROM execution_checkpoint WHERE id=1').fetchone()
    committed=tuple(map(int,checkpoint[0].split('-'))) if checkpoint else (-1,-1)
    legacy_enabled=os.environ.get("LEGACY_SCANNER_ENABLED","false").lower()=="true"
    legacy_exposed=set()
    refresh_at=0
    log.info("Legacy scanner enabled=%s; existing positions and pending signals remain monitored",legacy_enabled)
    count=0
    timings=dict(record=0.,execute=0.,checkpoint=0.,redis=0.)
    last=time.monotonic()
    log.info("Redis execution worker started; single replica required")
    try:
        while True:
            pending=bus.xreadgroup(GROUP,"primary",{STREAM:"0"},count=250)
            rows=pending[0][1] if pending else []
            if not rows:
                incoming=bus.xreadgroup(GROUP,"primary",{STREAM:">"},count=250,block=1000)
                rows=incoming[0][1] if incoming else []
            if rows:
                batch=[(event_id,data["symbol"],data["id"],Trade(float(data["ts"]),float(data["price"]),float(data["size"]),data["aggressor"])) for event_id,data in rows]
                started=time.monotonic()
                recorder.import_batch((symbol,trade_id,trade) for _,symbol,trade_id,trade in batch)
                timings["record"]+=time.monotonic()-started
                started=time.monotonic()
                dynamic.refresh_catalog()
                if time.monotonic()>=refresh_at:
                    legacy_exposed={r[0] for r in worker.db.execute("SELECT symbol FROM paper_positions WHERE exit_ts IS NULL UNION SELECT symbol FROM pending_signals")}
                    refresh_at=time.monotonic()+5
                # Legacy paper ledger remains separately idempotent; dynamic execution,
                # feature state and stream checkpoint commit as one database transaction.
                for event_id,symbol,trade_id,trade in batch:
                    if legacy_enabled or symbol in legacy_exposed: worker.observe(symbol,trade)
                    else: worker.heartbeat()
                with dynamic.db:
                    changed=set()
                    newest=committed
                    for event_id,symbol,trade_id,trade in batch:
                        event_key=tuple(map(int,event_id.split('-')))
                        if event_key<=committed: continue
                        values=features.observe(symbol,trade)
                        dynamic.observe(symbol,trade.ts,trade.price,values,trade.size,allow_entries=0<=time.time()-trade.ts<=30)
                        changed.add(symbol)
                        newest=max(newest,event_key)
                        count+=1
                    dynamic.flush_prices()
                    for symbol in changed:
                        dynamic.db.execute('INSERT INTO feature_checkpoints VALUES(?,?) ON CONFLICT(symbol) DO UPDATE SET state=excluded.state',(symbol,json.dumps(features.dump_symbol(symbol),allow_nan=False)))
                    if newest>committed:
                        checkpoint_id='-'.join(map(str,newest))
                        dynamic.db.execute('INSERT INTO execution_checkpoint VALUES(1,?) ON CONFLICT(id) DO UPDATE SET event_id=excluded.event_id',(checkpoint_id,))
                committed=newest
                timings["execute"]+=time.monotonic()-started
                started=time.monotonic()
                worker.flush()
                dynamic.flush_prices()
                timings["checkpoint"]+=time.monotonic()-started
                started=time.monotonic()
                ids=[event_id for event_id,_,_,_ in batch]
                with bus.pipeline(transaction=True) as pipe:
                    pipe.xack(STREAM,GROUP,*ids)
                    pipe.xdel(STREAM,*ids)
                    pipe.execute()
                timings["redis"]+=time.monotonic()-started
            if time.monotonic()-last>=60:
                log.info("EXECUTION | processed=%d | queue=%d | active_scanners=%d",count,bus.xlen(STREAM),len(dynamic.catalog))
                oldest=bus.xrange(STREAM,count=1)
                lag=max(0,time.time()-float(oldest[0][1]["ts"])) if oldest else 0
                heartbeat(path,'execution',{'rate_per_second':count/max(1,time.monotonic()-last),'queue_depth':bus.xlen(STREAM),'oldest_event_age_seconds':lag})
                log.info("PERFORMANCE | rate=%.1f/s | oldest_event_age=%.1fs | stage_seconds=%s",count/(time.monotonic()-last),lag,{k:round(v,2) for k,v in timings.items()})
                count=0
                timings=dict.fromkeys(timings,0.)
                last=time.monotonic()
    finally:
        recorder.close()
        worker.paper.account.db.close()
        dynamic.db.close()
        bus.close()
        guard.close()
if __name__=="__main__":
    main()
