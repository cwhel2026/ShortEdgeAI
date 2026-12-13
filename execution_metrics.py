"""Execution worker runtime metrics for dashboards (no credentials)."""
import json
import time

DDL = """CREATE TABLE IF NOT EXISTS execution_runtime_metrics(
  id INTEGER PRIMARY KEY CHECK(id=1),
  collected_at REAL NOT NULL,
  payload TEXT NOT NULL
)"""


def ensure_schema(db):
    db.execute(DDL)
    db.commit()


def write_metrics(db, payload, now=None, initialize=True):
    if initialize:ensure_schema(db)
    now = now or time.time()
    body = json.dumps(payload, sort_keys=True, allow_nan=False)
    with db:
        db.execute(
            """INSERT INTO execution_runtime_metrics VALUES(1,?,?)
               ON CONFLICT(id) DO UPDATE SET collected_at=excluded.collected_at,payload=excluded.payload""",
            (now, body),
        )


def read_metrics(db):
    # Dashboard reads do not require DDL against a hot production table.
    from db_indexes import _table_exists
    if not _table_exists(db,"execution_runtime_metrics"):return None
    row = db.execute(
        "SELECT collected_at,payload FROM execution_runtime_metrics WHERE id=1"
    ).fetchone()
    if not row:
        return None
    data = json.loads(row[1])
    return {"collected_at": row[0], **data}

class LatencyWindow:
    """Bounded, deterministic recent-sample latency telemetry; milliseconds."""
    def __init__(self,limit=4096):
        from collections import deque
        self.limit=limit
        self.samples={}
        self.counts={}
        self.invalid={}
        self.deque=deque
    def observe(self,name,value):
        import math
        if not isinstance(value,(int,float)) or not math.isfinite(value) or value<0:
            self.invalid[name]=self.invalid.get(name,0)+1
            return
        self.counts[name]=self.counts.get(name,0)+1
        self.samples.setdefault(name,self.deque(maxlen=self.limit)).append(value)
    def snapshot(self):
        import math
        result={}
        for name in sorted(set(self.counts)|set(self.invalid)):
            values=sorted(self.samples.get(name,()))
            item={"count":self.counts.get(name,0),"sampled":len(values),"invalid":self.invalid.get(name,0)}
            if values:
                for key,q in (("p50_ms",.5),("p95_ms",.95),("p99_ms",.99),("max_ms",1.)):
                    item[key]=round(values[max(0,math.ceil(len(values)*q)-1)],3)
            result[name]=item
        return result
    def clear(self):
        self.samples.clear();self.counts.clear();self.invalid.clear()

def group_backlog(bus,stream,group):
    """Redis consumer group unread lag differs from retained stream length."""
    try:
        for row in bus.xinfo_groups(stream):
            name=row.get("name")
            if isinstance(name,bytes):name=name.decode()
            if name==group:
                lag=row.get("lag")
                return int(lag) if lag is not None and int(lag)>=0 else None
    except Exception:
        pass
    return None

def write_shard_metrics(bus,worker_id,payload,now=None):
    """Per-shard snapshot avoids the legacy singleton DB metric collision."""
    now=time.time() if now is None else now
    bus.setex("shortedge:execution_metrics:shard:"+str(worker_id),180,
              json.dumps({"collected_at":now,**payload},sort_keys=True,allow_nan=False))

def read_shard_metrics(bus,worker_count,now=None):
    now=time.time() if now is None else now
    keys=["shortedge:execution_metrics:shard:"+str(i) for i in range(worker_count)]
    rows=bus.mget(keys)
    healthy=[];missing=[]
    for i,raw in enumerate(rows):
        try:
            item=json.loads(raw)
            shard=item["worker_shard"]
            if shard["worker_id"]!=i or shard["worker_count"]!=worker_count or not 0<=now-item["collected_at"]<=180:
                raise ValueError("Stale or mismatched shard")
            healthy.append(item)
        except (ValueError,TypeError,KeyError):
            missing.append(i)
    return {"workers":healthy,"missing":missing,"expected":worker_count,"complete":not missing,
            "throughput_eps":round(sum(x.get("throughput_eps",0) for x in healthy),2)}


def transport_timings(window,row,event_id,received_at):
    """Split clock-based transport measurements; missing/invalid clocks stay unknown."""
    try:
        ts=float(row["ts"])
        published=int(event_id.split("-",1)[0])/1000
        window.observe("redis_to_reader",(received_at-published)*1000)
        if row.get("collector_received_ts") is not None and row.get("recovered")!="1":
            collector=float(row["collector_received_ts"])
            window.observe("exchange_to_collector",(collector-ts)*1000)
            window.observe("collector_to_redis",(published-collector)*1000)
    except (KeyError,TypeError,ValueError,OverflowError,AttributeError):
        return


def redis_clock_calibration(before,server_time,after):
    """Estimate local minus Redis clock offset with a conservative RTT bound."""
    import math
    if not all(math.isfinite(x) for x in (before,server_time,after)) or not 0<=after-before<=.5:
        return None
    return {"offset_s":(before+after)/2-server_time,"uncertainty_s":(after-before)/2+.001,
            "sampled_at":after}

def observe_calibrated_reader(window,event_id,received_at,calibration):
    """Keep raw negative durations invalid; report an interval, not a clamped estimate."""
    if not calibration or not 0<=received_at-calibration["sampled_at"]<=30:return
    try:
        published=int(event_id.split("-",1)[0])/1000
        estimate=received_at-published-calibration["offset_s"]
        uncertainty=calibration["uncertainty_s"]
        if estimate+uncertainty<0:
            window.observe("redis_to_reader_calibrated_upper",None)
            return
        window.observe("redis_to_reader_calibrated_upper",(estimate+uncertainty)*1000)
        if estimate>=uncertainty:
            window.observe("redis_to_reader_calibrated_estimate",estimate*1000)
        else:
            window.observe("redis_to_reader_calibrated_estimate",None)
    except (KeyError,TypeError,ValueError,AttributeError,OverflowError):return
