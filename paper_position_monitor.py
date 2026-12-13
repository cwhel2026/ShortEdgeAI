"""Independent, read-only paper position monitor. No exchange orders or ledger writes.

Opt-in producers mirror the existing live ticks onto a separate bounded stream.
The original execution worker remains the sole authoritative paper ledger writer.
This service compares first observed triggers against recorded exits; it is
deliberately not an automatic failover or an alternative execution engine.
"""
import json
import logging
import math
import os
import time
from collections import defaultdict

from execution_metrics import LatencyWindow,transport_timings

STREAM = "shortedge:paper_position_shadow:v1"
MIRROR_ERRORS = STREAM + ":errors"
HEALTH = STREAM + ":health"
COMPARISONS = STREAM + ":comparisons"
COMPARISON_IDS = STREAM + ":comparison_ids"
COMPARISON_LIMIT = 1000
RESEARCH_WATERMARK_PREFIX = STREAM + ":research_watermark:"
MAXLEN = 100000
log = logging.getLogger("paper.position.shadow")


def mirror_enabled():
    return os.getenv("PAPER_POSITION_SHADOW_MIRROR", "false").lower() == "true"


# Keep the primary write authoritative. Shadow failures are counted and do
# not suppress the original stream event. One Redis round trip per event.
MIRROR_PUBLISH = """
local result=redis.call('XADD',KEYS[1],'*',unpack(ARGV))
local fields={unpack(ARGV)}
table.insert(fields,'primary_stream');table.insert(fields,KEYS[1])
table.insert(fields,'primary_event_id');table.insert(fields,result)
local shadow=redis.pcall('XADD',KEYS[2],'MAXLEN','~',100000,'*',unpack(fields))
if type(shadow)=='table' and shadow.err then
  redis.pcall('INCR',KEYS[3])
end
return result
"""


def enqueue_tick(pipe, stream, row, mirror=False):
    """Queue a primary tick plus optional independent observation in one call."""
    if mirror:
        fields = [str(item) for pair in row.items() for item in pair]
        return pipe.eval(MIRROR_PUBLISH, 3, stream, STREAM, MIRROR_ERRORS, *fields)
    return pipe.xadd(stream, row)


def trigger(position, ts, price):
    """Compatibility wrapper for the shared single-tick paper policy."""
    from paper_exit_policy import evaluate_exit
    decision=evaluate_exit(position,ts,price)
    return (decision.reason,decision.trigger) if decision else None


class PositionObserver:
    def __init__(self):
        self.positions = {}
        self.protection = {}
        self.protection_snapshot = {}
        self.by_symbol = {}
        self.first_seen = {}
        self.candidates = {}
        self.closing = {}
        self.last_ts = {}
        self.last_ids = {}
        self.counts = defaultdict(int)
        self.latency = LatencyWindow()

    def replace_positions(self, rows, now):
        """Load currently open positions. Missing rows are reconciled separately."""
        rows = {r["id"]: dict(r) for r in rows}
        disappeared = set(self.positions) - set(rows) - set(self.closing)
        for key,p in rows.items():
            if key not in self.positions:
                self.first_seen[key]=now
                self.protection[key]={"stop":p["stop"],"management":dict(p.get("management",{})),
                                      "updates":0,"state_changed":False}
            local=self.protection[key]
            old=self.positions.get(key)
            if old and (any(old.get(k)!=p.get(k) for k in ("entry_ts","entry","side","symbol","target","expires","qty","entry_fee","risk_leverage")) or
                        local["management"]!=p.get("management",{})):
                local["state_changed"]=True
            # Snapshots may lag the independent observer. Record disagreement,
            # never copy the newer ledger stop into the independent path.
            self.protection_snapshot[key]={"ledger_stop":p["stop"],"shadow_stop":local["stop"],
                 "matches":math.isclose(p["stop"],local["stop"],rel_tol=1e-12,abs_tol=0.),
                 "state_changed":local["state_changed"]}
        # Keep disappeared snapshots for a short reconciliation drain; never
        # use their newly recorded exit as a candidate trigger.
        rows.update({key:self.positions[key] for key in disappeared | set(self.closing) if key in self.positions})
        self.positions = rows
        grouped = defaultdict(list)
        for p in rows.values():
            grouped[p["symbol"]].append(p)
        self.by_symbol = dict(grouped)
        # Bound per-symbol state to the active exposure universe.
        self.last_ts = {s:t for s,t in self.last_ts.items() if s in grouped}
        self.last_ids = {s:i for s,i in self.last_ids.items() if s in grouped}
        return disappeared

    def observe(self, row, received_at, stream_id=None):
        try:
            symbol, event_id = row["symbol"], str(row["id"])
            ts, price = float(row["ts"]), float(row["price"])
            if not math.isfinite(ts) or not math.isfinite(price) or price <= 0:
                raise ValueError("invalid tick")
        except (KeyError, TypeError, ValueError, OverflowError):
            self.counts["invalid_tick"] += 1
            return []
        self.counts["ticks_read"] += 1
        if symbol not in self.by_symbol:
            return []
        if ts > received_at:
            self.counts["future_tick"] += 1
            return []
        if ts < self.last_ts.get(symbol, float("-inf")):
            self.counts["out_of_order"] += 1
            return []
        if symbol.startswith("BINANCE:"):
            try:
                current = int(event_id)
                previous = self.last_ids.get(symbol)
                if previous is not None and current <= previous:
                    self.counts["duplicate_or_old_id"] += 1
                    return []
                if previous is not None and current > previous + 1:
                    self.counts["binance_sequence_gaps"] += 1
                self.last_ids[symbol] = current
            except ValueError:
                self.counts["invalid_sequence_id"] += 1
                return []
        self.last_ts[symbol] = ts
        self.counts["exposed_ticks"] += 1
        if stream_id is not None and row.get("recovered")!="1":transport_timings(self.latency,row,stream_id,received_at)
        self.latency.observe("exposed_exchange_to_shadow_ms", (received_at-ts)*1000)
        self.latency.observe("recovered_exchange_to_shadow_ms" if row.get("recovered")=="1" else "fresh_exchange_to_shadow_ms",(received_at-ts)*1000)
        found = []
        for p in self.by_symbol[symbol]:
            key = p["id"]
            if key in self.candidates:
                continue
            # No retrospective claim before this position was first observed.
            if ts < self.first_seen[key]:
                continue
            if key in self.closing:
                closed, _ = self.closing[key]
                if closed is None or closed["exit_ts"] is None or ts>closed["exit_ts"]:
                    continue
            from paper_exit_policy import evaluate_exit,proposed_stop
            local=self.protection[key]
            if local["state_changed"]:continue
            independent={**p,"stop":local["stop"]}
            decision=evaluate_exit(independent,ts,price)
            if decision is None:
                updated=proposed_stop(independent,price,local["management"])
                if updated is not None:
                    local["stop"]=updated
                    local["updates"]+=1
                    self.counts["independent_stop_updates"]+=1
                continue
            candidate = {"id":key,"symbol":symbol,"reason":decision.reason,
                         "trigger":decision.trigger,"predicted_base_fill":decision.fill,"ts":ts,"price":price,
                         "shadow_stop":local["stop"],"shadow_stop_updates":local["updates"],
                         "event_id":event_id,"observed_at":received_at,
                         "recovered":row.get("recovered")=="1",
                         "primary_stream":row.get("primary_stream"),"primary_event_id":row.get("primary_event_id")}
            self.candidates[key] = candidate
            self.counts["candidates"] += 1
            found.append(candidate)
        return found

    def defer_reconciliation(self, closed_rows, disappeared, now, grace=2.):
        lookup={r["id"]:r for r in closed_rows}
        for key in disappeared:self.closing[key]=(lookup.get(key),now+grace)

    def drain_reconciliation(self, now):
        keys={key for key,(_,deadline) in self.closing.items() if now>=deadline}
        closed=[self.closing[key][0] for key in keys if self.closing[key][0] is not None]
        result=self.reconcile(closed,keys)
        for key in keys:
            self.closing.pop(key,None)
            self.positions.pop(key,None)
            self.protection.pop(key,None)
            self.protection_snapshot.pop(key,None)
        if keys:
            self.by_symbol={s:[p for p in ps if p["id"] not in keys] for s,ps in self.by_symbol.items()}
            self.by_symbol={s:ps for s,ps in self.by_symbol.items() if ps}
        return result

    def reconcile(self, closed_rows, disappeared):
        result = []
        lookup = {r["id"]:r for r in closed_rows}
        for key in sorted(disappeared):
            p = lookup.get(key)
            candidate = self.candidates.pop(key, None)
            first_seen = self.first_seen.pop(key, None)
            if p is None or p["exit_ts"] is None:
                status = "unresolved_disappearance"
            elif candidate is None:
                status = "no_shadow_trigger"
            elif candidate["reason"] == p["reason"] and abs(candidate["ts"]-p["exit_ts"]) < .001:
                status = "same_observation"
            else:
                status = "different_observation"
            self.counts[status] += 1
            evidence="missing"
            fill_status="unavailable"
            if p and candidate and p.get("observed_price") is not None:
                try:
                    origin=json.loads(p.get("origin") or "{}")
                    event_id=origin.get("local_event_id") or origin.get("exchange_trade_id")
                    same_price=math.isclose(candidate["price"],float(p["observed_price"]),rel_tol=1e-12,abs_tol=0.)
                    same_tick=(status=="same_observation" and same_price and candidate["symbol"]==p["source_symbol"]
                               and abs(candidate["ts"]-p["observed_ts"])<.001)
                    evidence=("exact_tick_match" if same_tick and event_id is not None and str(event_id)==candidate["event_id"]
                              else "price_time_match_id_missing" if same_tick and event_id is None
                              else "evidence_mismatch")
                    if evidence=="exact_tick_match":
                        if origin.get("native_policy") or origin.get("bar_high") is not None or origin.get("bar_low") is not None:
                            fill_status="outside_base_tick_model"
                        elif p.get("exit_price") is not None:
                            fill_status="matched" if math.isclose(candidate["predicted_base_fill"],float(p["exit_price"]),rel_tol=1e-12,abs_tol=0.) else "mismatch"
                except (ValueError,TypeError,KeyError,AttributeError):evidence="invalid_evidence"
            self.counts["evidence_"+evidence]+=1
            self.counts["base_fill_"+fill_status]+=1
            result.append({"id":key,"status":status,"evidence_status":evidence,"base_fill_status":fill_status,"candidate":candidate,
                           "ledger_fill_price":p.get("exit_price") if p else None,
                           "first_seen":first_seen,
                           "ledger_exit_ts":p["exit_ts"] if p else None,
                           "ledger_reason":p["reason"] if p else None,
                           "ledger_recorded_at":p.get("recorded_ts") if p else None})
        return result


def load_positions(db):
    rows=[]
    for r in db.execute("""SELECT p.*, r.leverage AS risk_leverage,
        COALESCE(a.definition,s.definition) AS strategy_definition
        FROM research_positions p LEFT JOIN research_position_risk r ON r.id=p.id
        LEFT JOIN strategy_registry s ON s.id=p.account_id
        LEFT JOIN dynamic_active a ON a.id=p.account_id
        WHERE p.exit_ts IS NULL"""):
        p=dict(r)
        definition=p.pop("strategy_definition")
        p["management"]=json.loads(definition).get("management",{}) if definition else {}
        rows.append(p)
    return rows


def read_closed(db, ids):
    result = []
    ids = sorted(ids)
    for i in range(0, len(ids), 200):
        chunk = ids[i:i+200]
        result.extend(dict(r) for r in db.execute(
            """SELECT p.id,p.exit_ts,p.reason,p.exit_price,e.source_symbol,e.observed_ts,e.observed_price,e.recorded_ts,o.payload AS origin
            FROM research_positions p LEFT JOIN research_fill_evidence e ON e.trade_id=p.id AND e.leg='exit'
            LEFT JOIN research_fill_origin o ON o.trade_id=p.id AND o.leg='exit' WHERE p.id IN ("""+
            ",".join("?" for _ in chunk)+")", tuple(chunk)))
    return result


def redis_id(value):
    return tuple(int(part) for part in value.split("-", 1))


def linked_event(row):
    stream=row.get("primary_stream")
    event=row.get("primary_event_id")
    if not isinstance(stream,str) or not isinstance(event,str):return None
    if stream!="shortedge:trades:live" and not stream.startswith("shortedge:trades:live:p"):return None
    try:
        parts=redis_id(event)
        if len(parts)!=2 or min(parts)<0:return None
    except (ValueError,TypeError):return None
    return stream,event

def record_linked_watermark(watermarks,row):
    link=linked_event(row)
    if link is None:return False
    stream,event=link
    previous=watermarks.get(stream)
    if previous is not None and redis_id(event)<=redis_id(previous):return False
    watermarks[stream]=event
    return True

def compare_watermark(research,shadow,now,max_age=45):
    """Ordering diagnostic, never a continuity or transfer authorization."""
    try:
        if not 0<=now-float(research["ts"])<=max_age:return {"status":"stale_research"}
        stream=research["stream"];event=research["event_id"]
        observed=shadow.get(stream)
        if observed is None:return {"status":"unlinked_stream"}
        order=(redis_id(observed)>redis_id(event))-(redis_id(observed)<redis_id(event))
        return {"status":"observed_ahead" if order>0 else "same_event" if order==0 else "observed_behind",
                "stream":stream,"research_event":event,"shadow_event":observed}
    except (KeyError,ValueError,TypeError,AttributeError):return {"status":"unavailable"}

def stream_gap(cursor, first):
    return cursor != "0-0" and bool(first) and redis_id(first) > redis_id(cursor)


# A bounded audit log survives observer restarts. Redis is diagnostic storage,
# not the authoritative ledger. One record per closed paper trade, first
# comparison wins; no attempt to infer coverage during monitor downtime.
STORE_COMPARISON = """
if redis.call('ZSCORE',KEYS[1],ARGV[1]) then return 0 end
redis.call('ZADD',KEYS[1],ARGV[2],ARGV[1])
redis.call('HSET',KEYS[2],ARGV[1],ARGV[3])
local extra=redis.call('ZCARD',KEYS[1])-tonumber(ARGV[4])
if extra>0 then
  local ids=redis.call('ZRANGE',KEYS[1],0,extra-1)
  for _,id in ipairs(ids) do
    redis.call('HDEL',KEYS[2],id)
    redis.call('ZREM',KEYS[1],id)
  end
end
return 1
"""

def comparison_record(result,now):
    item={**result,"compared_at":now}
    candidate=result.get("candidate")
    recorded=result.get("ledger_recorded_at")
    if result.get("evidence_status")=="exact_tick_match" and candidate and recorded is not None:
        observed=candidate["observed_at"]
        tick=candidate["ts"]
        if all(math.isfinite(v) for v in (observed,tick,recorded)) and min(observed,recorded)>=tick:
            item["timings_ms"]={"exchange_to_shadow":round((observed-tick)*1000,3),
                                "exchange_to_ledger_record":round((recorded-tick)*1000,3),
                                "shadow_lead":round((recorded-observed)*1000,3)}
    return item

def store_comparison(bus,result,now=None):
    now=time.time() if now is None else now
    item=comparison_record(result,now)
    bus.eval(STORE_COMPARISON,2,COMPARISON_IDS,COMPARISONS,item["id"],now,
             json.dumps(item,separators=(",",":"),allow_nan=False),COMPARISON_LIMIT)
    return item

def comparison_summary(bus):
    ids=bus.zrange(COMPARISON_IDS,0,-1)
    values=bus.hmget(COMPARISONS,ids) if ids else []
    counts=defaultdict(int)
    fill_counts=defaultdict(int)
    timings=LatencyWindow(limit=COMPARISON_LIMIT)
    leads=[]
    missing=0
    for raw in values:
        try:
            item=json.loads(raw)
            counts[item["evidence_status"]]+=1
            fill_counts[item.get("base_fill_status","unavailable")]+=1
            for k in ("exchange_to_shadow","exchange_to_ledger_record"):
                if k in item.get("timings_ms",{}):timings.observe(k,item["timings_ms"][k])
            if "shadow_lead" in item.get("timings_ms",{}):leads.append(item["timings_ms"]["shadow_lead"])
        except (ValueError,TypeError,KeyError,AttributeError):missing+=1
    return {"retained_comparisons":sum(counts.values()),"missing_records":missing,
            "evidence_counts":dict(counts),"base_fill_counts":dict(fill_counts),"matched_event_latency":timings.snapshot(),
            "shadow_earlier":sum(v>0 for v in leads),"shadow_later":sum(v<0 for v in leads),
            "timed_matches":len(leads),
            "scope":"retained observed comparisons only; excludes closures missed during downtime; no automatic handover"}

def run():
    """Run independently of strategy workers. Only reads the paper ledger."""
    import redis
    from storage import connect
    from logging_setup import configure
    configure()
    bus = redis.Redis.from_url(os.environ["REDIS_URL"], decode_responses=True,
                               socket_timeout=3, socket_connect_timeout=3)
    db = connect(os.environ["DATABASE_URL"])
    observer = PositionObserver()
    try:
        if hasattr(db,"conn"):
            db.execute("SET default_transaction_read_only = on")
        # Do not process pre-start retained ticks as new observations.
        initial = bus.xrevrange(STREAM, count=1)
        cursor = initial[0][0] if initial else "0-0"
        next_refresh = next_health = 0.
        linked_watermarks={}
        linked_ticks=unlinked_ticks=nonmonotonic_links=0
        calibration=None
        next_calibration=0.
        from execution_metrics import redis_clock_calibration,observe_calibrated_reader
        started = time.time()
        while True:
            now = time.monotonic()
            if now >= next_refresh:
                gone = observer.replace_positions(load_positions(db), time.time())
                observer.defer_reconciliation(read_closed(db, gone), gone, now)
                next_refresh = now + .5
            if time.monotonic() >= next_calibration:
                before=time.time()
                seconds,micros=bus.time()
                calibration=redis_clock_calibration(before,seconds+micros/1e6,time.time())
                next_calibration=time.monotonic()+10
            if time.monotonic() >= next_health:
                first=bus.xrange(STREAM,count=1)
                if first and stream_gap(cursor,first[0][0]):
                    observer.counts["possible_retention_gap"]+=1
                    log.warning("PAPER SHADOW possible retention gap")
            incoming = bus.xread({STREAM:cursor}, count=256, block=100)
            for _, rows in incoming:
                for event, row in rows:
                    if linked_event(row) is None:unlinked_ticks+=1
                    elif record_linked_watermark(linked_watermarks,row):linked_ticks+=1
                    else:nonmonotonic_links+=1
                    received_at=time.time()
                    observe_calibrated_reader(observer.latency,event,received_at,calibration)
                    for candidate in observer.observe(row, received_at,event):
                        log.info("PAPER SHADOW TRIGGER | %s", json.dumps(candidate, separators=(",",":")))
                    cursor = event
            for result in observer.drain_reconciliation(time.monotonic()):
                try:
                    result=store_comparison(bus,result)
                except redis.RedisError:
                    log.exception("PAPER SHADOW AUDIT STORE FAILED")
                log.info("PAPER SHADOW RECONCILE | %s",json.dumps(result,separators=(",",":")))
            if time.monotonic() >= next_health:
                health = {"mode":"read_only_shadow","started_at":started,"ts":time.time(),
                          "open_positions":len(observer.positions)-len(observer.closing),"closing_comparisons":len(observer.closing),"cursor":cursor,
                          "mirror_errors":int(bus.get(MIRROR_ERRORS) or 0),
                          "counts":dict(observer.counts),"latency":observer.latency.snapshot(),
                          "redis_clock_calibration":calibration,"primary_stream_watermarks":dict(linked_watermarks),"linked_ticks":linked_ticks,
                          "unlinked_ticks":unlinked_ticks,"nonmonotonic_links":nonmonotonic_links,
                          "protection_snapshot":{"positions":len(observer.protection_snapshot),
                              "matching":sum(v["matches"] for v in observer.protection_snapshot.values()),
                              "different":sum(not v["matches"] for v in observer.protection_snapshot.values()),
                              "state_changed":sum(v["state_changed"] for v in observer.protection_snapshot.values()),
                              "note":"asynchronous snapshots; differences may be processing lag"},
                          "coverage":"sampled position snapshots; not proof of full tick coverage"}
                bus.setex(HEALTH, 45, json.dumps(health, allow_nan=False))
                log.info("PAPER SHADOW HEALTH | %s",json.dumps(health,separators=(",",":")))
                observer.latency.clear()
                next_health = time.monotonic()+10
    finally:
        db.close()
        bus.close()


if __name__ == "__main__":
    run()
