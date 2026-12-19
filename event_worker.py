"""Single execution consumer; do not run alongside direct execution."""
import json
import os
import time
import logging
import signal
import redis
from recorder import Recorder
from reversal import Trade
from worker import Worker
from dynamic import DynamicWorker
from features import Features

from research_partition import (
    consumer_group,
    consumer_name,
    consumer_stream,
    consumer_live_stream,
    load_shard_config,
    owns_symbol,
    write_heartbeat,
)

def entry_is_fresh(ts, now, max_age=5.0):
    """Backlogged ticks may update history and exits, never open new positions."""
    return 0 <= now-ts <= max_age


def shard_symbols(symbols,shard):
    return {s for s in symbols if owns_symbol(s,shard.worker_id,shard.worker_count)}

def maintenance_allowed(backlog,limit,now=None,deadline=None):
    return backlog<limit or (deadline is not None and now is not None and now>=deadline)

def priority_symbols(symbols,open_symbols,pending_symbols):
    """Risk-bearing symbols precede pending entries and research-only work."""
    return sorted(symbols,key=lambda sym:(0 if sym in open_symbols else 1 if sym in pending_symbols else 2,sym))

def should_run_dynamic(has_exposure, has_pending, scanners_active, entries_ok,
                       scanner_frames, ready_frames):
    """Run when any scanner has its required candle frames."""
    return bool(has_exposure or has_pending or (
        scanners_active and entries_ok
        and any(required.issubset(ready_frames) for required in scanner_frames)
    ))


def pump_watch_active(symbol, market_ranks, catalog):
    """Allow pump-watch strategies to run without unrelated indicator warm-up."""
    levels = (market_ranks or {}).get("pump_swing_levels", {})
    aliases = (market_ranks or {}).get("pump_swings", [])
    level = levels.get(symbol)
    if level is None:
        wanted = str(symbol).split(":", 1)[-1].replace("_", "").upper()
        level = next((v for k, v in levels.items()
                      if str(k).split(":", 1)[-1].replace("_", "").upper() == wanted), None)
    if level is None and symbol not in aliases:
        return False
    phase = (level or {}).get("phase")
    if phase not in ("top_confirmed", "slowing"):
        return False
    for spec, _ in catalog.values():
        execution = spec.get("execution", {})
        text = (str(spec.get("name", "")) + " " + str(spec.get("hypothesis", ""))).lower()
        if execution.get("market") == "pump_swings" or (
            spec.get("direction") == "short" and (
                float(execution.get("leverage", 0) or 0) == 5
                or any(word in text for word in ("pump", "sniper", "retracement", "reversal"))
            )
        ):
            return True
    return False

def candle_symbol(symbol):
    """Historical candles are stored by raw contract symbol, not venue key."""
    return symbol.split(":", 1)[-1].replace("_", "")

def candle_series(store, symbol, frame, start, end):
    """Read venue-specific candles; raw legacy candles belong to Bitunix."""
    keys=[symbol] if ":" in symbol and not symbol.startswith("BITUNIX:") else list(dict.fromkeys([symbol,candle_symbol(symbol)]))
    best=[]
    for key in keys:
        rows=list(store.series(key, frame, start, end))
        if rows and (not best or float(rows[-1]["ts"])>float(best[-1]["ts"]) or
                     (float(rows[-1]["ts"])==float(best[-1]["ts"]) and len(rows)>len(best))):
            best=rows
    # Readiness-aware backup: use explicitly venue-qualified MEXC candles only
    # when the Binance series cannot provide a contiguous window. The fallback
    # supplies indicators only; live/paper execution prices remain Binance.
    if symbol.startswith("BINANCE:") and not history_ready(
        [[int(float(r["ts"])//frame)] for r in best], frame, int(end//frame)*frame
    ):
        backup=list(store.series("MEXC:"+candle_symbol(symbol), frame, start, end))
        if backup:
            BACKUP_CANDLE_KEYS.add((symbol, frame))
            logging.getLogger(__name__).info(
                "BACKUP CANDLES USED | primary=BINANCE provider=MEXC symbol=%s frame=%s bars=%d",
                candle_symbol(symbol), frame, len(backup)
            )
            return backup
        logging.getLogger(__name__).warning(
            "BACKUP CANDLES EMPTY | primary=BINANCE provider=MEXC symbol=%s frame=%s",
            candle_symbol(symbol), frame
        )
    return best

BACKUP_CANDLE_KEYS=set()

CANDLE_FRAMES=(60,300,900,3600,14400,86400)

def history_contiguous(history):
    return len(history)>=2 and all(b[0]==a[0]+1 for a,b in zip(history,list(history)[1:]))

def history_ready(history,frame,end):
    return len(history)>=26 and history[-1][0]==int(end//frame)-1 and history_contiguous(history)

def merge_candle_history(features,symbol,frame,rows,end):
    key=(symbol,frame)
    history=features.history[key]
    # Preserve existing bars, but let the latest validated candle fetch repair
    # stale values and fill gaps. Previously history overwrote fresh rows,
    # making missing intervals permanent after a bad backfill.
    merged={bar[0]:bar for bar in history if (bar[0]+1)*frame<=end}
    merged.update({int(row["ts"]//frame):[int(row["ts"]//frame),row["open"],row["close"],row["volume"],None,row["high"],row["low"]] for row in rows})
    contiguous=[]
    bucket=int(end//frame)-1
    while bucket in merged and len(contiguous)<256:
        contiguous.append(merged[bucket])
        bucket-=1
    if len(contiguous)==len(history) and all(a[0]==b[0] for a,b in zip(reversed(contiguous),history)):
        return False
    if not contiguous:
        return False
    history.clear()
    if hasattr(features,"source_history"):
        features.source_history[key].update(row["symbol"] if "symbol" in row.keys() else "unknown" for row in rows)
    features.zones.pop(key,None)
    features.structure.pop(key,None)
    for feature in list(features.values[symbol]):
        if feature[1]==frame:
            features.values[symbol].pop(feature,None)
    for bar in reversed(contiguous):
        history.append(bar)
        features.calculate(symbol,frame,history,persist=False)
    features.persist_frame(symbol,frame)
    return True

def refresh_symbol_candles(features,candle_store,symbol,trade_ts,retry_at,now_mono,frames=CANDLE_FRAMES):
    refreshed=0
    for frame in frames:
        key=(symbol,frame)
        if now_mono<retry_at.get(key,0):
            continue
        end=int(trade_ts//frame)*frame
        history=features.history[key]
        if history_ready(history,frame,end):
            continue
        retry_at[key]=now_mono+30
        rows=candle_series(candle_store,symbol,frame,end-256*frame,end)
        if merge_candle_history(features,symbol,frame,rows,end):
            refreshed+=1
    return refreshed

def repair_symbol_frames(features,candle_store,symbol,as_of,retry_at,now_mono,frames=CANDLE_FRAMES,budget_seconds=0.25):
    """Repair missing/stale frames without waiting for a market tick.

    This is deliberately bounded: exits and live-lane consumption always win.
    Persisted validated candles are enough to rebuild a frame; the collector is
    responsible for fetching missing history from the primary or backup feed.
    """
    repaired=0
    started=time.monotonic()
    for frame in frames:
        if time.monotonic()-started>=budget_seconds:
            break
        key=(symbol,frame)
        if now_mono<retry_at.get(key,0):
            continue
        end=int(as_of//frame)*frame
        if history_ready(features.history[key],frame,end):
            continue
        retry_at[key]=now_mono+60
        rows=candle_series(candle_store,symbol,frame,end-256*frame,end)
        if rows and merge_candle_history(features,symbol,frame,rows,end):
            repaired+=1
    return repaired

def repair_candle_cycle(features,candle_store,targets,frames,retry_at,cursor,limit,budget,as_of):
    """Refresh completed persisted candles independently of trade freshness.

    The caller runs this only when live-lane pressure permits, after durable
    acknowledgement. This never observes a trade or admits an entry.
    """
    targets=sorted(set(targets))
    if not targets:
        return cursor,0
    started=time.monotonic()
    offset=cursor%len(targets)
    repaired=0
    for symbol in (targets[offset:]+targets[:offset])[:limit]:
        remaining=budget-(time.monotonic()-started)
        if remaining<=0:break
        repaired+=repair_symbol_frames(features,candle_store,symbol,as_of,retry_at,
                                       time.monotonic(),frames or CANDLE_FRAMES,
                                       min(remaining,budget/limit))
        cursor+=1
    return cursor,repaired


def feature_state_key(prefix,symbol):
    return prefix+symbol


def restore_symbol_from_redis(features,bus,state_prefix,symbol,trade_ts,legacy_hash=None):
    saved=bus.get(feature_state_key(state_prefix,symbol))
    if not saved and legacy_hash:
        # Read-only migration fallback. New writes use bounded per-symbol keys,
        # so one large hash can no longer block every Redis client.
        saved=bus.hget(legacy_hash,symbol)
    if not saved:
        return False
    for frame,bars in json.loads(saved):
        frame=int(frame)
        key=(symbol,frame)
        h=features.history[key]
        if hasattr(features,"source_history"):features.source_history[key].add("restored_checkpoint_unknown")
        for bar in bars:
            if (bar[0]+1)*frame<=trade_ts:
                h.append(bar)
                features.calculate(symbol,frame,h,persist=False)
        if h:
            features.persist_frame(symbol,frame)
    return any(features.history.get((symbol,int(frame))) for frame,_ in json.loads(saved))

def warmup_symbol_frames(features,candle_store,symbol,trade_ts,frames=CANDLE_FRAMES):
    for frame in frames:
        if features.history[symbol,frame]:
            continue
        end=int(trade_ts//frame)*frame
        features.warm(symbol,frame,candle_series(candle_store,symbol,frame,end-256*frame,end),trade_ts)

def readiness_snapshot(features,now):
    readiness={}
    for (symbol,frame),bars in features.history.items():
        venue=symbol.split(":",1)[0] if ":" in symbol else "BITUNIX"
        counts=readiness.setdefault(venue,{}).setdefault(str(frame),{"series":0,"ready":0})
        counts["series"]+=1
        if history_ready(bars,frame,int(now//frame)*frame):
            counts["ready"]+=1
    for venue,frames in readiness.items():
        for frame,counts in frames.items():
            counts["pct"]=round(100*counts["ready"]/counts["series"],1) if counts["series"] else 0
    return readiness

def research_universe(eligible,open_symbols,active_venue):
    symbols=set(open_symbols)
    for item in eligible:
        symbols.add(item)
    if active_venue!="BITUNIX":
        extra=set()
        for sym in list(symbols):
            raw=sym.split(":",1)[-1].replace("_","")
            if ":" not in sym:
                extra.add(f"{active_venue}:{raw}")
            # Native Bitunix reference ticks are required for pump-watch
            # candidates even while Binance remains the primary feed.
            extra.add(f"BITUNIX:{raw}")
        symbols |= extra
    return symbols

def research_tick_active(symbol,active_venue,eligible,research_symbols):
    if symbol not in research_symbols:
        return False
    venue=symbol.split(":",1)[0] if ":" in symbol else "BITUNIX"
    if venue=="BITUNIX":
        return True
    return venue==active_venue and symbol in eligible

def main():
    logging.basicConfig(level=logging.INFO)
    log=logging.getLogger(__name__)
    path=os.environ["DATABASE_URL"]
    from storage import connect
    shard=load_shard_config()
    stream=consumer_stream(shard)
    live_stream=consumer_live_stream(shard)
    group=consumer_group(shard)
    live_group=group+"-live"
    name=consumer_name(shard)
    history_replay_enabled=os.getenv("RESEARCH_HISTORY_REPLAY_ENABLED","false").lower()=="true"
    guard=connect(path)
    bus=redis.Redis.from_url(os.environ["REDIS_URL"],decode_responses=True)
    try: bus.xgroup_create(stream,group,id="0" if history_replay_enabled else "$",mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e): raise
    try: bus.xgroup_create(live_stream,live_group,id="$",mkstream=True)
    except redis.ResponseError as e:
        if "BUSYGROUP" not in str(e): raise
    from db_indexes import ensure_indexes

    ensure_indexes(guard)
    recorder=Recorder(path)
    record_ticks=os.environ.get("RECORD_HISTORICAL_TICKS","false").lower()=="true"
    log.info("Historical tick recording enabled=%s",record_ticks)
    worker=Worker(path,buffered=True)
    dynamic=DynamicWorker(path,buffered=True)
    from research_continuity import Coverage
    continuity=Coverage(dynamic.db)
    dynamic.sequence_observer=continuity.observe
    # Separate short-deadline read connection: evidence failure cannot block exits.
    book_bus=redis.Redis.from_url(os.environ["REDIS_URL"],decode_responses=True,socket_timeout=.1,socket_connect_timeout=.1,retry_on_timeout=False)
    book_cache={}
    dynamic.book_lookup=lambda symbol:book_cache.get(symbol)
    native_books={};native_contracts={}
    from native_paper import book_at
    dynamic.native_book_lookup=lambda symbol,ts:book_at(native_books.get(symbol),ts)
    dynamic.native_contract_lookup=lambda symbol:native_contracts.get(symbol)
    features=Features()
    features.indicator_db=dynamic.db
    from research_indicator_store import ensure_schema
    ensure_schema(dynamic.db)
    features.buffer_indicators=True
    from candles import Candles
    candle_store=Candles(path)
    # Prehydrate indicator history from verified persisted candles so readiness
    # does not depend on receiving a fresh trade for every symbol.
    prewarm_max=int(os.environ.get("RESEARCH_PREWARM_MAX_SYMBOLS","600"))
    prewarmed=0
    try:
        coverage=candle_store.coverage()
        grouped={}
        for row in coverage:
            if int(row["bars"]) >= 26:
                grouped.setdefault(row["symbol"], []).append(row)
        prewarm_as_of=time.time()
        # Keep indicator prewarm aligned with the live top-gainer universe.
        # Historical coverage may contain thousands of legacy symbols; only
        # hydrate the current eligible set plus symbols with open positions.
        eligible_raw=bus.get("shortedge:eligible_symbols")
        eligible=set(json.loads(eligible_raw)) if eligible_raw else set()
        eligible_raw_symbols={candle_symbol(s) for s in eligible}
        open_symbols={r[0] for r in worker.db.execute(
            "SELECT DISTINCT symbol FROM research_positions WHERE exit_ts IS NULL"
        )}
        open_raw={candle_symbol(s) for s in open_symbols}
        selected=[symbol for symbol in sorted(grouped)
                  if candle_symbol(symbol) in eligible_raw_symbols
                  or symbol in eligible
                  or symbol in open_symbols or candle_symbol(symbol) in open_raw]
        if not selected:
            selected=sorted(grouped)[:prewarm_max]
        # Each worker owns a disjoint venue-qualified symbol partition.
        selected=sorted(shard_symbols(selected,shard))[:prewarm_max]
        for symbol in selected:
            for row in grouped[symbol]:
                frame=int(row["frame"])
                # Always hydrate the newest closed window.  Hydrating the full
                # first_ts..last_ts range allowed stale tails/gaps to win and
                # left a frame permanently unready despite fresh persisted
                # candles being available.
                rows=list(candle_store.recent_series(symbol,frame,prewarm_as_of,256))
                if len(rows) >= 26:
                    features.warm(symbol,frame,rows,prewarm_as_of)
                    prewarmed += 1
        log.info("INDICATOR PREWARM | eligible_symbols=%d selected_symbols=%d series=%d as_of=%.0f",len(eligible),len(selected),prewarmed,prewarm_as_of)
    except Exception:
        log.exception("INDICATOR PREWARM FAILED")
    # Prewarm is read-only and can take tens of seconds on a cold deployment.
    # Do it before taking writer ownership so the incumbent keeps monitoring
    # stops and targets until this replacement is actually ready to consume.
    from research_partition import advisory_lock_key,acquire_topology_lock
    if not acquire_topology_lock(guard,shard):
        log.warning("Paper writer topology lock busy after prewarm; waiting for prior worker to release")
        acquire_topology_lock(guard,shard,wait=True)
    lock_key=advisory_lock_key(shard)
    if not guard.execute("SELECT pg_try_advisory_lock(?)", (lock_key,)).fetchone()[0]:
        log.warning("Another execution worker holds partition lock %s after prewarm; waiting", lock_key)
        guard.execute("SELECT pg_advisory_lock(?)", (lock_key,))
    from research_leases import PartitionLeaseManager, read_lease_status, worker_instance_id
    holder=worker_instance_id(shard)
    partition_id=shard.worker_id if shard.sharded else 0
    leases=PartitionLeaseManager(guard,partition_id,holder)
    acquired,fence=leases.acquire()
    while not acquired:
        log.warning("Partition lease pending | partition=%s",partition_id)
        time.sleep(min(5, leases.ttl/3))
        acquired,fence=leases.acquire()
    dynamic.lease_holder=holder
    dynamic.fence_token=fence
    log.info("Partition lease acquired after prewarm | partition=%s fence=%s holder=%s",partition_id,fence,holder)
    warmed=set()
    retry_at={}
    warm_recovered=0
    state_prefix="shortedge:completed_features:v4:venue_isolated:"
    legacy_state_hash="shortedge:completed_features:v3:venue_isolated"
    state_ttl=max(3600,int(os.getenv("RESEARCH_FEATURE_STATE_TTL_SECONDS",str(7*86400))))
    dirty_symbols=set()
    legacy_enabled=os.environ.get("LEGACY_SCANNER_ENABLED","false").lower()=="true"
    legacy_exposed=set()
    refresh_at=0
    log.info("Legacy scanner enabled=%s; existing positions and pending signals remain monitored",legacy_enabled)
    count=0
    entry_ticks=0
    last_entry_evaluations=0
    stale_entries=0
    skipped_symbols=0
    from execution_metrics import LatencyWindow,group_backlog,write_shard_metrics,transport_timings,ensure_schema as ensure_metrics_schema
    if shard.worker_id==0:ensure_metrics_schema(worker.db)
    latency=LatencyWindow()
    repair_at=0.
    repair_cursor=0
    repair_targets=set()
    feature_frames=()
    timings=dict(record=0.,execute=0.,checkpoint=0.,redis=0.,candle=0.)
    last=time.monotonic()
    snapshot_at=last+10
    snapshot_deadline=last+60
    pump_report_at=0.
    deferred_maintenance=0
    history_trim_at=last+300
    history_maxlen=max(10000,int(os.environ.get("RESEARCH_HISTORY_STREAM_MAXLEN","500000")))
    lease_at=last+min(10,leases.ttl/3)
    log.info(
        "Redis execution worker started | role=%s worker_id=%d worker_count=%d stream=%s",
        shard.role,
        shard.worker_id,
        shard.worker_count,
        stream,
    )
    stopping=False
    # Always service the live lane before replaying consumer-pending history.
    # A previous outage left millions of stale entries pending; draining those
    # first can starve current prices and delay exits indefinitely.
    pending_turns = 0
    pending_batch_limit = max(100, int(os.environ.get("PENDING_BATCH_LIMIT", "250")))
    live_batch_limit=max(100,min(1000,int(os.getenv("RESEARCH_LIVE_BATCH_LIMIT","1000"))))
    pressure_limit=max(250,int(os.getenv("RESEARCH_MAINTENANCE_BACKLOG_LIMIT","1000")))
    def request_shutdown(signum, frame):
        nonlocal stopping
        stopping=True
    signal.signal(signal.SIGTERM,request_shutdown)
    signal.signal(signal.SIGINT,request_shutdown)
    try:
        while not stopping:
            # Fresh events are read first.  Pending history is deliberately
            # bounded so a replay storm cannot monopolise the worker.
            # Stable consumer identity and exclusive partition lease allow
            # safe replay of our own unacknowledged live deliveries first.
            incoming=bus.xreadgroup(live_group,name,{live_stream:"0"},count=pending_batch_limit)
            if not incoming or not incoming[0][1]:
                incoming=bus.xreadgroup(live_group,name,{live_stream:">"},count=live_batch_limit,block=1000)
            rows=incoming[0][1] if incoming else []
            active_stream=live_stream
            active_group=live_group
            if rows:
                pending_turns = 0
            elif history_replay_enabled:
                pending=bus.xreadgroup(group,name,{stream:"0"},count=pending_batch_limit)
                rows=pending[0][1] if pending else []
                active_stream=stream
                active_group=group
                pending_turns += 1 if rows else 0
            else:
                rows=[]
            if rows:
                # Redis may return deleted pending entries as empty payloads.
                tombstones=[event_id for event_id,data in rows if not data]
                if tombstones:
                    bus.xack(active_stream,active_group,*tombstones)
                    log.warning("PRICE STREAM GAP | missing_payloads=%d",len(tombstones))
                rows=[(event_id,data) for event_id,data in rows if data]
                if not rows: continue
                received_wall=time.time()
                received_mono=time.monotonic()
                recovered_ids={event_id for event_id,data in rows if data.get("recovered")=="1"}
                if active_stream==live_stream:
                    for event_id,data in rows:
                        if event_id not in recovered_ids:transport_timings(latency,data,event_id,received_wall)
                batch=[(event_id,data["symbol"],data["id"],Trade(float(data["ts"]),float(data["price"]),float(data["size"]),data["aggressor"])) for event_id,data in rows]
                started=time.monotonic()
                if record_ticks:
                    recorder.import_batch((symbol,trade_id,trade) for _,symbol,trade_id,trade in batch)
                timings["record"]+=time.monotonic()-started
                started=time.monotonic()
                dynamic.refresh_catalog()
                if time.monotonic()>=refresh_at:
                    legacy_exposed={r[0] for r in worker.db.execute("SELECT symbol FROM paper_positions WHERE exit_ts IS NULL UNION SELECT symbol FROM pending_signals")}
                    refresh_at=time.monotonic()+5
                active_raw,eligible_raw,rank_raw=bus.mget(["shortedge:active_venue","shortedge:eligible_symbols","shortedge:market_ranks"])
                active_venue=active_raw or "BITUNIX"
                eligible=set(json.loads(eligible_raw)) if eligible_raw else set()
                market_ranks=json.loads(rank_raw) if rank_raw else {}
                if market_ranks.get("pump_swing_levels") and time.monotonic()>=pump_report_at:
                    pump_report_at=time.monotonic()+30
                    pump_accounts=sum(
                        1 for spec, _ in dynamic.catalog.values()
                        if spec.get("execution", {}).get("market") == "pump_swings"
                    )
                    log.info("PUMP BRIDGE | active_candidates=%d pump_strategies=%d",
                             len(market_ranks.get("pump_swing_levels", {})), pump_accounts)
                reference_cache={}
                def reference_lookup(raw):
                    if raw not in reference_cache:
                        value=bus.get("shortedge:bitunix_reference:"+raw)
                        reference_cache[raw]=json.loads(value) if value else None
                    return reference_cache[raw]
                open_symbols={r[0] for r in worker.db.execute("SELECT DISTINCT symbol FROM research_positions WHERE exit_ts IS NULL")}
                pending_symbols={r[0] for r in dynamic.db.execute("SELECT DISTINCT symbol FROM dynamic_pending")}
                research_symbols=research_universe(eligible,open_symbols,active_venue)
                repair_targets=shard_symbols(research_symbols,shard)
                # Native intents can be created by a different source shard.
                for s in pending_symbols:
                    if s.startswith("BITUNIX:"):dynamic.pending_cache.pop(s,None)
                catalog_refreshed=True
                grouped={}
                order=[]
                for event_id,symbol,trade_id,trade in batch:
                    if symbol not in grouped:
                        order.append(symbol)
                        grouped[symbol]=[]
                    grouped[symbol].append((event_id,trade_id,trade))
                now_mono=time.monotonic()
                feature_frames=tuple(sorted(dynamic.needed_feature_frames))
                order=priority_symbols(order,open_symbols,pending_symbols)
                book_cache.clear()
                try:
                    wanted=order[:100]
                    samples=book_bus.mget(["shortedge:research_book:"+s for s in wanted]) if wanted else []
                    for sym,raw in zip(wanted,samples):
                        if raw:book_cache[sym]=json.loads(raw)
                except Exception:book_cache.clear()
                native_books.clear();native_contracts.clear()
                try:
                    native_wanted=[s for s in order if s.startswith("BITUNIX:") and (s in pending_symbols or s in open_symbols)][:100]
                    if native_wanted:
                        raw=book_bus.mget(["shortedge:native_book:"+s for s in native_wanted]+["shortedge:native_contract:"+s for s in native_wanted])
                        n=len(native_wanted)
                        native_books.update({s:json.loads(v) for s,v in zip(native_wanted,raw[:n]) if v})
                        native_contracts.update({s:json.loads(v) for s,v in zip(native_wanted,raw[n:]) if v})
                except Exception:native_books.clear();native_contracts.clear()
                for symbol in order:
                    if time.monotonic()>=lease_at:
                        if not leases.renew():
                            raise RuntimeError("Partition lease lost before processing")
                        lease_at=time.monotonic()+min(10,leases.ttl/3)
                    events=grouped[symbol]
                    last_trade=events[0][2]
                    has_exposure=symbol in open_symbols
                    has_pending=symbol in pending_symbols
                    entries_ok=research_tick_active(symbol,active_venue,eligible,research_symbols)
                    now=time.time()
                    entry_work=entries_ok and any(eid not in recovered_ids and entry_is_fresh(tick.ts,now) for eid,_,tick in events)
                    # Do not spend evaluation time on newly listed or gappy
                    # symbols until at least one contiguous indicator frame is
                    # available. Open positions remain monitored independently.
                    ready_frames = tuple(
                        frame for frame in feature_frames
                        if history_ready(features.history[(symbol, frame)], frame,
                                         int(last_trade.ts // frame) * frame)
                    )
                    run_dynamic=should_run_dynamic(
                        has_exposure,has_pending,bool(dynamic.routing_index.specs),
                        entry_work,dynamic.scanner_frames,ready_frames
                    )
                    # Pump-watch entries are driven by the dedicated reversal
                    # feed, not by the generated strategy's indicator frames.
                    # Do not let a cold 1m/5m/15m frame suppress a confirmed
                    # top and leave Telegram saying "ENTRY CONDITION MET"
                    # while execution never sees the symbol.
                    if entry_work and pump_watch_active(symbol, market_ranks, dynamic.catalog):
                        run_dynamic = True
                    if not run_dynamic and entry_work:
                        dynamic.record_warming(symbol,last_trade.ts,ready_frames,market_ranks)
                    if run_dynamic and entry_work and symbol not in warmed:
                        if restore_symbol_from_redis(features,bus,state_prefix,symbol,last_trade.ts,legacy_state_hash):
                            warm_recovered+=1
                        else:
                            warmup_symbol_frames(features,candle_store,symbol,last_trade.ts)
                            for frame in CANDLE_FRAMES:
                                retry_at[(symbol,frame)]=now_mono+30
                        warmed.add(symbol)
                        dirty_symbols.add(symbol)
                        # Reconstructed completed bars are authoritative; a persisted
                        # feature snapshot may be newer than the first queued tick.
                    if run_dynamic and entry_work:
                        candle_started=time.monotonic()
                        warm_recovered+=refresh_symbol_candles(features,candle_store,symbol,last_trade.ts,retry_at,now_mono)
                        timings["candle"]+=time.monotonic()-candle_started
                    for event_id,trade_id,trade in events:
                        if active_stream==live_stream and event_id not in recovered_ids:
                            latency.observe("exchange_to_read",(received_wall-trade.ts)*1000)
                            latency.observe("read_to_process",(time.monotonic()-received_mono)*1000)
                            latency.observe("exchange_to_process",(time.time()-trade.ts)*1000)
                            if has_exposure:
                                latency.observe("exposed_tick_to_process",(time.time()-trade.ts)*1000)
                        fresh=event_id not in recovered_ids and entry_is_fresh(trade.ts,time.time())
                        if not fresh:
                            stale_entries+=1
                        elif entries_ok:
                            # Count eligible fresh arrivals, even while indicators warm.
                            entry_ticks+=1
                        if event_id in recovered_ids:
                            worker.heartbeat()
                            if run_dynamic: dynamic.observe(symbol,trade.ts,trade.price,{},allow_entries=False,catalog_refreshed=True,recovery_only=True,trade_id=trade_id,tick_fresh=False)
                            count+=1
                            continue
                        if (legacy_enabled and active_venue=="BITUNIX" and ":" not in symbol) or symbol in legacy_exposed:
                            worker.observe(symbol,trade)
                        else:
                            worker.heartbeat()
                        if not run_dynamic:
                            skipped_symbols+=1
                            count+=1
                            continue
                        if not entry_work:
                            # Replay ordered ticks for exits and pending-signal
                            # expiry. Current candles rebuild scanner features.
                            dynamic.observe(symbol,trade.ts,trade.price,{},allow_entries=False,catalog_refreshed=True,trade_id=trade_id,tick_fresh=fresh)
                            count+=1
                            continue
                        feature_values=features.observe(symbol,trade,feature_frames)
                        # The stream contains individual trades. A cumulative candle
                        # range may include prices before a position was opened.
                        # Use ordered observed ticks for paper exits, not that range.
                        dynamic.observe(symbol,trade.ts,trade.price,feature_values,
                            allow_entries=fresh and entries_ok,
                            market_ranks=market_ranks,reference_lookup=reference_lookup,
                            catalog_refreshed=catalog_refreshed,trade_id=trade_id,tick_fresh=fresh,indicator_sources=features.source_history)
                        dirty_symbols.add(symbol)
                        count+=1
                timings["execute"]+=time.monotonic()-started
                started=time.monotonic()
                from research_checkpoint import flush_price_and_continuity
                for stage,flush in (("checkpoint_legacy",worker.flush),
                                    ("checkpoint_prices_continuity",lambda:flush_price_and_continuity(dynamic,continuity)),
                                    ("checkpoint_indicators",features.flush_indicators)):
                    checkpoint_started=time.monotonic()
                    flush()
                    latency.observe(stage,(time.monotonic()-checkpoint_started)*1000)
                # All durable checkpoints complete before Redis acknowledgement.
                timings["checkpoint"]+=time.monotonic()-started
                started=time.monotonic()
                ids=[event_id for event_id,_,_,_ in batch]
                with bus.pipeline(transaction=True) as pipe:
                    pipe.xack(active_stream,active_group,*ids)
                    pipe.xdel(active_stream,*ids)
                    if active_stream==live_stream:
                        from paper_position_monitor import RESEARCH_WATERMARK_PREFIX,redis_id
                        # This identifies the latest acknowledged batch, not a
                        # contiguous proof: a replay may be older than prior ACKs.
                        pipe.set(RESEARCH_WATERMARK_PREFIX+str(shard.worker_id),
                                 json.dumps({"stream":live_stream,"event_id":max(ids,key=redis_id),"ts":time.time(),
                                             "worker_id":shard.worker_id,"fence_token":dynamic.fence_token,
                                             "scope":"durably processed batch, not continuity proof"}),ex=45)
                    pipe.execute()
                timings["redis"]+=time.monotonic()-started
                if active_stream==live_stream:
                    latency.observe("live_batch_to_ack",(time.monotonic()-received_mono)*1000)
            # Repair is bounded, paced and AFTER durable processing/ACK.
            # Do not require a fresh tick: that creates a deadlock when every
            # tick is stale and prevents stored candles from restoring readiness.
            if repair_targets and time.monotonic()>=repair_at:
                repair_at=time.monotonic()+1
                repair_started=time.monotonic()
                if not maintenance_allowed(bus.xlen(live_stream),pressure_limit):
                    deferred_maintenance+=1
                    repair_at=time.monotonic()+2
                else:
                    repair_limit=max(1,int(os.environ.get("RESEARCH_REPAIR_SYMBOLS_PER_CYCLE","8")))
                    repair_budget=max(.02,float(os.environ.get("RESEARCH_REPAIR_BUDGET_SECONDS",".25")))
                    repair_cursor,repaired_series=repair_candle_cycle(
                        features,candle_store,repair_targets,feature_frames,retry_at,
                        repair_cursor,repair_limit,repair_budget,time.time())
                    warm_recovered+=repaired_series
                    if repaired_series:
                        log.info("FRAME REPAIR | series=%d budget_seconds=%.2f",repaired_series,repair_budget)
                timings["candle"]+=time.monotonic()-repair_started
            if time.monotonic()>=snapshot_at:
                snapshot_at=time.monotonic()+10
                if dirty_symbols and maintenance_allowed(bus.xlen(live_stream),pressure_limit,time.monotonic(),snapshot_deadline):
                    snapshot_deadline=time.monotonic()+60
                    by_symbol={}
                    for (sym,frame),bars in features.history.items():
                        if sym in dirty_symbols and bars: by_symbol.setdefault(sym,[]).append([frame,list(bars)])
                    with bus.pipeline(transaction=False) as pipe:
                        for symbol in dirty_symbols:
                            state=by_symbol.get(symbol,[])
                            if state: pipe.setex(feature_state_key(state_prefix,symbol),state_ttl,json.dumps(state))
                        pipe.execute()
                    dirty_symbols.clear()
            if time.monotonic()>=lease_at:
                if not leases.renew():
                    raise RuntimeError("Partition lease lost")
                lease_at=time.monotonic()+min(10,leases.ttl/3)
            if time.monotonic()-last>=60:
                window=time.monotonic()-last
                write_heartbeat(bus,shard,now=time.time())
                if not leases.renew():
                    log.error("Partition lease renew failed; stopping consumer")
                    break
                # xlen is total retained history, not outstanding work. Report
                # consumer pending and the live lane separately so health checks
                # cannot mistake the 16m historical archive for live lag.
                try:
                    pending_info=bus.xpending(stream,group)
                    pending_count=int(pending_info.get("pending",0)) if isinstance(pending_info,dict) else int(pending_info[0])
                except Exception:
                    pending_count=-1
                live_pending_info=bus.xpending(live_stream,live_group)
                live_pending_count=int(live_pending_info.get("pending",0)) if isinstance(live_pending_info,dict) else int(live_pending_info[0])
                history_depth=bus.xlen(stream)
                live_depth=bus.xlen(live_stream)
                live_oldest=bus.xrange(live_stream,count=1)
                live_lag=max(0,time.time()-float(live_oldest[0][1]["ts"])) if live_oldest else 0
                log.info("EXECUTION | processed=%d | history_retained=%d | history_pending=%d | live_retained=%d | active_scanners=%d | sleeping_scanners=%d | catalog_scanners=%d",count,history_depth,pending_count,live_depth,len(dynamic.routing_index.specs),len(dynamic.scan_sleeping),len(dynamic.catalog))
                oldest=bus.xrange(stream,count=1)
                lag=max(0,time.time()-float(oldest[0][1]["ts"])) if oldest else 0
                rate=count/window if window>0 else 0
                stage={k:round(v,2) for k,v in timings.items()}
                live_unread=group_backlog(bus,live_stream,live_group)
                history_unread=group_backlog(bus,stream,group) if history_replay_enabled else None
                latency_summary=latency.snapshot()
                log.info("ENGINE LATENCY | worker=%d live_unread=%s live_pending=%d history_unread=%s percentiles=%s",shard.worker_id,live_unread,live_pending_count,history_unread,latency_summary)
                # Clock samples diagnose timestamp drift; never use them to
                # relax the exchange-timestamp entry freshness gate.
                from execution_metrics import redis_clock_calibration
                try:
                    before=time.time()
                    seconds,micros=book_bus.time()
                    clock_sample=redis_clock_calibration(before,seconds+micros/1e6,time.time())
                except Exception:
                    clock_sample=None
                log.info("ENGINE CLOCK | worker=%d redis_calibration=%s",shard.worker_id,clock_sample)
                log.info("ENGINE MAINTENANCE | deferred_repairs=%d live_batch_limit=%d pressure_limit=%d",deferred_maintenance,live_batch_limit,pressure_limit)
                deferred_maintenance=0
                log.info("PERFORMANCE | rate=%.1f/s | oldest_event_age=%.1fs | stage_seconds=%s",rate,lag,stage)
                now=time.time()
                from research_checkpoint import exit_health
                try:
                    exit_report=exit_health(dynamic.db,now,shard.worker_id,shard.worker_count)
                    exit_report["observations"]=dict(dynamic.exit_observations)
                    log.info("PAPER EXIT HEALTH | worker=%d %s",shard.worker_id,json.dumps(exit_report))
                    dynamic.exit_observations.clear()
                except Exception:
                    log.exception("PAPER EXIT HEALTH FAILED")
                    exit_report={"status":"unavailable"}
                readiness=readiness_snapshot(features,now)
                # Count actual backup selections during this metrics window.
                # Do not re-validate against the moving clock here: that caused
                # valid fallback usage to be reported as zero.
                backup_ready={}
                for _sym,frame in list(BACKUP_CANDLE_KEYS):
                    frame_key=str(frame)
                    backup_ready[frame_key]=backup_ready.get(frame_key,0)+1
                log.info("INDICATOR READINESS | %s | backup_source_ready=%s",readiness,backup_ready)
                evaluations=dynamic.entry_evaluations_total-last_entry_evaluations
                last_entry_evaluations=dynamic.entry_evaluations_total
                venue_now=bus.get("shortedge:active_venue") or "NONE"
                eligible_now=bus.get("shortedge:eligible_symbols")
                eligible_count=len(json.loads(eligible_now)) if eligible_now else 0
                log.info("ENTRY SCANNER HEALTH | venue=%s eligible=%d entry_ticks=%d evaluations=%d active_scanners=%d",venue_now,eligible_count,entry_ticks,evaluations,len(dynamic.routing_index.specs))
                if dynamic.routing_index.specs and (not eligible_count or not entry_ticks or not evaluations):
                    log.warning("ENTRY SCANNER DEGRADED | venue=%s eligible=%d entry_ticks=%d evaluations=%d",venue_now,eligible_count,entry_ticks,evaluations)
                log.info("ENTRY FRESHNESS | suppressed_ticks=%d | skipped_inactive_symbols=%d",stale_entries,skipped_symbols)
                log.info("CANDLE RECOVERY | refreshed_series=%d",warm_recovered)
                if time.monotonic()>=history_trim_at and pending_count==0:
                    history_trim_at=time.monotonic()+300
                    removed=bus.xtrim(stream,maxlen=history_maxlen,approximate=True)
                    if removed: log.info("HISTORY STREAM TRIM | stream=%s removed=%d maxlen=%d",stream,removed,history_maxlen)
                capacity_summary=dynamic.capacity.summary()
                last_metrics={"queue_depth":live_depth,"live_unread":live_unread,"history_unread":history_unread,"history_mode":"replay" if history_replay_enabled else "retained_archive","latency":latency_summary,"live_pending":live_pending_count,"history_pending":pending_count,"history_retained":history_depth,"live_retained":live_depth,"live_oldest_event_age_s":round(live_lag,2),"oldest_event_age_s":round(lag,2),"throughput_eps":round(rate,1),
                    "active_scanners":len(dynamic.routing_index.specs),"sleeping_scanners":len(dynamic.scan_sleeping),"catalog_scanners":len(dynamic.catalog),"stage_seconds":stage,"indicator_readiness":readiness,
                    "entry_ticks":entry_ticks,"entry_evaluations":evaluations,"eligible_markets":eligible_count,"active_venue":venue_now,"entry_suppressed_ticks":stale_entries,"skipped_inactive_symbol_ticks":skipped_symbols,
                    "candle_refreshes":warm_recovered,"research_capacity":capacity_summary,"paper_exit_health":exit_report,
                    "worker_shard":{"worker_id":shard.worker_id,"worker_count":shard.worker_count,"stream":stream},
                    "partition_lease":read_lease_status(dynamic.db,partition_id)}
                try:
                    from execution_metrics import write_metrics
                    write_shard_metrics(bus,shard.worker_id,last_metrics,now=now)
                    # Legacy singleton remains a shard-zero view, not a global total.
                    if shard.worker_id==0:write_metrics(worker.db,last_metrics,now=now,initialize=False)
                except Exception as exc:
                    log.warning("METRICS PERSIST | failed=%s",exc)
                latency.clear()
                BACKUP_CANDLE_KEYS.clear()
                entry_ticks=0
                stale_entries=0
                skipped_symbols=0
                warm_recovered=0
                count=0
                timings=dict.fromkeys(timings,0.)
                last=time.monotonic()
    finally:
        try:
            leases.release()
            log.info("Partition lease released | partition=%s",partition_id)
        except Exception:
            log.exception("Partition lease release failed; expiry will recover ownership")
        candle_store.close()
        recorder.close()
        worker.paper.account.db.close()
        dynamic.db.close()
        book_bus.close()
        bus.close()
        guard.close()
if __name__=="__main__":
    from logging_setup import configure
    configure()
    main()
