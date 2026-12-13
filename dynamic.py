"""Paper-only dynamic execution; unavailable features never trigger entries."""
import json
import hashlib
import operator
import logging
import os
import time
from collections import defaultdict
log=logging.getLogger(__name__)
from universal import UniversalLedger
from factory import validate
from research_routing import StrategyRoutingIndex
from research_features import FeatureDependencyGraph
from research_capacity import ResearchCapacityManager
from research_scanner_schedule import global_entry_blocks

OPS={">":operator.gt,">=":operator.ge,"<":operator.lt,"<=":operator.le}

def direction(spec,features):
    validate(spec)
    matches=[]
    for side,rules in spec["entries"].items():
        if all((r["feature"],r["frame"]) in features and OPS[r["op"]](features[r["feature"],r["frame"]],r["value"]) for r in rules):
            matches.append(side)
    return matches[0] if len(matches)==1 else None

def compile_entries(spec):
    validate(spec)
    return tuple((side,tuple(((r["feature"],r["frame"]),OPS[r["op"]],r["value"]) for r in rules)) for side,rules in spec["entries"].items())

def compiled_direction(entries,features):
    matches=[side for side,rules in entries if all(key in features and op(features[key],value) for key,op,value in rules)]
    return matches[0] if len(matches)==1 else None

def matches_rules(rules,features):
    return all((r["feature"],r["frame"]) in features and OPS[r["op"]](features[r["feature"],r["frame"]],r["value"]) for r in rules)

def market_regimes(features,ts):
    """Conservative multi-label gate; missing context fails open."""
    labels=set()
    ready=False
    for frame in (60,300,900,3600):
        end=features.get(("_bar_end",frame),-1)
        if not 0<=ts-end<frame: continue
        ret=features.get(("return_pct",frame))
        rsi=features.get(("rsi",frame))
        atr=features.get(("atr_pct",frame))
        ema=features.get(("ema_distance",frame))
        if None in (ret,rsi,atr,ema): continue
        ready=True
        threshold=max(.15,atr*.5)
        if ret>=threshold or ema>=threshold: labels.add("bullish")
        if ret<=-threshold or ema<=-threshold: labels.add("bearish")
        if rsi<=30: labels.add("oversold")
        if rsi>=70 or ret>=max(1,atr*2): labels.add("pumped")
        if features.get(("volume_ratio",frame),0)>=1.8 or features.get(("bull_sweep",frame),0) or features.get(("bear_sweep",frame),0): labels.add("activity")
        width=features.get(("bollinger_width",frame))
        if width is not None and .2<=width<=1: labels.add("compression")
    return labels if ready else {"warming"}

def eligible_sides(regimes):
    if regimes & {"warming","activity","compression"}:
        return {"long","short"}
    sides=set()
    if regimes & {"bullish","oversold","pumped"}: sides.add("long")
    if regimes & {"bearish","pumped","oversold"}: sides.add("short")
    return sides

def opportunity_score(features,ts):
    score=0.
    for frame in (60,300,900,3600):
        end=features.get(("_bar_end",frame),-1)
        if not 0<=ts-end<frame: continue
        ret=abs(features.get(("return_pct",frame),0))
        atr=max(.15,features.get(("atr_pct",frame),.15))
        volume=features.get(("volume_ratio",frame),1)
        score=max(score,min(50,20*ret/atr)+min(30,10*max(0,volume-1))+min(20,abs(features.get(("rsi",frame),50)-50)*.4))
    return round(score,2)

def stateless_rule_signature(compiled,features):
    """Exactly the inputs consumed by compiled_direction; no time bucketing."""
    return tuple((key in features,features.get(key)) for _,rules in compiled for key,_,_ in rules)

def cache_unmatched_pump(cache,key,signature,limit=8192):
    if key not in cache and len(cache)>=limit:
        cache.pop(next(iter(cache)))
    cache[key]=signature

def diagnostic_due(cache,key,state,now,interval=30,limit=4096):
    """Log state transitions immediately; bound repeated diagnostics and memory."""
    previous=cache.get(key)
    if previous is not None and previous[0]==state and now-previous[1]<interval:
        return False
    if key not in cache and len(cache)>=limit:
        cache.pop(next(iter(cache)))
    cache[key]=(state,now)
    return True

class DynamicWorker:
    def __init__(self,path,notional=100,buffered=False):
        self.ledger=UniversalLedger(path)
        self.db=self.ledger.db
        self.notional=notional
        self.buffered=buffered
        self.marks={}
        self.sequence_observer=None
        self.book_lookup=lambda symbol:None
        self.native_book_lookup=lambda symbol,ts:None
        self.native_contract_lookup=lambda symbol:None
        self.native_accounts=set()
        self.native_seen={}
        self.native_wait_reasons={}
        self.pump_diagnostics={}
        self.pump_unmatched={}
        self.pump_cached_skips=0
        self.dirty_prices={}
        self.dirty_excursions={}
        self.open_cache={}
        self.pending_cache={}
        self.flush_at=time.monotonic()
        self.catalog={}
        self.compiled={}
        self.clocks={}
        self.dirty_clocks={}
        self.frame_index=defaultdict(set)
        self.routing_index=StrategyRoutingIndex()
        self.scan_sleeping={}
        self.reverse_scanner={}
        self.reverse_report_at=0
        self.reverse_activity={}
        self.cohort_activity={}
        self.cohort_status={}
        self.cohort_report_at=0
        self.reverse_signals={}
        self.scanner_frames=()
        self.reverse_created={}
        self.capacity=ResearchCapacityManager(self.db)
        self.lease_holder=None
        self.fence_token=0
        from factory import FRAMES, ensure_schema
        ensure_schema(self.db)
        self.needed_feature_frames=set(FRAMES)
        self.last_bars={}
        self.refresh_at=0
        self.entry_evaluations_total=0
        self.regime_counts=defaultdict(int)
        self.opportunities={}
        self.report_at=time.monotonic()
        self.db.executescript("""
        CREATE TABLE IF NOT EXISTS dynamic_active(id TEXT PRIMARY KEY, definition TEXT NOT NULL);
        CREATE TABLE IF NOT EXISTS dynamic_pending(id TEXT PRIMARY KEY, account_id TEXT NOT NULL, symbol TEXT NOT NULL, side TEXT NOT NULL, ts REAL NOT NULL, UNIQUE(account_id,symbol));
        CREATE TABLE IF NOT EXISTS dynamic_sequence(account_id TEXT NOT NULL,symbol TEXT NOT NULL,side TEXT NOT NULL,stage INTEGER NOT NULL,started REAL NOT NULL,last_ts REAL NOT NULL,PRIMARY KEY(account_id,symbol,side));
        CREATE TABLE IF NOT EXISTS research_prices(symbol TEXT PRIMARY KEY, ts REAL NOT NULL, price REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS dynamic_signal_clock(account_id TEXT NOT NULL,symbol TEXT NOT NULL,bar_ts REAL NOT NULL,PRIMARY KEY(account_id,symbol));
        CREATE TABLE IF NOT EXISTS dynamic_marks(symbol TEXT PRIMARY KEY, ts REAL NOT NULL);
        CREATE TABLE IF NOT EXISTS research_entry_context(id TEXT PRIMARY KEY, context TEXT NOT NULL);
        """)
        self.db.execute("CREATE INDEX IF NOT EXISTS dynamic_pending_symbol ON dynamic_pending(symbol)")
        self.db.execute("CREATE INDEX IF NOT EXISTS research_open_symbol ON research_positions(symbol,account_id) WHERE exit_ts IS NULL")
        from cohort_scan import ensure_schema as ensure_cohort_schema
        ensure_cohort_schema(self.db)
        from research_position_excursions import ensure_schema
        ensure_schema(self.db)
        from native_paper import ensure as ensure_native
        ensure_native(self.db)
        self.db.commit()
    def flush_prices(self):
        if not self.dirty_prices and not self.dirty_clocks and not self.dirty_excursions: return
        with self.db:
            from research_position_excursions import write_excursions
            write_excursions(self.db,self.dirty_excursions)
            rows=sorted(self.dirty_prices.items())
            for start in range(0,len(rows),250):
                chunk=rows[start:start+250]
                self.db.execute("INSERT INTO research_prices VALUES "+",".join(["(?,?,?)"]*len(chunk))+" ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts,price=excluded.price WHERE excluded.ts>=research_prices.ts",tuple(v for symbol,(ts,price) in chunk for v in (symbol,ts,price)))
                self.db.execute("INSERT INTO dynamic_marks VALUES "+",".join(["(?,?)"]*len(chunk))+" ON CONFLICT(symbol) DO UPDATE SET ts=excluded.ts WHERE excluded.ts>=dynamic_marks.ts",tuple(v for symbol,(ts,price) in chunk for v in (symbol,ts)))
            clocks=sorted(self.dirty_clocks.items())
            for start in range(0,len(clocks),250):
                chunk=clocks[start:start+250]
                self.db.execute("INSERT INTO dynamic_signal_clock VALUES "+",".join(["(?,?,?)"]*len(chunk))+" ON CONFLICT(account_id,symbol) DO UPDATE SET bar_ts=excluded.bar_ts WHERE excluded.bar_ts>dynamic_signal_clock.bar_ts",tuple(v for (account,symbol),ts in chunk for v in (account,symbol,ts)))
        self.dirty_excursions.clear()
        self.dirty_clocks.clear()
        self.dirty_prices.clear()
        self.flush_at=time.monotonic()
    def positions(self,symbol):
        if not self.buffered or symbol not in self.open_cache:
            rows=self.db.execute("""
                SELECT p.*, r.leverage AS risk_leverage, s.definition AS strategy_definition
                FROM research_positions p
                LEFT JOIN research_position_risk r ON r.id=p.id
                LEFT JOIN strategy_registry s ON s.id=p.account_id
                WHERE p.symbol=? AND p.exit_ts IS NULL
                """,(symbol,)).fetchall()
            positions=[]
            for row in rows:
                position=dict(row)
                definition=position.pop("strategy_definition")
                position["management"]=json.loads(definition).get("management",{}) if definition else {}
                positions.append(position)
            self.open_cache[symbol]=positions
        return self.open_cache[symbol]
    def pending(self,symbol):
        if not self.buffered or symbol not in self.pending_cache:
            self.pending_cache[symbol]=self.db.execute("SELECT * FROM dynamic_pending WHERE symbol=?",(symbol,)).fetchall()
        return self.pending_cache[symbol]
    def refresh_catalog(self):
        now=time.monotonic()
        if now<self.refresh_at: return
        catalog={}
        index=defaultdict(set)
        # Entry slots are for accounts that can still take entries. Position
        # monitoring continues independently of admission.
        # Resume only paused strategies currently in the top leaderboard.
        # This is opt-in and leaves every other pause untouched.
        resume_raw=os.environ.get("RESEARCH_AUTO_RESUME_TOP_LEADERBOARD","0")
        if resume_raw.isdigit() and int(resume_raw)>0:
            top=int(resume_raw)
            top_rows=self.db.execute("""
                SELECT d.id FROM dynamic_active d JOIN research_accounts a ON a.id=d.id
                WHERE a.initial_balance=1000
                  AND NOT EXISTS (
                    SELECT 1 FROM strategy_registry r
                    WHERE r.parent_id=d.id AND r.definition LIKE ?
                  )
                ORDER BY (a.balance/a.initial_balance) DESC,d.id ASC LIMIT ?
            """,('%"reverse_of"%',top)).fetchall()
            top_ids=[r["id"] for r in top_rows]
            if top_ids:
                placeholders=",".join("?" for _ in top_ids)
                with self.db:
                    resumed=self.db.execute("DELETE FROM research_paused WHERE id IN ("+placeholders+")",tuple(top_ids)).rowcount
                if resumed:
                    log.info("Auto-resumed paused leaderboard strategies | top=%d resumed=%d",top,resumed)
        limit_raw=os.environ.get("RESEARCH_ACTIVE_STRATEGY_LIMIT","")
        limit=int(limit_raw) if limit_raw.isdigit() else 0
        reverse_rows=self.db.execute("""
            SELECT s.id,s.parent_id,s.created_ts,
                   CASE WHEN d.id IS NOT NULL THEN 1 ELSE 0 END AS registered,
                   CASE WHEN p.id IS NOT NULL THEN 1 ELSE 0 END AS paused,
                   CASE WHEN r.id IS NOT NULL THEN 1 ELSE 0 END AS retired,
                   CASE WHEN a.id IS NOT NULL THEN 1 ELSE 0 END AS funded
            FROM strategy_registry s
            LEFT JOIN dynamic_active d ON d.id=s.id
            LEFT JOIN research_paused p ON p.id=s.id
            LEFT JOIN research_retired r ON r.id=s.id
            LEFT JOIN research_accounts a ON a.id=s.id
            WHERE s.parent_id IS NOT NULL AND s.definition LIKE ?
            """,('%"reverse_of"%',)).fetchall()
        self.reverse_created={r["id"]:r["created_ts"] for r in reverse_rows}
        rows=self.db.execute("""
            SELECT d.*, p.id AS paused_id, a.initial_balance,
                   a.balance, coalesce(s.created_ts,0) AS registered_at
            FROM dynamic_active d
            LEFT JOIN research_paused p ON p.id=d.id
            LEFT JOIN research_retired r ON r.id=d.id
            LEFT JOIN strategy_registry s ON s.id=d.id
            LEFT JOIN research_accounts a ON a.id=d.id
            WHERE r.id IS NULL
            ORDER BY coalesce(s.created_ts,0),d.id
            """).fetchall()
        # Dedicated pump-watch strategies must remain visible to the scanner;
        # otherwise a full catalogue can silently choose older generic
        # strategies and leave pump candidates with no executable consumer.
        def catalogue_priority(row):
            try:
                is_pump=json.loads(row["definition"]).get("execution",{}).get("market")=="pump_swings"
            except (TypeError,ValueError):
                is_pump=False
            return (0 if is_pump else 1, coalesce_created(row), row["id"])
        def coalesce_created(row):
            return float(row["registered_at"] or 0)
        rows.sort(key=catalogue_priority)
        # The dedicated button requests five sniper variants. Older repeated
        # batches may leave more pump definitions in the database; keep only
        # five in the active entry catalogue while continuing to monitor any
        # existing positions through the ledger.
        limited_rows=[]
        pump_seen=0
        for row in rows:
            try:
                is_pump=json.loads(row["definition"]).get("execution",{}).get("market")=="pump_swings"
            except (TypeError,ValueError):
                is_pump=False
            if is_pump:
                if pump_seen>=5:
                    continue
                pump_seen+=1
            limited_rows.append(row)
        rows=limited_rows
        from cohort_scan import cohort_rows,publish_status
        cohort=cohort_rows(self.db)
        cohort_ids={row["id"] for row in cohort}
        from research_routing import spec_frames
        from research_scanner_schedule import prioritize_reversals
        definitions={}
        for row in rows:
            if row["paused_id"] is None:
                spec=json.loads(row["definition"])
                definitions[row["id"]]=(spec,tuple(sorted(spec_frames(spec))))
        checked=time.time()
        reverse_blocks=global_entry_blocks(self.db,{
            sid:definitions[sid] for sid in self.reverse_created if sid in definitions
        },checked)
        priority={}
        borrowed=[]
        if limit:
            pin_raw=os.environ.get("RESEARCH_ACTIVE_LEADERBOARD_PIN","0")
            pin=min(limit,int(pin_raw)) if pin_raw.isdigit() else 0
            chosen,priority,borrowed=prioritize_reversals(
                self.db, rows, definitions, reverse_rows, reverse_blocks, limit, pin, checked, priority_ids=cohort_ids
            )
        else:
            chosen=list(definitions)
        catalog={sid:definitions[sid] for sid in chosen}
        for sid,(_,frames) in catalog.items():
            for frame in frames:
                index[frame].add(sid)
        needed=set()
        for spec,frames in catalog.values():
            needed.update(frames)
            atr_frame=spec.get("management",{}).get("atr_frame")
            if atr_frame is not None:
                needed.add(atr_frame)
        from factory import FRAMES
        needed.update((60,300,900,3600,14400,86400))
        needed &= FRAMES
        if needed:
            self.needed_feature_frames=needed
        # Refresh admission once per catalogue interval, rather than on every
        # symbol/bar.  The ledger still makes all fill-time admission decisions.
        self.capacity.sync_catalog(catalog, reconcile_excluded=True, displaced=borrowed)
        sleeping=global_entry_blocks(self.db,catalog,checked)
        states=self.capacity.states_of(catalog.keys())
        for account,(state,_) in states.items():
            if state=="awaiting_capacity":
                sleeping[account]="awaiting_capacity"
        catalog_changed=catalog!=self.catalog
        schedule_changed=sleeping!=self.scan_sleeping
        if catalog_changed:
            self.compiled={account:compile_entries(spec) for account,(spec,_) in catalog.items()}
            self.last_bars.clear()
        if catalog_changed or schedule_changed:
            self.pump_unmatched.clear()
            routed={account:definition for account,definition in catalog.items() if account not in sleeping}
            self.routing_index=StrategyRoutingIndex.from_catalog(routed)
            self.scanner_frames=tuple({frozenset(frames) for _,frames in routed.values()})
            reasons={}
            for reason in sleeping.values(): reasons[reason]=reasons.get(reason,0)+1
            log.info("SCANNER SCHEDULE | catalog=%d active=%d sleeping=%d reasons=%s",
                     len(catalog),len(routed),len(sleeping),reasons)
        if catalog_changed and priority:
            log.info("REVERSE ADMISSION | assignments=%s lent_slots=%s limit=%d",
                     {sid[:12]: kind for sid,kind in priority.items()},
                     [sid[:12] for sid in borrowed],limit)
        from research_reverse import publish_scanner_status
        publish_scanner_status(self, reverse_rows, catalog, {**reverse_blocks, **sleeping})
        publish_status(self,cohort,catalog,sleeping)
        self.catalog=catalog
        from native_paper import enabled as native_enabled
        self.native_accounts={r[0] for r in self.db.execute("SELECT id FROM native_paper_accounts")}
        self.native_seen={id:t for id,t in self.native_seen.items() if time.time()-t<=60}
        self.native_wait_reasons={id:reason for id,reason in self.native_wait_reasons.items() if id in self.native_seen}
        self.scan_sleeping=sleeping
        self.frame_index=index
        self.refresh_at=now+5
    def activate(self,id,spec):
        validate(spec)
        self.ledger.account(id)
        with self.db:
            self.db.execute("INSERT INTO dynamic_active VALUES(?,?) ON CONFLICT(id) DO NOTHING",(id,json.dumps(spec)))
        self.refresh_at=0
    def sequential_direction(self,account,symbol,ts,spec,features):
        if "sequence" not in spec:
            return direction(spec,features)
        ready=[]
        with self.db:
            for side,stages in spec["sequence"].items():
                row=self.db.execute("SELECT * FROM dynamic_sequence WHERE account_id=? AND symbol=? AND side=?",(account,symbol,side)).fetchone()
                if row and ts<=row["last_ts"]: continue
                if row and ts-row["started"]>spec["sequence_timeout"]:
                    self.db.execute("DELETE FROM dynamic_sequence WHERE account_id=? AND symbol=? AND side=?",(account,symbol,side))
                    row=None
                stage=row["stage"] if row else 0
                rules=stages[stage] if stage<len(stages) else spec["entries"][side]
                event_times=[features.get(("_bar_end",r["frame"]),-1) for r in rules]
                if not event_times or min(event_times)<0 or (row and max(event_times)<=row["last_ts"]): continue
                event_ts=max(event_times)
                if stage<len(stages):
                    if matches_rules(stages[stage],features):
                        self.db.execute("""INSERT INTO dynamic_sequence VALUES(?,?,?,?,?,?)
                            ON CONFLICT(account_id,symbol,side) DO UPDATE SET stage=excluded.stage,started=excluded.started,last_ts=excluded.last_ts""",
                            (account,symbol,side,stage+1,row["started"] if row else ts,event_ts))
                elif matches_rules(spec["entries"][side],features):
                    ready.append(side)
            for side in ready:
                self.db.execute("DELETE FROM dynamic_sequence WHERE account_id=? AND symbol=? AND side=?",(account,symbol,side))
        return ready[0] if len(ready)==1 else None
    def monitor_positions(self,symbol,ts,price,bar_high=None,bar_low=None,trade_id=None,recovered=False):
        # A trade tick is the most precise observation.  When the feed provides
        # a completed/in-progress OHLC range, use it as well so a stop or target
        # touched between two emitted ticks cannot be silently missed.
        high = price if bar_high is None else max(price, bar_high)
        low = price if bar_low is None else min(price, bar_low)
        for p in self.positions(symbol):
            if ts<=p["entry_ts"]: continue
            long=p["side"]=="long"
            from research_position_excursions import excursion_values, write_excursions
            excursion=excursion_values(p["side"],float(p["entry"]),high,low)
            if excursion is not None:
                previous=self.dirty_excursions.get(p["id"],(0.,0.))
                self.dirty_excursions[p["id"]]=tuple(max(a,b) for a,b in zip(previous,excursion))
                if not self.buffered:
                    write_excursions(self.db,{p["id"]:self.dirty_excursions.pop(p["id"])})
            stop_hit = low<=p["stop"] if long else high>=p["stop"]
            target_hit = high>=p["target"] if long else low<=p["target"]
            # If both levels occur in one OHLC range, choose the stop first;
            # without tick ordering this is the conservative, non-optimistic
            # assumption for paper performance.
            reason="stop" if stop_hit else "target" if target_hit else "expiry" if ts>=p["expires"] else None
            from universal import simulated_liquidation_price
            if p["risk_leverage"] is not None:
                boundary=simulated_liquidation_price(p["entry"],p["side"],p["risk_leverage"])
                if (low<=boundary if long else high>=boundary): reason="simulated_liquidation"
            if reason:
                if reason=="stop": trigger=p["stop"]
                elif reason=="target": trigger=p["target"]
                elif reason=="simulated_liquidation": trigger=boundary
                else: trigger=price
                level=trigger
                # Preserve adverse gaps while avoiding an optimistic fill when
                # a range touched a level and the last tick moved back.
                if long:
                    trigger=min(trigger,price) if reason in ("stop","simulated_liquidation") else min(trigger,price) if reason=="target" else price
                    fill=trigger*.9995
                else:
                    trigger=max(trigger,price) if reason in ("stop","simulated_liquidation") else max(trigger,price) if reason=="target" else price
                    fill=trigger*1.0005
                if p["id"] in self.dirty_excursions:
                    write_excursions(self.db,{p["id"]:self.dirty_excursions[p["id"]]})
                    self.dirty_excursions.pop(p["id"])
                evidence={"symbol":symbol,"ts":ts,"price":price,"trigger":level,"exchange_trade_id":trade_id,"recovered":recovered,"bar_high":bar_high,"bar_low":bar_low,"book":self.book_lookup(symbol)}
                if p["account_id"] in self.native_accounts:
                    from native_paper import quote,depth_vwap,SLIPPAGE
                    book=self.native_book_lookup(symbol,ts)
                    q=quote(book,symbol,ts,"short" if long else "long",price)
                    vwap=depth_vwap(q[1],p["qty"]) if q else None
                    if vwap is not None:
                        fill=min(fill,vwap*(1-SLIPPAGE),q[0]) if long else max(fill,vwap*(1+SLIPPAGE),q[0])
                    evidence.update(book=book,native_policy=True,local_event_id=trade_id,exchange_trade_id=None,native_exit_depth="sampled" if vwap is not None else "unverified")
                close_started=time.monotonic()
                closed=self.ledger.close(p["id"],ts,fill,fill*p["qty"]*.0006,0,reason,price_evidence=evidence,expected_position=p)
                if closed:
                    # An account capped by open positions can scan again.
                    self.refresh_at=0
                    log.info("PAPER EXIT | id=%s strategy=%s symbol=%s reason=%s observed=%.10g fill=%.10g",p["id"][:12],p["account_id"][:12],symbol,reason,price,fill)
                    log.info("PAPER EXIT LATENCY | id=%s symbol=%s observed_to_commit_ms=%.3f ledger_ms=%.3f recovered=%s native_depth=%s",p["id"][:12],symbol,(time.time()-ts)*1000,(time.monotonic()-close_started)*1000,recovered,evidence.get("native_exit_depth","not_native"))
                self.open_cache.pop(symbol,None)
            else:
                spec=self.catalog.get(p["account_id"])
                management=spec[0].get("management",{}) if spec else p["management"]
                sign=1 if long else -1
                stop=p["stop"]
                trail=management.get("trail_pct")
                trigger=management.get("breakeven_trigger_pct")
                candidates=[stop]
                if trail: candidates.append(price*(1-sign*trail))
                if trigger and sign*(price/p["entry"]-1)>=trigger:
                    # Include entry and exit fees and assumed exit slippage.
                    candidates.append((p["entry"]+sign*p["entry_fee"]/p["qty"])/((1-sign*.0006)*(1-sign*.0005)))
                proposed=max(candidates) if long else min(candidates)
                if sign*(proposed-stop)>0 and sign*(price-proposed)>0:
                    with self.db:
                        self.db.execute("UPDATE research_positions SET stop=? WHERE id=? AND exit_ts IS NULL AND stop=?",(proposed,p["id"],stop))
                    self.open_cache.pop(symbol,None)

    def record_warming(self,symbol,ts,ready_frames,market_ranks):
        from research_routing import market_allowed
        ready=set(ready_frames)
        for account in (self.reverse_scanner.keys() | self.cohort_status.keys()) & self.routing_index.specs.keys():
            spec,frames=self.catalog[account]
            if not market_allowed(spec,symbol,market_ranks):
                self.record_reverse_activity(account,symbol,ts,"market_filter")
                continue
            missing=set(frames)-ready
            if missing:
                self.record_reverse_activity(account,symbol,ts,"warming_frames",
                    ", ".join(f"{frame}s" for frame in sorted(missing)))

    def record_reverse_activity(self,account,symbol,ts,outcome,missing=None):
        if account in self.cohort_status:
            previous=self.cohort_activity.get(account)
            if previous is None or ts>=previous[0]:
                self.cohort_activity[account]=(ts,symbol,outcome,missing)
        created=self.reverse_created.get(account)
        if created is None or ts<created:
            return
        previous=self.reverse_activity.get(account)
        if previous is None or ts>=previous[0]:
            self.reverse_activity[account]=(ts,symbol,outcome,missing)

    def observe(self,symbol,ts,price,features,allow_entries=True,market_ranks=None,reference_lookup=None,bar_high=None,bar_low=None,catalog_refreshed=False,recovery_only=False,trade_id=None,tick_fresh=True,indicator_sources=None):
        def pump_level_for(value):
            """Resolve venue/raw/underscore symbol variants from the ranking payload."""
            ranks=market_ranks or {}
            levels=ranks.get("pump_swing_levels",{})
            direct=levels.get(value)
            if direct:
                return direct
            wanted=str(value).split(":",1)[-1].replace("_","").upper()
            for key, level in levels.items():
                if str(key).split(":",1)[-1].replace("_","").upper()==wanted:
                    return level
            return {}
        def market_allowed(spec):
            mode=spec.get("execution",{}).get("market","all")
            if mode=="all": return True
            if mode=="pump_swings":
                ranks=market_ranks or {}
                if symbol in ranks.get("pump_swings", []) or symbol in ranks.get("pump_swing_levels", {}):
                    return True
                wanted=str(symbol).split(":",1)[-1].replace("_","").upper()
                return any(str(item).split(":",1)[-1].replace("_","").upper()==wanted
                           for item in ranks.get("pump_swings", []))
            for key in ("gainers","losers","volume"):
                if mode.startswith(key): return symbol in (market_ranks or {}).get(key,[])[:int(mode[len(key):])]
            return False
        import math
        if not math.isfinite(ts) or not math.isfinite(price) or price<=0:
            raise ValueError("Invalid tick")
        if not self.buffered or symbol not in self.marks:
            last=self.db.execute("SELECT ts FROM dynamic_marks WHERE symbol=?",(symbol,)).fetchone()
            self.marks[symbol]=last[0] if last else float("-inf")
        if ts<self.marks[symbol]: return
        self.marks[symbol]=ts
        self.dirty_prices[symbol]=(ts,price)
        if not self.buffered or time.monotonic()-self.flush_at>=2: self.flush_prices()
        if not catalog_refreshed:
            self.refresh_catalog()
        self.monitor_positions(symbol,ts,price,bar_high,bar_low,trade_id,recovery_only)
        if self.sequence_observer:self.sequence_observer(symbol,trade_id,ts)
        if recovery_only: return
        pending_due=[p for p in self.pending(symbol) if ts>p["ts"]]
        # Fetch current definitions in bounded batches, not once per signal.
        # Do not rely on the five-second catalogue cache for fill eligibility.
        definitions={}
        # Pump-watch pending signals must be resolved even when the following
        # queued tick is marked stale; otherwise the trigger is lost before a
        # paper fill can be recorded.
        accounts=sorted({p["account_id"] for p in pending_due})
        for offset in range(0,len(accounts),200):
            chunk=accounts[offset:offset+200]
            placeholders=",".join("?" for _ in chunk)
            for row in self.db.execute("SELECT id,definition FROM dynamic_active WHERE id IN ("+placeholders+")",tuple(chunk)).fetchall():
                definitions[row[0]]=json.loads(row[1])
        native_meta={}
        if symbol.startswith("BITUNIX:") and pending_due:
            native_meta={r["id"]:r for r in self.db.execute("SELECT * FROM native_paper_intents WHERE execution_symbol=? AND status=\'pending\'",(symbol,))}
        for p in pending_due:
            spec=definitions.get(p["account_id"])
            if p["id"] in native_meta:
                from native_paper import fill as native_fill,finish as native_finish
                fill_started=time.monotonic()
                outcome=native_fill(self,p,native_meta[p["id"]],spec,symbol,ts,price,tick_fresh,trade_id)
                if outcome=="filled":log.info("NATIVE PAPER LATENCY | id=%s symbol=%s signal_to_commit_ms=%.3f tick_to_commit_ms=%.3f processing_ms=%.3f",p["id"][:12],symbol,(time.time()-p["ts"])*1000,(time.time()-ts)*1000,(time.monotonic()-fill_started)*1000)
                if outcome in ("awaiting_native_tick","awaiting_native_book","awaiting_native_contract","claim_unavailable","wrong_venue"):
                    if self.native_wait_reasons.get(p["id"])!=outcome:
                        self.native_wait_reasons[p["id"]]=outcome
                        log.info("NATIVE PAPER WAIT | id=%s symbol=%s reason=%s tick_age=%.3fs signal_age=%.3fs",p["id"][:12],symbol,outcome,time.time()-ts,ts-p["ts"])
                    continue
                native_finish(self.db,p["id"],outcome)
                self.native_seen.pop(p["id"],None)
                self.native_wait_reasons.pop(p["id"],None)
                self.pending_cache.pop(symbol,None);self.open_cache.pop(symbol,None)
                if outcome=="filled":self.refresh_at=0
                log.info("NATIVE PAPER ENTRY | id=%s strategy=%s symbol=%s outcome=%s signal_age=%.3fs",p["id"][:12],p["account_id"][:12],symbol,outcome,ts-p["ts"])
                continue
            # A native pilot account must never fall through to foreign execution.
            if p["account_id"] in self.native_accounts:
                continue
            max_delay=min(30,max(1,(spec.get("hold_seconds") or 3153600000)*.1)) if spec else 0
            pump_pending=bool(spec and spec.get("execution",{}).get("market")=="pump_swings"
                              and ts-p["ts"]<=30)
            fill_allowed=tick_fresh and (allow_entries or pump_pending)
            outcome="stale_tick" if not fill_allowed else "strategy_unavailable" if not spec else "market_filter" if not market_allowed(spec) else "signal_expired"
            if fill_allowed and spec and market_allowed(spec) and ts-p["ts"]<=max_delay:
                outcome="invalid_risk"
                sign=1 if p["side"]=="long" else -1
                fill=price*(1+sign*.0005)
                stop_pct,target_pct=spec["stop_pct"],spec["target_pct"]
                execution=spec.get("execution",{})
                pump_levels=pump_level_for(symbol)
                pump_swing = execution.get("market")=="pump_swings" and p["side"]=="short"
                if pump_swing:
                    # A pump-watch short is a swing setup, not a generic 3%/6%
                    # intraday trade. Existing pump accounts may pre-date the
                    # pump_target field, so default them safely here as well.
                    execution.setdefault("pump_target", "half_retrace")
                # Pump shorts default to a persistent paper limit entry above
                # the current price. The pending signal remains armed until
                # price reaches the zone or the setup expires.
                pump_limit=(execution.get("market")=="pump_swings"
                    and execution.get("entry_mode","limit")=="limit"
                    and p["side"]=="short"
                    and pump_levels.get("phase")=="slowing")
                limit_entry=float(pump_levels.get("limit_entry",0) or 0)
                if pump_limit and limit_entry>0 and price < limit_entry:
                    if ts-p["ts"] <= 3600:
                        if diagnostic_due(self.pump_diagnostics,("limit",p["id"]),limit_entry,time.monotonic()):
                            log.info("PAPER LIMIT ARMED | strategy=%s symbol=%s entry=%.8g current=%.8g age=%.1fs",p["account_id"][:12],symbol,limit_entry,price,ts-p["ts"])
                        self.record_reverse_activity(p["account_id"],symbol,ts,"limit_wait")
                        continue
                    outcome="limit_expired"
                if pump_limit and limit_entry>0 and price >= limit_entry:
                    fill=limit_entry*(1-0.0005)
                if pump_swing and execution.get("pump_target")=="half_retrace":
                    levels=pump_levels
                    midpoint=float(levels.get("half_retrace_price",0)) if levels else 0
                    target_pct=(fill-midpoint)/fill if midpoint>0 and midpoint<fill else 0
                    if target_pct<=0: outcome="half_retrace_already_reached"
                    peak=float(levels.get("peak",0) or 0) if levels else 0
                    stop_level=float(levels.get("limit_stop",0) or 0) if levels else 0
                    if peak>0:
                        stop_level=max(stop_level,peak*1.035)
                    if stop_level>fill:
                        stop_pct=(stop_level-fill)/fill
                management=spec.get("management",{})
                if "atr_frame" in management:
                    frame=management["atr_frame"]
                    atr=features.get(("atr_pct",frame))
                    end=features.get(("_bar_end",frame),-1)
                    if atr is not None and 0<=ts-end<frame:
                        stop_pct=atr/100*management["atr_stop_multiple"]
                        if not (execution.get("market")=="pump_swings" and execution.get("pump_target")=="half_retrace"):
                            target_pct=atr/100*management["atr_target_multiple"]
                    else:
                        stop_pct=target_pct=0
                        outcome="atr_unavailable"
                execution_symbol=symbol
                evidence={"symbol":symbol,"ts":ts,"price":price,"trigger":limit_entry if pump_limit and limit_entry>0 else None,"exchange_trade_id":trade_id,"recovered":False,"book":self.book_lookup(symbol),"limit_entry":bool(pump_limit and limit_entry>0)}
                if spec.get("execution",{}).get("pricing")=="bitunix":
                    raw=symbol.split(":",1)[-1].replace("_","")
                    ref=reference_lookup(raw) if reference_lookup else None
                    if not ref or not 0<=ts-ref["ts"]<=2 or ref["price"]<=0:
                        stop_pct=target_pct=0
                        outcome="reference_unavailable"
                    else:
                        fill=ref["price"]*(1+sign*.0005)
                        execution_symbol="BITUNIX:"+raw
                        evidence={"symbol":execution_symbol,"ts":ref["ts"],"price":ref["price"],"trigger":None,"book":self.book_lookup(execution_symbol)}
                if 0<stop_pct<1 and 0<target_pct<1:
                    from research_leases import open_claim_key, try_claim
                    if self.lease_holder and not try_claim(self.db,open_claim_key(p["id"]),self.lease_holder,self.fence_token):
                        continue
                    opened=self.ledger.open(p["id"],p["account_id"],execution_symbol,p["side"],ts,fill,self.notional/fill,self.notional*.0006,fill*(1-sign*stop_pct),fill*(1+sign*target_pct),ts+(spec.get("hold_seconds") or 3153600000),execution=spec.get("execution"),price_evidence=evidence)
                    outcome="filled" if opened else "ledger_rejected"
                    if opened:
                        # Re-evaluate position/daily caps before the next batch.
                        self.refresh_at=0
                    self.open_cache.pop(execution_symbol,None)
            log.info("PAPER ENTRY | id=%s strategy=%s symbol=%s outcome=%s signal_age=%.3fs",p["id"][:12],p["account_id"][:12],symbol,outcome,ts-p["ts"])
            self.record_reverse_activity(p["account_id"],symbol,ts,"entry_"+outcome)
            self.open_cache.pop(symbol,None)
            with self.db:
                self.db.execute("DELETE FROM dynamic_pending WHERE id=?",(p["id"],))
            self.pending_cache.pop(symbol,None)
        if not allow_entries: return
        if not catalog_refreshed:
            self.refresh_catalog()
        bars={frame:features.get(("_bar_end",frame)) for frame in self.frame_index}
        previous=self.last_bars.get(symbol,{})
        changed=[frame for frame,value in bars.items() if value is not None and value!=previous.get(frame)]
        self.last_bars[symbol]=bars
        candidates=self.routing_index.route(symbol,changed,market_ranks or {})
        # Pump-watch candidates are event-driven by the dedicated reversal
        # feed. They must not wait for an unrelated strategy indicator bar to
        # change before the paper executor can create the short signal.
        pump_level=pump_level_for(symbol)
        if pump_level.get("phase") in ("top_confirmed", "slowing"):
            # Never bypass the scanner's position/day/capacity sleep state.
            for account,spec in self.routing_index.specs.items():
                execution=spec.get("execution", {})
                if execution.get("market")=="pump_swings" and market_allowed(spec):
                    candidates.add(account)
        # Pure, previously evaluated nonmatching pump rules cannot match
        # until their exact feature inputs change. Stateful sequences and
        # matching rules always follow the normal admission/clock path.
        pump_signatures={}
        for account in tuple(candidates):
            spec=self.catalog[account][0]
            if spec.get("sequence") or spec.get("execution",{}).get("market")!="pump_swings":continue
            key=(account,symbol)
            signature=stateless_rule_signature(self.compiled[account],features)
            pump_signatures[account]=signature
            if key in self.pump_unmatched and self.pump_unmatched[key]==signature:
                candidates.remove(account)
                self.pump_cached_skips+=1
        for account in self.reverse_created.keys() & self.routing_index.candidate_ids(changed):
            if account not in candidates:
                self.record_reverse_activity(account,symbol,ts,"entry_rules_unmatched" if account in pump_signatures else "market_filter")
        if not candidates: return
        regimes=market_regimes(features,ts)
        self.opportunities[symbol]=(ts,opportunity_score(features,ts),sorted(regimes))
        if not hasattr(self,"evaluation_counts"): self.evaluation_counts={}
        
        for regime in regimes or {"inactive"}: self.regime_counts[regime]+=1
        if time.monotonic()-self.report_at>=60:
            log.info("MARKET RADAR | candidate bar events by regime=%s",dict(self.regime_counts))
            log.info("STRATEGY EVALUATIONS | %s",self.evaluation_counts)
            log.info("PUMP RULE CACHE | unchanged_nonmatches_skipped=%d",self.pump_cached_skips)
            self.pump_cached_skips=0
            self.evaluation_counts.clear()
            self.regime_counts.clear()
            self.report_at=time.monotonic()
        occupied={p["account_id"] for p in self.positions(symbol)}
        # One bounded read per candidate batch instead of one per strategy.
        from research_entry_eligibility import entry_blocks
        capacity_states=self.capacity.states_of(candidates)
        # Missing indicator dependencies are symbol-specific. Keep the
        # strategy in the index for other ready symbols, but never send this
        # symbol to the costly per-market admission SQL until it has data.
        def pump_track_for(account):
            spec=self.catalog.get(account,(None,None))[0] or {}
            execution=spec.get("execution",{})
            return execution.get("market")=="pump_swings"

        def pump_override(account):
            spec=self.catalog.get(account,(None,None))[0] or {}
            execution=spec.get("execution",{})
            level=pump_level_for(symbol)
            return (pump_track_for(account) and level.get("phase") in ("top_confirmed","slowing")
                    and execution.get("pump_target","half_retrace") in ("half_retrace","fixed"))
        missing_by_account={
            # All strategies require their declared indicators, including pump tracks.
            account: FeatureDependencyGraph.missing_labels(
                    self.routing_index.features.get(account,set()),features)
            for account in candidates
        }
        eligible_candidates=[account for account in candidates
            if account not in occupied
            and capacity_states.get(account,(None,None))[0] in (None,"active_forward_test","awaiting_indicators")
            and not self.catalog[account][0].get("sequence")
            and not missing_by_account[account]]
        blocked=entry_blocks(self.db,eligible_candidates,self.catalog,symbol,ts)
        for account in sorted(candidates):
            if account in self.native_accounts and not symbol.startswith(("BINANCE:","MEXC:")):continue
            # Feature readiness is symbol-specific.  A strategy may be ready
            # on BTC while (for example) RSI/volume is still warming on one
            # newly listed altcoin.  Do not run the expensive admission and
            # rule-evaluation path for that symbol, and do not mark the whole
            # account as awaiting indicators (that would unnecessarily affect
            # every other market routed to the same strategy).
            missing = missing_by_account[account]
            if missing:
                counts=self.evaluation_counts.setdefault(account[:12],{"evaluated":0,"occupied":0,"stale":0,"missing":0,"no_match":0,"signals":0,"awaiting_capacity":0})
                counts["missing"]+=1
                self.record_reverse_activity(
                    account, symbol, ts, "missing_indicators", ", ".join(sorted(missing))
                )
                continue
            counts=self.evaluation_counts.setdefault(account[:12],{"evaluated":0,"occupied":0,"stale":0,"missing":0,"no_match":0,"signals":0,"awaiting_capacity":0})
            counts["evaluated"]+=1
            self.entry_evaluations_total+=1
            created=self.reverse_created.get(account)
            if created is not None and ts<created:
                continue
            if account in occupied:
                self.record_reverse_activity(account,symbol,ts,"position_open")
                counts["occupied"]+=1
                continue
            state,_=capacity_states.get(account,(None,None))
            if state=="awaiting_capacity":
                counts["awaiting_capacity"]+=1
                continue
            if state not in (None,"active_forward_test","awaiting_indicators"):
                counts["awaiting_capacity"]+=1
                continue
            spec,frames=self.catalog[account]
            # Sequential strategies retain their existing state progression.
            if account in blocked and not spec.get("sequence"):
                reason="sleep_"+blocked[account]
                self.record_reverse_activity(account,symbol,ts,blocked[account])
                counts[reason]=counts.get(reason,0)+1
                continue
            if not market_allowed(spec): continue
            scalp=(spec.get("hold_seconds") or 3153600000)<=300
            times=[features.get(("_bar_end",frame),-1) for frame in frames]
            if any(t<0 or t>ts or ts-t>=frame for frame,t in zip(frames,times)):
                self.record_reverse_activity(account,symbol,ts,"stale_bars")
                counts["stale"]+=1
                continue
            if state=="awaiting_indicators":
                self.capacity.set_state(account,"active_forward_test","indicators_ready")
            # Pump-watch signals are keyed to the live reversal event when
            # indicator bars are cold; using -1 here would make the signal
            # clock reject the candidate before the dedicated trigger runs.
            event=max(times)
            if pump_track_for(account) and pump_level.get("phase") in ("top_confirmed", "slowing"):
                event=ts
            key=(account,symbol)
            if not self.buffered or key not in self.clocks:
                clock=self.db.execute("SELECT bar_ts FROM dynamic_signal_clock WHERE account_id=? AND symbol=?",key).fetchone()
                self.clocks[key]=clock[0] if clock else -1
            if event<=self.clocks[key]: continue
            if self.buffered and not spec.get("sequence"):
                self.dirty_clocks[key]=event
            else:
                with self.db:
                    self.db.execute("INSERT INTO dynamic_signal_clock VALUES(?,?,?) ON CONFLICT(account_id,symbol) DO UPDATE SET bar_ts=excluded.bar_ts",(account,symbol,event))
            self.clocks[key]=event
            side=self.sequential_direction(account,symbol,ts,spec,features) if spec.get("sequence") else compiled_direction(self.compiled[account],features)
            if account in pump_signatures and side!="short":
                cache_unmatched_pump(self.pump_unmatched,(account,symbol),pump_signatures[account])
            # Pump-watch candidates have their own hourly reversal trigger.
            # The reversal phase complements the declared indicator rules.
            execution=spec.get("execution",{})
            pump_level=pump_level_for(symbol)
            pump_phase=pump_level.get("phase")
            pump_track=execution.get("market")=="pump_swings"
            pump_trigger=(pump_track
                and pump_phase in ("top_confirmed","slowing")
                and (execution.get("pump_target","half_retrace") in ("half_retrace","fixed")))
            if pump_track and diagnostic_due(self.pump_diagnostics,("watch",account,symbol),(pump_phase,execution.get("pump_target"),side),time.monotonic()):
                log.info("PUMP WATCH CHECK | strategy=%s symbol=%s phase=%s target=%s rule_side=%s",
                         account[:12],symbol,pump_phase,execution.get("pump_target"),side)
            # The pump phase is an additional gate, never a substitute for
            # the strategy's own entry conditions.
            if pump_track and (not pump_trigger or side!="short"):
                side=None
            if not side:
                self.record_reverse_activity(account,symbol,ts,"entry_rules_unmatched")
                counts["no_match"]+=1
                continue
            counts["signals"]+=1
            id=hashlib.sha256(f"{account}:{symbol}:{ts}:{side}".encode()).hexdigest()
            from research_leases import entry_claim_key, try_claim
            if self.lease_holder and not try_claim(self.db,entry_claim_key(account,symbol,event,side),self.lease_holder,self.fence_token):
                continue
            with self.db:
                if account in self.native_accounts:
                    from native_paper import prepare as native_prepare,native_symbol
                    queued=native_prepare(self.db,id,account,symbol,side,ts,spec,features,time.time())
                    self.pending_cache.pop(native_symbol(symbol),None)
                else:
                    queued=self.db.execute("INSERT INTO dynamic_pending VALUES(?,?,?,?,?) ON CONFLICT DO NOTHING",(id,account,symbol,side,ts)).rowcount
                self.pending_cache.pop(symbol,None)
                if queued:
                    if account in self.reverse_created:
                        self.reverse_signals[account]={"symbol":symbol,"side":side,"ts":ts}
                    self.record_reverse_activity(account,symbol,ts,"signal_"+side)
                    context={"signal_ts":ts,"signal_price":price,"regimes":sorted(regimes),"rules":[{**rule,"observed":features.get((rule["feature"],rule["frame"])),"bar_end":features.get(("_bar_end",rule["frame"]))} for rule in spec["entries"][side]],"sequence_definition":spec.get("sequence",{}).get(side,[])}
                    context["signal_symbol"]=symbol
                    if account in self.native_accounts:context["execution_policy"]="bitunix_native_post_signal"
                    context["signal_exchange_trade_id"]=trade_id
                    context["indicator_source_history"]={str(frame):sorted(indicator_sources.get((symbol,frame),{"unknown"})) for frame in frames} if indicator_sources is not None else {"status":"unknown"}
                    context["indicator_source_note"]="Conservative source history; may include earlier warmup bars no longer in the active window. Not execution venue."
                    self.db.execute("INSERT INTO research_entry_context VALUES(?,?) ON CONFLICT(id) DO NOTHING",(id,json.dumps(context)))
                    log.info("SIGNAL | strategy=%s | symbol=%s | side=%s",account[:12],symbol,side)
