import json
import time
import pytest
from factory import Factory
from dynamic import DynamicWorker
from native_paper import (provision,prepare,fill,expire,summary,is_native,book_at,quote,size_guard,parse_contract,native_symbol)
from live_execution_worker import pending_entry_signals

SPEC={"direction":"long","entries":{"long":[{"feature":"rsi","frame":60,"op":"<","value":30}]},"stop_pct":.02,"target_pct":.04,
      "execution":{"daily_max":0,"max_positions":3,"leverage":10,"risk_pct":.05}}

def setup_pilot(path):
    f=Factory(path);parent=f.register(SPEC,"24/7 top-5 clone of original")
    f.db.execute("UPDATE strategy_registry SET parent_id=? WHERE id=?",(parent,parent));f.db.commit();f.db.close()
    w=DynamicWorker(path);w.activate(parent,SPEC);w.db.close()
    ids=provision(path)
    assert len(ids)==1
    w=DynamicWorker(path);w.refresh_catalog()
    return w,parent,ids[0]

@pytest.fixture
def pilot(tmp_path,monkeypatch):
    monkeypatch.setenv("BITUNIX_NATIVE_PAPER_ENABLED","true")
    w,parent,sid=setup_pilot(str(tmp_path/"native.sqlite"))
    yield w,parent,sid
    w.db.close()

def contract(ts):
    return parse_contract({"symbol":"BTCUSDT","quote":"USDT","basePrecision":4,"quotePrecision":2,
        "minTradeVolume":"0.0001","maxMarketOrderVolume":"100","symbolStatus":"OPEN",
        "isApiSupported":True,"minLeverage":1,"maxLeverage":100},
        [{"symbol":"BTCUSDT","startValue":"0","endValue":"1000000","maintenanceMarginRate":"0.004","leverage":100}],ts)

def book(ts):
    return {"symbol":"BITUNIX:BTCUSDT","source":"BITUNIX_WS_BOOK15","exchange_ts":ts-.2,"received_ts":ts-.1,
            "bids":[[99.99,100]],"asks":[[100.01,100]],"quantity_unit":"provisional_base_amount"}

def queue(w,sid,ts,id="native-trade"):
    spec=w.catalog[sid][0]
    with w.db:
        assert prepare(w.db,id,sid,"BINANCE:BTCUSDT","long",ts,spec,{},ts+.1)
    return spec,w.db.execute("SELECT * FROM dynamic_pending WHERE id=?",(id,)).fetchone(),w.db.execute("SELECT * FROM native_paper_intents WHERE id=?",(id,)).fetchone()

def test_cohort_is_independent_and_idempotent(pilot):
    w,parent,sid=pilot
    assert sid!=parent and is_native(w.db,sid) and not is_native(w.db,parent)
    assert w.catalog[sid][0]["execution"]["pricing"]=="bitunix"
    assert "pricing" not in w.catalog[parent][0]["execution"]
    data=summary(w.db)
    assert len(data["accounts"])==1 and data["accounts"][0]["balance"]==1000
    assert data["accounts"][0]["parent_id"]==parent
    assert pending_entry_signals(w.db,"owner",sid,time.time())==[]
    assert w.db.execute("SELECT COUNT(*) FROM research_positions").fetchone()[0]==0

def test_native_fill_waits_for_committed_intent_and_never_substitutes_venue(pilot,monkeypatch):
    w,parent,sid=pilot
    now=time.time()
    spec,p,meta=queue(w,sid,now-2)
    clock=[now]
    monkeypatch.setattr("native_paper.time.time",lambda:clock[0])
    w.native_contract_lookup=lambda s:contract(now-4)
    w.native_book_lookup=lambda s,ts:book(ts)
    assert fill(w,p,meta,spec,"BINANCE:BTCUSDT",now,100,True,"x")=="wrong_venue"
    assert fill(w,p,meta,spec,"BITUNIX:BTCUSDT",now-1,100,True,"x")=="awaiting_native_tick"
    assert fill(w,p,meta,spec,"BITUNIX:BTCUSDT",now+1,100,False,"x")=="awaiting_native_tick"
    assert fill(w,p,meta,spec,"BITUNIX:BTCUSDT",now+1,100,True,"x")=="awaiting_native_tick"
    clock[0]=now+1.1
    assert fill(w,p,meta,spec,"BITUNIX:BTCUSDT",now+1,100,True,"x")=="filled"
    r=w.db.execute("SELECT * FROM research_positions WHERE id=?",(p["id"],)).fetchone()
    assert r["symbol"]=="BITUNIX:BTCUSDT" and r["entry"]==pytest.approx(100.01*1.0005)
    from native_paper import protection_levels
    stop,target=protection_levels(r["entry"],"long",.02,.04,2)
    assert r["stop"]==pytest.approx(stop)
    assert r["target"]==pytest.approx(target)
    assert w.db.execute("SELECT status FROM native_paper_intents WHERE id=?",(p["id"],)).fetchone()[0]=="filled"
    assert w.db.execute("SELECT COUNT(*) FROM dynamic_pending WHERE id=?",(p["id"],)).fetchone()[0]==0
    assert w.db.execute("SELECT balance FROM research_accounts WHERE id=?",(parent,)).fetchone()[0]==1000
    origin=json.loads(w.db.execute("SELECT payload FROM research_fill_origin WHERE trade_id=? AND leg='entry'",(p["id"],)).fetchone()[0])
    assert origin["local_event_id"]=="x" and origin["signal_symbol"]=="BINANCE:BTCUSDT"
    assert origin["liquidity"]["provisional_units"] is True

def test_native_account_ledger_hard_guard_and_expiry(pilot):
    w,parent,sid=pilot
    now=time.time()
    assert not w.ledger.open("wrong",sid,"BINANCE:BTCUSDT","long",now,100,1,.06,98,104,now+3600,execution=SPEC["execution"])
    spec,p,meta=queue(w,sid,now-2)
    assert expire(w.db,now+60)==1
    assert w.db.execute("SELECT status FROM native_paper_intents WHERE id=?",(p["id"],)).fetchone()[0]=="expired_no_native_evidence"
    assert w.db.execute("SELECT COUNT(*) FROM dynamic_pending").fetchone()[0]==0

def test_contract_depth_spread_and_future_quote_rejection():
    now=1000.;s="BITUNIX:BTCUSDT";b=book(now);c=contract(now-5)
    assert quote(b,s,now,"long",100)[0]==pytest.approx(100.01*1.0005)
    assert quote(b,s,now,"short",100)[0]==pytest.approx(99.99*.9995)
    assert quote({**b,"received_ts":now+.1},s,now,"long",100) is None
    assert quote({**b,"asks":[[101,100]]},s,now,"long",100) is None
    assert quote({**b,"symbol":"BINANCE:BTCUSDT"},s,now,"long",100) is None
    fill_price=quote(b,s,now,"long",100)[0]
    assert size_guard(c,b,"long",1.123456,fill_price,98,10,s,now,100)==1.1234
    assert size_guard(c,{**b,"asks":[[100.01,.1]]},"long",1,fill_price,98,10,s,now,100) is None
    assert size_guard(c,b,"long",1,fill_price,90,20,s,now,100) is None
    assert size_guard({**c,"max_leverage":5},b,"long",1,fill_price,98,10,s,now,100) is None
    assert book_at([b,{**b,"received_ts":now+1}],now)==b
    assert book_at([b],now+4) is None


def test_native_reference_batch_keeps_trade_order_and_coalesces_books():
    import asyncio
    from stream import flush_native_reference, NATIVE_BOOK_TTL
    class Pipe:
        def __init__(self): self.ops=[]
        async def __aenter__(self): return self
        async def __aexit__(self,*args): pass
        def set(self,key,value,ex): self.ops.append(("set",key,value,ex))
        def xadd(self,key,value): self.ops.append(("xadd",key,value))
        async def execute(self): pass
    class Bus:
        def __init__(self): self.pipe=Pipe()
        def pipeline(self,transaction=False):
            assert transaction is False
            return self.pipe
    bus=Bus()
    items=[("book","BTCUSDT","old"),("trade","BTCUSDT","lane",{"ts":99.5,"price":99,"id":"a"}),
           ("book","BTCUSDT","new"),("trade","BTCUSDT","lane",{"ts":99.7,"price":100,"id":"b"}),
           ("trade","ETHUSDT","lane",{"ts":80,"price":5,"id":"c"})]
    asyncio.run(flush_native_reference(bus,items,100))
    ops=bus.pipe.ops
    assert ops[0]==("set","shortedge:native_book:BITUNIX:BTCUSDT","new",NATIVE_BOOK_TTL)
    assert json.loads(ops[1][2])=={"ts":99.7,"price":100}
    assert [op[2]["id"] for op in ops if op[0]=="xadd"]==["a","b","c"]
    assert not any(op[0]=="set" and "ETHUSDT" in op[1] for op in ops)

def test_retaining_books_does_not_relax_evidence_freshness():
    now=1000.
    b=book(now)
    assert book_at([b],now)==b
    assert book_at([b],now+4) is None
    assert book_at([b],now-1) is None
    assert quote(b,"BITUNIX:BTCUSDT",now+4,"long",100) is None


def test_native_guard_reports_exact_reason_without_relaxing_policy():
    now=1000.;s="BITUNIX:BTCUSDT";b=book(now);c=contract(now-5)
    fill_price=quote(b,s,now,"long",100)[0]
    reasons=[]
    def guard(c,b,qty,stop=98,leverage=10):
        return size_guard(c,b,"long",qty,fill_price,stop,leverage,s,now,100,on_reject=reasons.append)
    assert guard(c,b,1.123456)==1.1234 and not reasons
    assert guard(c,b,.00001) is None and reasons[-1]=="quantity_below_minimum"
    assert guard(c,b,101) is None and reasons[-1]=="quantity_above_maximum"
    assert guard(c,{**b,"asks":[[100.01,.1]]},1) is None and reasons[-1]=="insufficient_displayed_depth"
    assert guard(c,{**b,"asks":[[100.01,.1],[100.02,100]]},1) is None and reasons[-1]=="depth_vwap_exceeds_fill"
    assert guard(c,b,1,stop=90,leverage=20) is None and reasons[-1]=="maintenance_margin_buffer"
    assert guard({**c,"max_leverage":5},b,1) is None and reasons[-1]=="contract_unavailable_or_leverage"
    assert guard(c,{**b,"received_ts":now-4},1) is None and reasons[-1]=="book_not_qualified"

def test_native_ledger_reject_reason_correlates_to_intent(pilot,monkeypatch,caplog):
    import logging
    w,parent,sid=pilot
    now=time.time()
    spec,p,meta=queue(w,sid,now-2)
    w.native_seen[p["id"]]=now-1
    w.native_contract_lookup=lambda s:contract(now-4)
    w.native_book_lookup=lambda s,ts:{**book(ts),"asks":[[100.01,.00001]]}
    with caplog.at_level(logging.INFO):
        assert fill(w,p,meta,spec,"BITUNIX:BTCUSDT",now-.1,100,True,"x")=="ledger_rejected"
    assert w.ledger.last_entry_rejection=="insufficient_displayed_depth"
    assert "NATIVE PAPER LEDGER REJECT" in caplog.text
    assert "reason=insufficient_displayed_depth" in caplog.text
    assert not w.db.execute("SELECT 1 FROM research_positions WHERE id=?",(p["id"],)).fetchone()

def test_repeated_rejection_logging_is_periodic(pilot,monkeypatch,caplog):
    import logging
    w,parent,sid=pilot
    clock=[0.]
    monkeypatch.setattr("universal.time.monotonic",lambda:clock[0])
    with caplog.at_level(logging.INFO):
        for t in (0,20,40,60,80):
            clock[0]=t
            w.ledger._log_rejection(sid,"position_limit")
    assert sum("ENTRY REJECTED" in r.message for r in caplog.records)==2

def test_native_candle_parser_preserves_valid_closed_rows():
    from native_paper import parse_chart_candles
    def row(ts,**kw):
        return {"time":ts*1000,"open":"1","high":"2","low":"0.5","close":"1.5","baseVol":"12","type":"LAST_PRICE",**kw}
    payload={"code":0,"data":[row(120),row(60),row(180),row(90),row(0,high="0.1"),row(240,type="MARK_PRICE"),{"time":60000}]}
    rows,rejected,received=parse_chart_candles(payload,60,180)
    assert received==7
    assert [r[0] for r in rows]==[60,120]
    assert rows[0]==(60.,1.,2.,.5,1.5,12.)
    assert rejected=={"incomplete_or_future":1,"invalid_timestamp_or_number":1,"invalid_ohlcv":1,"wrong_price_type":1,"malformed_row":1}
    rows,rejected,_=parse_chart_candles({"code":"0","data":[row(60),row(60,close="1.1"),row(60),row(120)]},60,180)
    assert [r[0] for r in rows]==[120] and rejected["conflicting_duplicate"]==1
    with pytest.raises(ValueError):parse_chart_candles({"code":10001,"data":[]},60,180)

def test_native_chart_candles_use_existing_table_without_ddl(tmp_path):
    from candles import Candles
    from terminal_charts import read_candles
    path=str(tmp_path/"native_chart.sqlite")
    store=Candles(path);store.close()
    store=Candles(path,initialize=False)
    try:
        rows=[(60,1,2,.5,1.5,12),(120,1.5,2,.7,1.2,14)]
        assert store.ingest("BITUNIX:SQDUSDT",60,rows,180)==2
        assert store.ingest("BITUNIX:SQDUSDT",60,rows,180)==0
        assert len(read_candles(store.db,"BITUNIX:SQDUSDT",60,180))==2
        assert not read_candles(store.db,"BINANCE:SQDUSDT",60,180)
    finally:store.close()


def test_native_protection_prices_use_exchange_quote_precision():
    from native_paper import protection_levels
    assert protection_levels(100.06,"long",.02,.04,2)==(98.06,104.07)
    assert protection_levels(100.06,"short",.02,.04,2)==(102.06,96.05)
    assert protection_levels(1.001,"long",.0001,.0001,2) is None
    assert protection_levels(100,"long",.02,.04,None) is None
    assert contract(1000)["quote_precision"]==2
