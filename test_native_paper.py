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
    return parse_contract({"symbol":"BTCUSDT","quote":"USDT","basePrecision":4,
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
    assert r["stop"]==pytest.approx(r["entry"]*.98)
    assert r["target"]==pytest.approx(r["entry"]*1.04)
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
