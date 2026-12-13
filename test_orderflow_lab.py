import math
import json
import time
from datetime import datetime,timezone
import pytest
from orderflow_core import MARKETS,Market,Profile,parse,sessions
from orderflow_risk import assess,contract,depth_fill
from orderflow_clc import evaluate,definitions
from orderflow_store import Store
from orderflow_ui import telegram_summary

def trade(venue="BITUNIX",symbol="BTCUSDT",ts=1000,price=100,qty=1,side="buy",id=None):
    return {"kind":"trade","venue":venue,"symbol":symbol,"ts":ts,"price":price,"qty":qty,"side":side,"id":id}
def book(ts=1000):
    return {"kind":"book","venue":"BITUNIX","symbol":"BTCUSDT","ts":ts,"bids":[[99.99,100]],"asks":[[100.01,100]]}

def test_profile_volume_delta_and_area():
    p=Profile(1)
    for price,q,side in [(99,2,"sell"),(100,6,"buy"),(101,2,"sell")]:p.add(price,q,side)
    x=p.summary(True)
    assert x["poc"]==100 and x["val"]==99 and x["vah"]==100
    assert x["volume"]==10 and x["delta"]==2 and x["vwap"]==100
    assert x["value_area_fraction"]==.8
    assert x["levels"]==[[99.,0.,2.],[100.,6.,0.],[101.,0.,2.]]

def test_footprint_stacks_require_real_comparison_volume():
    p=Profile(1)
    for k in range(100,104):
        p.add(k,1,"sell")
        p.add(k,4,"buy")
    x=p.footprint(3)
    assert x["buy_stack"]==3 and x["sell_stack"]==0
    assert x["delta"]==12

def test_parse_exchange_side_and_no_fake_bitunix_id():
    raw={"ch":"trade","symbol":"BTCUSDT","ts":1775540872598,"data":[
        {"t":"2026-04-07T05:47:52Z","p":"68621.4","v":".7142","s":"buy"},
        {"t":"2026-04-07T05:47:52Z","p":"68621.4","v":".7142","s":"buy"}]}
    a,b=parse("BITUNIX",raw)
    assert a==b and a["id"] is None and a["side"]=="buy"
    raw["symbol"]="DOGEUSDT"
    assert parse("BITUNIX",raw)==[]
    x=parse("BINANCE",{"e":"aggTrade","s":"ETHUSDT","T":1000000,"E":1000100,"a":123,"p":"2000","q":"2","m":True})[0]
    assert x["side"]=="sell" and x["id"]=="123" and x["ts"]==1000

def test_market_preserves_identical_unidentified_trades_and_invalidates_gap():
    m=Market("BITUNIX","BTCUSDT",1)
    assert m.ingest(trade(),1000)
    assert m.ingest(trade(),1000)
    assert m.snapshot(1000)["daily"]["volume"]==2
    assert not m.snapshot(1000)["aggressor_verified"]
    assert m.ingest(book(),1000)
    assert m.snapshot(1000)["book"]["fresh"]
    assert not m.snapshot(1004)["book"]["fresh"]
    assert not m.snapshot(1011)["trade_fresh"]
    m.reset("disconnect")
    assert m.snapshot(1001)["daily"] is None and not m.snapshot(1001)["trade_fresh"]
    with pytest.raises(ValueError):m.ingest(trade(venue="BINANCE"),1000)

def test_binance_monotonic_ids_across_reconnect():
    m=Market("BINANCE","BTCUSDT",1)
    assert m.ingest(trade(venue="BINANCE",id="10"),1000)
    assert not m.ingest(trade(venue="BINANCE",id="10"),1000)
    m.reset("reconnect")
    assert not m.ingest(trade(venue="BINANCE",id="10"),1000)
    assert m.ingest(trade(venue="BINANCE",id="12"),1000)
    assert m.ingest(trade(venue="BINANCE",id="14"),1000)
    x=m.snapshot(1000)
    assert x["daily"]["volume"]==1 and x["last_reset"]=="aggregate_id_gap"

def test_no_profile_from_stale_or_out_of_order_data():
    m=Market("BITUNIX","BTCUSDT",1)
    m.ingest(trade(ts=1000),1000)
    assert not m.ingest(trade(ts=999),1000)
    assert m.snapshot(1000)["daily"] is None
    assert not m.ingest(trade(ts=900),1000)
    assert m.snapshot(1000)["last_reset"]=="stale_or_future_event"

def test_no_false_completed_first_bar():
    m=Market("BITUNIX","BTCUSDT",.1)
    for t in (1001,1020,1080,1140,1200):m.ingest(trade(ts=t),t)
    bars=[b for b in m.snapshot(1200)["closed_bars"] if b["frame"]==60]
    assert not bars[0]["complete"]
    assert all(b["complete"] for b in bars[1:])
    assert evaluate(m.snapshot(1200),1200)["evaluated"]==len(definitions())

def test_london_dst_session():
    a=datetime(2026,1,5,7,30,tzinfo=timezone.utc).timestamp()
    b=datetime(2026,7,6,7,30,tzinfo=timezone.utc).timestamp()
    assert "London" not in sessions(a)
    assert "London" in sessions(b)
    assert "Weekend" in sessions(datetime(2026,7,5,12,tzinfo=timezone.utc).timestamp())

def spec(maxlev=200,maintenance=.001):
    return contract("BTCUSDT",{"symbol":"BTCUSDT","quote":"USDT","basePrecision":4,
        "quotePrecision":2,"minTradeVolume":".0001","maxMarketOrderVolume":"1000",
        "maxLeverage":maxlev,"minLeverage":1,"symbolStatus":"OPEN","isApiSupported":True},
        [{"symbol":"BTCUSDT","startValue":"0","endValue":"1000000","leverage":maxlev,"maintenanceMarginRate":str(maintenance)}],1000)

def test_unsupported_leverage_not_silently_reduced():
    x=spec(125)
    assert x["requested_leverage"]==200 and not x["requested_supported"]
    assert assess(x,"long",100,99,103,1000,.005,1000,None,1000)["reason"]=="unsupported_or_unverified_leverage"

def test_risk_rejects_stop_beyond_liquidation_and_unverified_fees():
    b={"ts":1000,"spread_bps":2,"bids":[[99.99,100]],"asks":[[100.01,100]]}
    args=(spec(),"long",100,99,103,1000,.005,1000,b,1000)
    assert assess(*args)["reason"]=="fee_schedule_unverified"
    assert assess(*args,taker_fee=.0006)["reason"]=="stop_too_close_to_liquidation"

def test_depth_fill_and_risk_sizing():
    assert depth_fill([[100,1],[101,1]],2)==100.5
    assert depth_fill([[100,1]],2) is None
    b={"ts":1000,"spread_bps":.2,"bids":[[99.999,100]],"asks":[[100.001,100]]}
    x=assess(spec(200,.0001),"long",100,99.9,101,1000,.0025,1000,b,1000,taker_fee=.0006,slippage_bps=.2,buffer_bps=1)
    assert x["accepted"] and x["risk_estimate"]<=2.5 and x["margin"]==pytest.approx(x["notional"]/200)
    assert x["liquidation_estimate"]<99.9
    assert assess(spec(),"long",100,99.9,101,1000,.005,1000,b,1005,taker_fee=.0006)["reason"]=="stale_or_wide_book"

def test_storage_and_read_freshness(tmp_path):
    path=str(tmp_path/"lab.sqlite")
    reader=Store(path)
    assert reader.snapshot()["state"]=="not_started"
    reader.close()
    w=Store(path,True);m=Market("BITUNIX","BTCUSDT",1);m.ingest(trade(),1000)
    snap=m.snapshot(1000)
    w.write([snap],[trade()],[],[],{"ts":1000,"mode":"commissioning_data_only"},True)
    assert w.snapshot(now=1001)["markets"][0]["trade_fresh"]
    assert w.snapshot(now=1030)["state"]=="stale"
    assert not w.snapshot(now=1030)["markets"][0]["trade_fresh"]
    assert len(w.history("BTCUSDT","BITUNIX"))==1
    assert "No forward P&L" in telegram_summary(w.snapshot(now=1001))
    assert w.db.execute("SELECT COUNT(*) FROM oflab_batches").fetchone()[0]==1
    w.close()

def test_api_requires_dashboard_token(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from app import app
    monkeypatch.delenv("DATABASE_URL",raising=False)
    monkeypatch.setenv("PAPER_DB",str(tmp_path/"api.sqlite"))
    monkeypatch.setenv("DASHBOARD_TOKEN","test-token")
    c=TestClient(app)
    assert c.get("/orderflow").status_code==200
    assert c.get("/research/orderflow/status").status_code==401
    auth={"Authorization":"Bearer test-token"}
    assert c.get("/research/orderflow/status",headers=auth).json()["state"]=="not_started"
    assert c.get("/research/orderflow/status?symbol=DOGEUSDT",headers=auth).status_code==422
    assert c.get("/research/orderflow/history?symbol=BTCUSDT",headers=auth).json()=={"rows":[]}
    s=c.get("/research/orderflow/strategies",headers=auth).json()
    assert len(s["strategies"])==14 and not s["paper_orders_enabled"]


def test_price_channel_distinguishes_reported_market_from_verified_mark():
    msg={"ch":"price","symbol":"BTCUSDT","ts":1775541541009,
         "data":{"mp":"68621","ip":"68620","fr":".0001","nft":"2026-04-07T08:00:00Z"}}
    x=parse("BITUNIX",msg)[0]
    assert x["kind"]=="stream_price" and x["reported_market_price"]==68621
    assert "markPrice" not in x

def test_side_corroboration_does_not_enable_execution():
    m=Market("BITUNIX","BTCUSDT",1)
    m.ingest(book(1000),1000)
    event=trade(ts=1000,price=100.01,side="buy")
    event["published_ts"]=1000.1
    m.ingest(event,1000.2)
    s=m.snapshot(1000.2)
    assert s["side_consistency"]["agree"]==1
    assert not s["aggressor_verified"]

def test_funding_response_dict_and_list():
    import asyncio
    from orderflow_lab import funding_observation
    row={"symbol":"BTCUSDT","markPrice":"100","indexPrice":"101","fundingRate":"-.0001","nextFundingTime":"1770710400000"}
    class Response:
        def __init__(self,rows):self.rows=rows
        def raise_for_status(self):pass
        def json(self):return {"code":0,"data":self.rows}
    class Client:
        def __init__(self,rows):self.rows=rows
        async def get(self,url,params):return Response(self.rows)
    for rows in (row,[row]):
        x=asyncio.run(funding_observation(Client(rows),"BTCUSDT"))
        assert x["markPrice"]==100 and x["nextFundingTime"]==1770710400000


def test_sequence_sweep_and_trap_distinct_and_causal():
    from orderflow_clc import sequence_evidence
    specs={s["confirmation"]:s for s in definitions()}
    a={"low":100,"high":101,"close":100.5,"volume":100,"delta":0}
    b={"low":99.8,"high":100.5,"close":100.1,"volume":150,"delta":-90}
    c={"low":99.9,"high":100.6,"close":100.5,"volume":100,"delta":50}
    x=sequence_evidence(specs["sell_sweep_reclaim"],a,b,c,.01)
    assert x and x["level"]==100 and x["stop"]<99.8
    assert sequence_evidence(specs["trapped_sellers"],a,b,c,.01) is None
    trapped={**b,"close":99.9}
    assert sequence_evidence(specs["trapped_sellers"],a,trapped,c,.01)
    assert sequence_evidence(specs["sell_sweep_reclaim"],a,trapped,c,.01) is None
    assert sequence_evidence(specs["trapped_sellers"],a,trapped,{**c,"delta":-50},.01) is None
    assert sequence_evidence(specs["trapped_sellers"],a,trapped,{**c,"low":99.7},.01) is None
    assert sequence_evidence(specs["trapped_sellers"],a,{**trapped,"volume":90},c,.01) is None

def test_sequence_short_mirror():
    from orderflow_clc import sequence_evidence
    specs={s["confirmation"]:s for s in definitions()}
    a={"high":100,"low":99,"close":99.5,"volume":100,"delta":0}
    b={"high":100.2,"low":99.5,"close":100.1,"volume":150,"delta":90}
    c={"high":100.1,"low":99.4,"close":99.5,"volume":100,"delta":-50}
    x=sequence_evidence(specs["trapped_buyers"],a,b,c,.01)
    assert x and x["level"]==100 and x["stop"]>100.2
    assert sequence_evidence(specs["buy_sweep_reclaim"],a,b,c,.01) is None
    assert sequence_evidence(specs["buy_sweep_reclaim"],a,{**b,"close":99.9},c,.01)
