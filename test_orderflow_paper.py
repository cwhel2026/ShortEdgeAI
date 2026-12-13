import json
import pytest
from orderflow_store import Store
from orderflow_paper import advance,queue_signals,summary,version_id,POLICY,recover,cross_candidates
from orderflow_clc import definitions
from test_orderflow_lab import spec

def mark(t,price=100):
    return {"source":"BITUNIX_TICKER_REST","observed_ts":t,"funding_observed_ts":t,
        "markPrice":price,"nextFundingTime":2000000}

def quote(t,bid=99.999,ask=100.001,m=None,venue="BITUNIX",ts=None):
    return {"kind":"book","venue":venue,"symbol":"BTCUSDT","run_id":"test","segment":2,
        "received":t,"mark":m or mark(t),"book":{"ts":t if ts is None else ts,
            "bids":[[bid,1000]],"asks":[[ask,1000]],"spread_bps":10000*(ask-bid)/((ask+bid)/2)}}

@pytest.fixture
def db(tmp_path):
    s=Store(str(tmp_path/"paper.sqlite"),True)
    yield s.db
    s.close()

def candidate():
    d=definitions()[0]
    return {"strategy":version_id(d["id"]),"base_strategy":d["id"],"name":"test cross venue",
        "symbol":"BTCUSDT","venue":"BITUNIX","policy":POLICY,"side":"long","run_id":"test","segment":2,
        "observed_ts":1000,"bar_end":999,"reference_price":100,"stop":99.9,"target":101,
        "contract":spec(200,.0001),"context":{"regime":"balanced"},"location":{"type":"val"},
        "confirmation":{"type":"seller_absorption","source":"BINANCE"}}

def rows(db,state):
    return [json.loads(r[0]) for r in db.execute("SELECT payload FROM oflab_paper_orders WHERE state=? ORDER BY id",(state,))]

def open_all(db):
    queue_signals(db,[candidate()],1000)
    advance(db,[quote(1000.01),quote(1000.2,venue="BINANCE"),quote(1000.3,ts=999.99)],1000.3,True)
    assert len(rows(db,"pending"))==1 and not rows(db,"open")
    advance(db,[quote(1000.5)],1000.5,True)
    opened=rows(db,"open")
    assert len(opened)==1
    for p in opened:
        assert p["entry_ts"]==1000.5 and p["entry"]==pytest.approx(100.001)
        assert p["risk_pct"]==.05
        assert 49.9<=p["risk_estimate"]<=50.00000001
        assert p["margin"]==pytest.approx(p["notional"]/200)
        assert p["entry_fee"]==pytest.approx(p["notional"]*.0006)
    return opened

def test_future_bitunix_quotes_only_and_net_fee_accounting(db):
    opened=open_all(db)
    advance(db,[quote(1001,101.01,101.02,mark(1001,101))],1001,True)
    closed=rows(db,"closed")
    assert len(closed)==1
    for p in closed:
        assert p["reason"]=="target"
        assert p["net_pnl"]==pytest.approx((p["exit_price"]-p["entry"])*p["qty"]-p["entry_fee"]-p["exit_fee"])
        assert db.execute("SELECT balance FROM oflab_paper_accounts WHERE id=?",(p["account_id"],)).fetchone()[0]==pytest.approx(1000+p["net_pnl"])
    queue_signals(db,[candidate()],1001)
    assert not rows(db,"pending")

def test_gap_is_uncertain_never_a_favourable_exit(db):
    opened=open_all(db)
    advance(db,[{"kind":"gap","venue":"BITUNIX","symbol":"BTCUSDT","received":1001,"run_id":"test"},
        quote(1002,102,102.01,mark(1002,102))],1002,True)
    assert not rows(db,"closed")
    assert len(rows(db,"uncertain"))==1
    assert all(p["net_pnl"] is None for p in rows(db,"uncertain"))
    assert all(db.execute("SELECT blocked FROM oflab_paper_accounts WHERE id=?",(p["account_id"],)).fetchone()[0] for p in opened)

def test_sampled_liquidation_loses_allocated_margin(db):
    opened=open_all(db)
    price=min(p["liquidation"] for p in opened)-.01
    advance(db,[{"kind":"mark","venue":"BITUNIX","symbol":"BTCUSDT","run_id":"test","segment":2,
        "received":1001,"mark":mark(1001,price)}],1001,True)
    closed=rows(db,"closed")
    assert len(closed)==1
    assert all(p["reason"]=="sampled_mark_liquidation" and p["exit_price"] is None and p["net_pnl"]==pytest.approx(-p["margin"]-p["entry_fee"]) for p in closed)

def test_disabled_entry_and_restart_quarantine(db):
    queue_signals(db,[candidate()],1000)
    advance(db,[quote(1000.5)],1000.5,False)
    assert len(rows(db,"rejected"))==1
    assert not rows(db,"open")

def test_restart_never_reconstructs_fills(db):
    open_all(db)
    recover(db,1002)
    assert len(rows(db,"uncertain"))==1
    assert not rows(db,"closed")

def test_stale_marks_block_entry(db):
    queue_signals(db,[candidate()],1000)
    advance(db,[quote(1000.5,m=mark(990))],1000.5,True)
    assert len(rows(db,"rejected"))==1
    assert {p["reason"] for p in rows(db,"rejected")}=={"stale_mark_or_book"}

def test_cross_venue_confirmation_does_not_use_bitunix_delta(monkeypatch):
    d=next(x for x in definitions() if x["confirmation"]=="sell_sweep_reclaim")
    def bar(start,low,high,close,volume):
        return {"frame":60,"complete":True,"start":start,"end":start+60,"low":low,"high":high,"close":close,"volume":volume}
    bars=[bar(820,100,101,100.5,100),bar(880,99.8,100.5,100.1,150),bar(940,99.9,100.6,100.5,100)]
    p={"venue":"BITUNIX","symbol":"BTCUSDT","trade_fresh":True,"book":{"fresh":True},"mark":mark(1000),
        "daily":{"bucket":.01},"closed_bars":bars,"clc":{"regime":"balanced","matches":[]},"segment":2,"run_id":"test","sessions":["London"],"contract":spec()}
    b={"venue":"BINANCE","symbol":"BTCUSDT","trade_fresh":True,"aggressor_verified":True}
    monkeypatch.setattr("orderflow_clc.evaluate",lambda s,n:{"matches":[{"strategy":d["id"],"side":"long","bar_end":1000}]})
    result=cross_candidates(p,b,1000)
    assert len(result)==1 and result[0]["confirmation"]["source"]=="BINANCE"
    assert result[0]["strategy"]!=d["id"] and result[0]["stop"]<99.8
    assert not cross_candidates(p,{**b,"aggressor_verified":False},1000)
    assert not cross_candidates(p,{**b,"symbol":"ETHUSDT"},1000)
    assert not cross_candidates(p,b,1011)

def test_paper_read_api_is_protected(tmp_path,monkeypatch):
    from fastapi.testclient import TestClient
    from app import app
    monkeypatch.delenv("DATABASE_URL",raising=False)
    monkeypatch.setenv("PAPER_DB",str(tmp_path/"paper-api.sqlite"))
    monkeypatch.setenv("DASHBOARD_TOKEN","test")
    c=TestClient(app)
    assert c.get("/research/orderflow/paper").status_code==401
    auth={"Authorization":"Bearer test"}
    assert c.get("/research/orderflow/paper",headers=auth).json()["accounts"]==[]
    assert c.get("/research/orderflow/paper?sort=invalid",headers=auth).status_code==422


def test_five_percent_cohort_preserves_legacy_history(db):
    from orderflow_paper import seed,key
    d=definitions()[0]
    version=version_id(d["id"])
    legacy=key(version,.005)[:24]
    db.execute("INSERT INTO oflab_paper_accounts VALUES(?,?,?,?,?,?,0)",(legacy,version,"Legacy",.005,975.,900))
    seed(db,1000)
    seed(db,1001)
    assert db.execute("SELECT COUNT(*) FROM oflab_paper_accounts WHERE risk=?",(0.05,)).fetchone()[0]==12
    queue_signals(db,[candidate()],1000)
    p=rows(db,"pending")
    assert len(p)==1 and p[0]["risk_pct"]==.05
    a=next(a for a in summary(db)["accounts"] if a["id"]==legacy)
    assert a["balance"]==975 and a["cohort"]=="legacy_read_only" and not a["entry_enabled"]

def test_five_percent_budget_is_not_clipped_to_old_portfolio_limit():
    from orderflow_risk import assess
    b=quote(1000)["book"]
    x=assess(spec(200,.0001),"long",100.001,99.9,101,1000,.05,1000,b,1000,taker_fee=.0006)
    assert x["accepted"] and x["risk_budget"]==50 and 49.9<=x["risk_estimate"]<=50
    assert assess(spec(200,.0001),"long",100.001,99.9,101,1000,.05,1000,b,1000,taker_fee=.0006,daily_loss=10)["reason"]=="daily_risk_budget_insufficient"
    assert assess(spec(200,.0001),"long",100.001,99,103,1000,.05,1000,b,1000,taker_fee=.0006)["reason"]=="stop_too_close_to_liquidation"


def test_no_fill_before_signal_commit_barrier(db):
    from orderflow_paper import queue_signals,advance
    ids=queue_signals(db,[candidate()],1000)
    assert len(ids)==1
    advance(db,[quote(1000.5)],1000.5,True,{ids[0]:1001})
    assert len(rows(db,"pending"))==1 and not rows(db,"open")
    advance(db,[quote(1001.5)],1001.5,True,{ids[0]:1001})
    assert len(rows(db,"open"))==1

def test_slow_commit_cannot_extend_signal_expiry(db):
    from orderflow_paper import queue_signals,advance
    ids=queue_signals(db,[candidate()],1000)
    advance(db,[quote(1003.5)],1003.5,True,{ids[0]:1003.1})
    assert not rows(db,"open")
    assert rows(db,"rejected")[0]["reason"]=="signal_expired"
