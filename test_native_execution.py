import time
import pytest
from dynamic import DynamicWorker
from factory import Factory
from native_execution import expire,geometry
from funding_evidence import estimate,fetch
from price_integrity import audit_fill_records

def test_native_signal_requires_post_signal_bitunix_tick(tmp_path,monkeypatch):
    monkeypatch.setenv("RESEARCH_NATIVE_PAPER_PRICING","true")
    monkeypatch.setenv("RESEARCH_ACTIVE_STRATEGY_LIMIT","0")
    path=str(tmp_path/"native.sqlite")
    f=Factory(path)
    spec={"direction":"long","entries":{"long":[{"feature":"rsi","frame":60,"op":">","value":50}]},"stop_pct":.02,"target_pct":.05,"execution":{"risk_pct":.01}}
    sid=f.register(spec,"Native pricing test")
    f.db.close()
    worker=DynamicWorker(path)
    worker.activate(sid,spec)
    ts=time.time()
    features={("rsi",60):60,("_bar_end",60):ts}
    worker.observe("BINANCE:BTCUSDT",ts,100,features)
    pending=worker.db.execute("SELECT * FROM dynamic_pending").fetchone()
    assert pending and pending["symbol"]=="BITUNIX:BTCUSDT"
    worker.observe("BINANCE:BTCUSDT",ts+.1,101,features)
    assert not worker.positions("BINANCE:BTCUSDT")
    worker.observe("BITUNIX:BTCUSDT",ts,200,{},allow_entries=True)
    assert not worker.positions("BITUNIX:BTCUSDT")
    worker.observe("BITUNIX:BTCUSDT",ts+.2,200,{},allow_entries=False)
    assert not worker.positions("BITUNIX:BTCUSDT")
    worker.observe("BITUNIX:BTCUSDT",ts+.3,201,{},allow_entries=True)
    p,=worker.positions("BITUNIX:BTCUSDT")
    assert p["entry"]==pytest.approx(201*1.0005)
    assert p["stop"]==pytest.approx(p["entry"]*.98)
    assert p["target"]==pytest.approx(p["entry"]*1.05)
    assert worker.db.execute("SELECT status FROM research_native_intents").fetchone()[0]=="filled"
    worker.observe("BINANCE:BTCUSDT",ts+.4,1,{},allow_entries=False)
    assert worker.positions("BITUNIX:BTCUSDT")
    worker.observe("BITUNIX:BTCUSDT",ts+.5,190,{},allow_entries=False)
    assert not worker.positions("BITUNIX:BTCUSDT")
    assert audit_fill_records(worker.db)["counts"]["complete"]==1
    worker.db.close()

def test_native_geometry_rejects_stale_atr():
    spec={"stop_pct":.02,"target_pct":.05,"management":{"atr_frame":60,"atr_stop_multiple":2,"atr_target_multiple":4}}
    assert geometry(spec,{("atr_pct",60):1,("_bar_end",60):100},160) is None
    assert geometry(spec,{("atr_pct",60):1,("_bar_end",60):100},159)==(.02,.04)

def test_funding_is_signed_and_not_guessed():
    p={"symbol":"BITUNIX:BTCUSDT","side":"long","qty":2}
    rows=[{"fundingTime":200000,"fundingRate":".001","markPrice":"100"},
          {"fundingTime":300000,"fundingRate":"-.002","markPrice":"100"}]
    assert estimate(p,rows,100,400)["estimated_funding_usd"]==pytest.approx(-.2)
    assert estimate({**p,"side":"short"},rows,100,400)["estimated_funding_usd"]==pytest.approx(.2)
    assert estimate(p,rows,200,300)["estimated_funding_usd"] is None
    assert estimate({**p,"symbol":"BINANCE:BTCUSDT"},rows,100,400)["status"]=="unsupported_venue"
    assert estimate(p,rows,100,400)["coverage_verified"] is False
