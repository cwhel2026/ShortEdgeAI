import backfill
import pytest

def test_page(monkeypatch):
    boundaries=iter([120000,60000])
    def request(client,endpoint,params):
        assert params["endTime"]==next(boundaries)
        assert params["interval"]=="1m"
        return [{"time":60000,"open":"10","high":"12","low":"9","close":"11","baseVol":"20"}]
    monkeypatch.setattr(backfill,"request",request)
    assert backfill.page(None,"BTCUSDT",60,120)==[(60,10.0,12.0,9.0,11.0,20.0)]
    assert backfill.page(None,"BTCUSDT",60,60)==[]

def test_malformed_row_does_not_discard_valid_page(monkeypatch):
    monkeypatch.setattr(backfill,"request",lambda *a:[{"time":"bad"},{"time":60000,"open":"10","high":"12","low":"9","close":"11","baseVol":"20"}])
    counts={}
    assert backfill.page(None,"BTCUSDT",60,120,counts)==[(60,10.,12.,9.,11.,20.)]
    assert counts=={("BTCUSDT",60):1}
