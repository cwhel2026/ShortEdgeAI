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


def test_active_markets_include_open_and_fresh_venue_qualified_symbols():
    import sqlite3
    db=sqlite3.connect(":memory:")
    db.execute("CREATE TABLE research_positions(symbol TEXT, exit_ts REAL)")
    db.execute("CREATE TABLE paper_positions(symbol TEXT, exit_ts REAL)")
    db.execute("CREATE TABLE research_prices(symbol TEXT, ts REAL)")
    db.executemany("INSERT INTO research_positions VALUES(?,?)",
        [("BINANCE:BTCUSDT",None),("BITUNIX:OLDUSDT",1)])
    db.execute("INSERT INTO paper_positions VALUES('MEXC:ETH_USDT',NULL)")
    db.executemany("INSERT INTO research_prices VALUES(?,?)",
        [("BITUNIX:SOLUSDT",950),("BINANCE:STALEUSDT",100),
         ("BITUNIX:FUTUREUSDT",1100),("BITUNIX:NOTLISTEDUSDT",999)])
    assert backfill.active_markets(db,["BTCUSDT","ETHUSDT","SOLUSDT","OLDUSDT","STALEUSDT","FUTUREUSDT"],1000)=={"BTCUSDT","ETHUSDT","SOLUSDT"}
    db.close()


def test_schedule_prioritizes_active_but_guarantees_catalogue_progress():
    s=backfill.CandleSchedule()
    s.refresh(["AAAUSDT","ZZZUSDT"])
    jobs=[s.choose({"ZZZUSDT"},set(),1000+i) for i in range(5)]
    assert jobs[0]==("ZZZUSDT",60,"active")
    assert [job[2] for job in jobs]==["active"]*4+["catalogue"]
    assert jobs[4]==("AAAUSDT",60,"catalogue")
    s.refresh(["AAAUSDT","ZZZUSDT"])
    s.active_streak=4
    assert s.choose({"ZZZUSDT"},set(),1006)==("AAAUSDT",300,"catalogue")


def test_schedule_revisits_overdue_short_frames_and_skips_unsupported():
    s=backfill.CandleSchedule()
    s.refresh(["AAAUSDT","ZZZUSDT"])
    assert s.choose({"ZZZUSDT"},set(),1000)==("ZZZUSDT",60,"active")
    assert s.choose({"ZZZUSDT"},set(),1070)==("ZZZUSDT",60,"active")
    s.active_streak=4
    assert s.choose({"ZZZUSDT"},{"AAAUSDT"},1071)==("ZZZUSDT",60,"catalogue")
    assert s.choose({"AAAUSDT","ZZZUSDT"},{"AAAUSDT","ZZZUSDT"},1072) is None


def test_backfill_rejects_conflicting_duplicates_and_wrong_price_type(monkeypatch):
    def row(ts,**kw):
        return {"time":ts*1000,"open":"10","high":"12","low":"9","close":"11","baseVol":"20",**kw}
    monkeypatch.setattr(backfill,"request",lambda *a:[
        row(60),row(60,close="10.5"),row(60),row(120,type="MARK_PRICE"),row(180)])
    counts={}
    assert backfill.page(None,"BTCUSDT",60,240,counts)==[(180,10.,12.,9.,11.,20.)]
    assert counts=={("BTCUSDT",60):2}
