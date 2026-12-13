import asyncio
import time
import pytest

from leaderboard_sort import rank_rows,period_metrics
from price_integrity import mark_details,open_price_audit
from universal import UniversalLedger

def row(id,ret,win,closed,**kw):
    return {"id":id,"account":{"initial_balance":1000,"balance":1000*(1+ret/100)},
            "account_return_pct":ret,"metrics":{"win_rate":win,"closed":closed},"direction":"long",**kw}

def test_ranking_ignores_sample_priority_when_no_minimum():
    rows=[row("a",1,.9,60),row("b",10,.3,2),row("c",20,None,0),row("d",30,1,100,retirement={"reason":"old"})]
    assert [x["id"] for x in rank_rows(rows)]==["c","b","a"]
    assert [x["id"] for x in rank_rows(rows,"win","asc")]==["b","a","c"]
    assert [x["id"] for x in rank_rows(rows,minimum=50)]==["a"]
    assert [x["display_rank"] for x in rank_rows(rows)]==[1,2,3]
    assert [x["id"] for x in rank_rows(rows,status="retired")]==["d"]
    assert [x["id"] for x in rank_rows(rows,scope="short")]==[]
    with pytest.raises(ValueError): rank_rows(rows,sort="invented")

def test_period_metrics_excludes_open_and_future():
    now=10*86400+100
    assert period_metrics([{"exit_ts":now-10,"realized":2},{"exit_ts":now-200,"realized":3},
        {"exit_ts":now-8*86400,"realized":4},{"exit_ts":None,"realized":99},
        {"exit_ts":now+1,"realized":100}],now)=={"pnl_today":2,"pnl_7d":5,"pnl_30d":9}

def test_marks_and_atomic_fill_evidence(tmp_path):
    ledger=UniversalLedger(str(tmp_path/"audit.sqlite"))
    ledger.account("strategy")
    now=time.time()
    assert ledger.open("trade","strategy","BINANCE:BTCUSDT","long",now-10,100,1,.06,97,106,now+300,
        execution={"risk_pct":.01},price_evidence={"symbol":"BINANCE:BTCUSDT","ts":now-10,"price":99.95})
    db=ledger.db
    db.execute("INSERT INTO research_prices VALUES(?,?,?)",("BITUNIX:BTCUSDT",now,200))
    db.commit()
    assert open_price_audit(db,now)["status_counts"]["missing"]==1
    db.execute("INSERT INTO research_prices VALUES(?,?,?)",("BINANCE:BTCUSDT",now-20,102))
    db.commit()
    assert open_price_audit(db,now)["status_counts"]["stale_or_invalid"]==1
    db.execute("UPDATE research_prices SET ts=? WHERE symbol=?",(now,"BINANCE:BTCUSDT"))
    db.commit()
    assert open_price_audit(db,now)["status_counts"]["fresh"]==1
    p=db.execute("SELECT * FROM research_positions WHERE id='trade'").fetchone()
    info=mark_details(p,{"ts":now,"price":102},now)
    assert info["price_source"]=="BINANCE" and info["mark_price"]==102
    assert info["stop_distance_pct"]==pytest.approx(100*5/102)
    assert ledger.close("trade",now+1,96.95,.06,0,"stop",price_evidence={"symbol":"BINANCE:BTCUSDT","ts":now+1,"price":97,"trigger":97})
    assert not ledger.close("trade",now+2,95,.06,0,"stop")
    fills=[dict(r) for r in db.execute("SELECT * FROM research_fill_evidence ORDER BY leg")]
    assert len(fills)==2 and fills[1]["trigger_price"]==97 and fills[1]["fill_price"]==96.95
    db.close()

def test_binance_gap_requires_exact_contiguous_ids():
    from market_feed import recover_binance_gap
    class Response:
        def __init__(self,ids): self.ids=ids
        def raise_for_status(self): pass
        def json(self): return [{"a":i,"T":1700000000000+i,"p":"100","q":"1","m":False} for i in self.ids]
    class Client:
        def __init__(self,ids): self.ids=ids
        async def get(self,url,params):
            assert params=={"symbol":"BTCUSDT","fromId":11,"limit":2}
            return Response(self.ids)
    result=asyncio.run(recover_binance_gap(Client([11,12]),"BTCUSDT",10,13))
    assert [r["id"] for r in result]==["11","12"]
    assert all(r["recovered"]=="1" for r in result)
    assert asyncio.run(recover_binance_gap(Client([11,13]),"BTCUSDT",10,13))==[]
    assert asyncio.run(recover_binance_gap(Client([]),"BTCUSDT",10,2012))==[]
