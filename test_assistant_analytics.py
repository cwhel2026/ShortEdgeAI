import time
import pytest
from datetime import datetime
from zoneinfo import ZoneInfo
from test_assistant_queries import setup
from assistant_analytics import performance,window,intent,format_report
from assistant_queries import read_project
from assistant_service import chat,clear_history

def fill(db,account,tid,exit_ts,pnl,entry_ts=None):
    db.execute("""INSERT INTO research_positions
        (id,account_id,symbol,side,entry_ts,entry,qty,entry_fee,stop,target,expires,exit_ts,exit_price,exit_fee,funding,realized,reason)
        VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",
        (tid,account,"BTCUSDT","short",entry_ts if entry_ts is not None else exit_ts-60,100,1,.1,105,90,exit_ts+1,exit_ts,99,.1,0,pnl,"test"))

def test_exact_period_extrema_and_lifetime_distinction(tmp_path):
    path,f,ids=setup(tmp_path)
    now=datetime(2026,12,13,10,40,tzinfo=ZoneInfo("Europe/London")).timestamp()
    start,_=window("today",now)
    # Lifetime winner is today's loser, and the trade opened yesterday.
    f.db.execute("UPDATE research_accounts SET balance=1400 WHERE id=?",(ids[0],))
    fill(f.db,ids[0],"old_win",start-60,400)
    fill(f.db,ids[0],"new_loss",start+60,-50,start-120)
    fill(f.db,ids[1],"new_win",start+100,20)
    f.db.commit()
    x=performance(f.db,"today",now=now)
    assert x["accounts_scanned"]==3 and x["accounts_with_closes"]==2
    assert x["best"][0]["id"]==ids[1] and x["worst"][0]["id"]==ids[0]
    assert x["pnl"]==-30 and x["worst"][0]["pnl"]==-50
    assert x["worst"][0]["lifetime_return_pct"]==pytest.approx(40)
    assert x["worst"][0]["fees"]==pytest.approx(.2)
    out=format_report(x)
    assert "Rsi · Short" in out and ids[0] not in out and "-50.00" in out
    assert performance(f.db,"yesterday",now=now)["best"][0]["pnl"]==400
    assert performance(f.db,"today",now=now,side="long")["best"]==[]
    f.db.close()

def test_uk_day_boundary_dst():
    tz=ZoneInfo("Europe/London")
    now=datetime(2026,3,30,12,tzinfo=tz).timestamp()
    start,end=window("yesterday",now)
    assert end-start==23*3600
    assert datetime.fromtimestamp(start,tz).hour==0

def test_exact_screenshot_intent_and_followup():
    q="Which strategy has done the worst and which has done the best today"
    t=intent(q)
    assert t=={"period":"today","mode":"both","scope":"current"}
    assert intent("what about yesterday",t)["period"]=="yesterday"
    assert intent("which live strategy performed best today") is None
    assert intent("reverse the worst strategy today") is None
    assert intent("best long strategy today") is None

def test_direct_report_no_model_and_owner_scoped_memory(tmp_path,monkeypatch):
    path,f,ids=setup(tmp_path)
    now=time.time()
    start,_=window("today",now)
    fill(f.db,ids[0],"today",start+(now-start)/2,-20)
    f.db.commit();f.db.close()
    import assistant_service
    def fail(*args,**kwargs):raise AssertionError("No model needed")
    monkeypatch.setattr(assistant_service,"_ask_model",fail)
    x=chat(path,"owner","Which strategy has done the worst and which has done the best today")
    assert "WORST PERFORMER" in x["answer"] and x["draft_id"] is None
    y=chat(path,"owner","what about yesterday")
    assert "YESTERDAY" in y["answer"]
    with pytest.raises(AssertionError):chat(path,"other","what about yesterday")
    clear_history(path,"owner")
    with pytest.raises(AssertionError):chat(path,"owner","what about yesterday")

def test_orderflow_unavailable_and_period_tool(tmp_path):
    path,f,ids=setup(tmp_path)
    r=read_project(f.db,"owner",{"operation":"orderflow"})
    assert r["available"] is False
    r=read_project(f.db,"owner",{"operation":"performance","period":"today"})
    assert r["accounts_scanned"]==3 and not r["best"]
    assert r["metric"]=="closed_trade_realised_pnl"
    f.db.close()


def test_breakdown_and_comparison_use_exact_ids(tmp_path):
    path,f,ids=setup(tmp_path)
    now=time.time()
    fill(f.db,ids[0],"a",now-20,20)
    fill(f.db,ids[0],"b",now-10,-5)
    fill(f.db,ids[1],"c",now-10,-100)
    f.db.commit()
    x=read_project(f.db,"owner",{"operation":"breakdown","strategy_id":ids[0],"group":"side"})
    assert x["closed"]==2 and x["rows"][0]["net_pnl_before_funding"]==15
    assert x["rows"][0]["average_winner"]==20 and x["rows"][0]["average_loser"]==-5
    c=read_project(f.db,"owner",{"operation":"compare","strategy_ids":ids[:2],"period":"lifetime"})
    assert [x["pnl"] for x in c["comparisons"]]==[15,-100]
    f.db.close()
