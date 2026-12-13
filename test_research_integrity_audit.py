import json
import io
import pytest
import httpx
from PIL import Image
from storage import connect
from research_integrity_audit import reconcile,ensure,summary,trade_report
from price_integrity import ensure_schema,record
from terminal_charts import chart,append_integrity_panel

class Exchange:
    def __init__(self,ticks=None,low=99,high=103):
        self.ticks=[{"a":42,"T":1799500,"p":"100"}] if ticks is None else ticks
        self.low=low;self.high=high;self.calls=[]
    def get(self,url,params):
        self.calls.append((url,params))
        assert params["symbol"]=="PORTALUSDT"
        if url.endswith("/klines"):
            start=params["startTime"]
            assert start==1740000 and params["endTime"]==1799999
            return httpx.Response(200,json=[[start,"101",str(self.high),str(self.low),"101","10",start+59999,0,0,0,0,0]],request=httpx.Request("GET",url))
        assert url.endswith("/aggTrades")
        assert params["startTime"]==1794500 and params["endTime"]==1804500
        return httpx.Response(200,json=self.ticks,request=httpx.Request("GET",url))

def evidence():
    return {"trade_id":"trade","leg":"exit","source_symbol":"BINANCE:PORTALUSDT","observed_ts":1799.5,"observed_price":100.,"fill_price":99.95}

def position():
    return {"id":"trade","symbol":"BINANCE:PORTALUSDT","side":"long","entry_ts":1700,"entry":102.,"stop":100.,"target":104.,"exit_ts":1799.5,"exit_price":99.95,"reason":"stop","realized":-2.05}

def test_exact_matching_and_independent_range():
    e=evidence();p=position()
    local={"open":102.,"high":104.,"low":101.,"close":103.}
    status,r=reconcile(e,p,Exchange(),local,{"exchange_trade_id":"42"})
    assert status=="matched_observation"
    assert r["matched_trade"]["id"]=="42" and r["official_range"]=="in_range"
    assert r["local_range"]=="outside_range" and r["local_candle_discrepancy"]
    assert r["reason"]=="exact_price_timestamp_and_id"

def test_disputed_when_official_range_or_exact_id_conflicts():
    e=evidence();p=position()
    status,r=reconcile(e,p,Exchange(low=101),None)
    assert status=="disputed" and r["reason"]=="outside_official_completed_candle"
    status,r=reconcile(e,p,Exchange(ticks=[{"a":42,"T":1799500,"p":"101"}]),None,{"exchange_trade_id":"42"})
    assert status=="disputed" and r["reason"]=="exchange_trade_id_price_or_time_mismatch"

def test_no_match_is_not_proof_of_invalid_tick():
    status,r=reconcile(evidence(),position(),Exchange(ticks=[]))
    assert status=="candle_consistent"
    status,r=reconcile(evidence(),position(),Exchange(ticks=[{"a":43,"T":1799500,"p":"100"}]),None,{"exchange_trade_id":"42"})
    assert status=="candle_consistent"

def test_source_and_ledger_mismatch_no_network():
    x=Exchange()
    e=evidence();p=position()
    assert reconcile(e,{**p,"symbol":"MEXC:PORTALUSDT"},x)[0]=="disputed"
    assert reconcile(e,{**p,"exit_price":99.94},x)[0]=="disputed"
    assert reconcile({**e,"source_symbol":"OTHER:PORTALUSDT"},{**p,"symbol":"OTHER:PORTALUSDT"},x)[0]=="unsupported_venue"
    assert not x.calls

def test_persisted_origin_and_audit_panel_without_ledger_rewrite(tmp_path):
    db=connect(str(tmp_path/"audit.sqlite"));ensure_schema(db);ensure(db)
    p=position()
    db.execute("CREATE TABLE research_positions(id TEXT PRIMARY KEY,account_id TEXT,symbol TEXT,exit_ts REAL,realized REAL)")
    db.execute("INSERT INTO research_positions VALUES(?,?,?,?,?)",(p["id"],"account",p["symbol"],p["exit_ts"],p["realized"]))
    e=evidence()
    record(db,p["id"],"exit",{"symbol":p["symbol"],"ts":e["observed_ts"],"price":e["observed_price"],"trigger":p["stop"],"exchange_trade_id":"42","recovered":False},p["exit_price"])
    status,payload=reconcile(e,p,Exchange(),None,{"exchange_trade_id":"42"})
    db.execute("INSERT INTO research_fill_audit VALUES(?,?,?,?,?,?)",(p["id"],"exit",status,1900,1,json.dumps(payload)));db.commit()
    assert json.loads(db.execute("SELECT payload FROM research_fill_origin").fetchone()[0])["exchange_trade_id"]=="42"
    assert summary(db)["both_observations_matched"]["closed"]==0
    assert trade_report(db,p["id"])[0]["status"]=="matched_observation"
    image=chart(db,p,False,p["exit_ts"])
    augmented=append_integrity_panel(db,p,image,p["exit_ts"])
    assert Image.open(io.BytesIO(augmented)).height==1790
    assert db.execute("SELECT realized FROM research_positions").fetchone()[0]==p["realized"]
    db.close()


def test_indicator_warmup_source_history_is_explicit():
    from features import Features
    f=Features()
    row={"ts":60,"symbol":"MEXC:PORTALUSDT","open":100.,"high":103.,"low":99.,"close":102.,"volume":5.}
    f.warm("BINANCE:PORTALUSDT",60,[row],120)
    assert f.source_history[("BINANCE:PORTALUSDT",60)]=={"MEXC:PORTALUSDT"}

def test_audit_summary_never_counts_disputed_trade_as_matched(tmp_path):
    db=connect(str(tmp_path/"summary.sqlite"));ensure(db)
    db.execute("CREATE TABLE research_positions(id TEXT PRIMARY KEY,account_id TEXT,symbol TEXT,exit_ts REAL,realized REAL)")
    for id,pnl in (("matched",10.),("disputed",-50.),("unaudited",100.)):
        db.execute("INSERT INTO research_positions VALUES(?,?,?,?,?)",(id,"a","BINANCE:PORTALUSDT",1800,pnl))
    for id in ("matched","disputed"):
        for leg in ("entry","exit"):
            status="disputed" if id=="disputed" and leg=="exit" else "matched_observation"
            db.execute("INSERT INTO research_fill_audit VALUES(?,?,?,?,?,?)",(id,leg,status,1900,1,"{}"))
    db.commit()
    s=summary(db)
    assert s["closed_trade_count"]==3 and s["both_observations_matched"]=={"closed":1,"pnl":10.}
    assert db.execute("SELECT SUM(realized) FROM research_positions").fetchone()[0]==60.
    db.close()


class OtherExchange:
    def __init__(self,venue,price=100,low=99,ticks=True):
        self.venue=venue;self.price=price;self.low=low;self.ticks=ticks
    def get(self,url,params):
        if self.venue=="MEXC":
            assert url.endswith("PORTAL_USDT")
            if "/kline/" in url:
                assert params=={"interval":"Min1","start":1740,"end":1799}
                data={"time":[1740],"open":[101],"high":[103],"low":[self.low],"close":[101],"vol":[10]}
            else:
                assert "/deals/" in url and params=={"limit":100}
                data=[{"t":1799500,"p":self.price}] if self.ticks else []
            body={"success":True,"code":0,"data":data}
        else:
            assert url.endswith("/kline")
            assert params=={"symbol":"PORTALUSDT","interval":"1m","endTime":1800000,"limit":1,"type":"LAST_PRICE"}
            body={"code":0,"data":[{"time":1740000,"open":"101","high":"103","low":str(self.low),"close":"101","baseVol":"10","type":"LAST_PRICE"}]}
        return httpx.Response(200,json=body,request=httpx.Request("GET",url))

@pytest.mark.parametrize("venue",["MEXC","BITUNIX"])
def test_other_venue_range_and_tick_limits(venue):
    symbol=venue+":PORTALUSDT";e={**evidence(),"source_symbol":symbol};p={**position(),"symbol":symbol}
    status,r=reconcile(e,p,OtherExchange(venue),origin={"exchange_trade_id":"local-generated-id"})
    assert status==("matched_observation" if venue=="MEXC" else "candle_consistent")
    assert r["official_range"]=="in_range"
    assert reconcile(e,p,OtherExchange(venue,low=101))[0]=="disputed"
    assert reconcile(e,p,OtherExchange(venue,ticks=False))[0]=="candle_consistent"

def test_451_backoff_is_persisted_and_other_venue_continues(tmp_path,monkeypatch):
    from research_integrity_audit import run
    from universal import UniversalLedger
    path=str(tmp_path/"access.sqlite");l=UniversalLedger(path);l.account("a")
    now=2000.
    for venue in ("BINANCE","MEXC"):
        symbol=venue+":PORTALUSDT"
        l.db.execute("""INSERT INTO research_positions(id,account_id,symbol,side,entry_ts,entry,qty,entry_fee,stop,target,expires,exit_ts,exit_price,realized,reason)
            VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",(venue,"a",symbol,"long",1700,102,1,0,100,104,2100,1799.5,99.95,-2.05,"stop"))
        record(l.db,venue,"exit",{"symbol":symbol,"ts":1799.5,"price":100,"trigger":100},99.95)
    l.db.commit();l.db.close()
    calls=[]
    class Client:
        def __init__(self,**kw):pass
        def __enter__(self):return self
        def __exit__(self,*args):pass
        def get(self,url,params):
            calls.append(url)
            if "binance" in url:return httpx.Response(451,request=httpx.Request("GET",url))
            return OtherExchange("MEXC").get(url,params)
    monkeypatch.setattr("research_integrity_audit.httpx.Client",Client)
    assert run(path,now=now)=={"unavailable":1,"matched_observation":1,"quality_reviews":2}
    d=connect(path);assert d.execute("SELECT reason FROM research_audit_access WHERE venue='BINANCE'").fetchone()[0]=="HTTP 451";d.close()
    calls.clear();run(path,now=now+700)
    assert not calls


def test_postgres_audit_and_coverage_in_isolated_schema(monkeypatch):
    """Run the actual scheduler and consumer coverage SQL on PostgreSQL, not just SQLite."""
    import os
    import uuid
    import urllib.parse
    import psycopg
    from psycopg import sql
    from research_integrity_audit import run
    from research_continuity import Coverage
    from universal import UniversalLedger
    url=os.getenv("RESEARCH_TEST_POSTGRES_URL")
    if not url:pytest.skip("Dedicated CI PostgreSQL not configured")
    schema="integrity_"+uuid.uuid4().hex
    with psycopg.connect(url,autocommit=True) as admin:
        admin.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        parsed=urllib.parse.urlsplit(url)
        params=urllib.parse.parse_qsl(parsed.query)
        params.append(("options","-csearch_path="+schema))
        isolated=urllib.parse.urlunsplit(parsed._replace(query=urllib.parse.urlencode(params)))
        try:
            l=UniversalLedger(isolated);l.account("a")
            coverage=Coverage(l.db);coverage.observe("BINANCE:PORTALUSDT","41",1700);coverage.observe("BINANCE:PORTALUSDT","42",1799.5);coverage.flush()
            for venue in ("BINANCE","MEXC"):
                symbol=venue+":PORTALUSDT"
                l.db.execute("""INSERT INTO research_positions(id,account_id,symbol,side,entry_ts,entry,qty,entry_fee,stop,target,expires,exit_ts,exit_price,realized,reason)
                    VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",(venue,"a",symbol,"long",1700,102,1,0,100,104,2100,1799.5,99.95,-2.05,"stop"))
                record(l.db,venue,"exit",{"symbol":symbol,"ts":1799.5,"price":100,"trigger":100,"exchange_trade_id":"42"},99.95)
            l.db.close()
            class Client:
                def __init__(self,**kw):pass
                def __enter__(self):return self
                def __exit__(self,*args):pass
                def get(self,url,params):
                    if "binance" in url:return httpx.Response(451,request=httpx.Request("GET",url))
                    return OtherExchange("MEXC").get(url,params)
            monkeypatch.setattr("research_integrity_audit.httpx.Client",Client)
            assert run(isolated,now=2000.)=={"unavailable":1,"matched_observation":1,"quality_reviews":2}
            assert run(isolated,now=2700.)=={"quality_reviews":0}
            d=connect(isolated)
            try:
                assert summary(d)["quality_counts"]=={"incomplete_evidence":2}
                assert d.execute("SELECT COUNT(*) FROM research_sequence_intervals").fetchone()[0]==1
                assert d.execute("SELECT reason FROM research_audit_access WHERE venue='BINANCE'").fetchone()[0]=="HTTP 451"
            finally:d.close()
        finally:admin.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))
