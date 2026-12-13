import json
import time
import pytest
from fastapi.testclient import TestClient
from factory import Factory
from assistant_queries import read_project
from assistant_railway import observe, classify_logs

def test_exchange_is_owner_scoped_and_stale(tmp_path,monkeypatch):
    monkeypatch.setattr(time,"time",lambda:1700001000.0)
    f=Factory(str(tmp_path/"diagnostic.sqlite"))
    db=f.db
    db.execute("CREATE TABLE live_exchange_snapshots(telegram_id TEXT PRIMARY KEY,polled_at REAL,account_ts REAL,position_ts REAL,quote_ts REAL,state TEXT,raw TEXT)")
    now=time.time()
    for owner,balance,ts in (("owner","12.34",now-30),("other","9999",now)):
        db.execute("INSERT INTO live_exchange_snapshots VALUES(?,?,?,?,?,?,?)",(owner,ts,ts,ts,ts,json.dumps({"available":balance,"positions":0,"secret":"not returned"}),"private"))
    db.commit()
    data=read_project(db,"owner",{"operation":"exchange"})
    assert data["exchange_snapshot"]["fresh"] is False
    assert data["exchange_snapshot"]["state"]["available"]=="12.34"
    assert json.dumps("9999") not in json.dumps(data)
    assert "secret" not in json.dumps(data) and "private" not in json.dumps(data)
    db.close()

def test_runtime_reports_stale_and_missing_sources(tmp_path,monkeypatch):
    monkeypatch.delenv("REDIS_URL",raising=False)
    f=Factory(str(tmp_path/"runtime.sqlite"))
    f.db.execute("CREATE TABLE execution_runtime_metrics(id INTEGER PRIMARY KEY,collected_at REAL,payload TEXT)")
    f.db.execute("INSERT INTO execution_runtime_metrics VALUES(?,?,?)",(1,time.time()-120,json.dumps({"queue_depth":100,"api_key":"hidden"})))
    f.db.commit()
    result=read_project(f.db,"owner",{"operation":"runtime"})
    assert result["execution_metrics"]["fresh"] is False
    assert result["execution_metrics"]["metrics"]=={"queue_depth":100}
    assert result["market_feed"] is None
    assert result["redis_status"]=="not_configured"
    f.db.close()

def test_candle_coverage_keeps_venues_separate(tmp_path):
    f=Factory(str(tmp_path/"candles.sqlite"))
    f.db.execute("CREATE TABLE historical_candles(symbol TEXT,frame INTEGER,ts REAL)")
    f.db.execute("INSERT INTO historical_candles VALUES(?,?,?)",("BINANCE:BTCUSDT",60,100))
    f.db.execute("INSERT INTO historical_candles VALUES(?,?,?)",("BITUNIX:BTCUSDT",60,200))
    f.db.commit()
    rows=read_project(f.db,"owner",{"operation":"candles","symbol":"BTCUSDT"})["rows"]
    assert {r["symbol"]:r["last_ts"] for r in rows}=={"BINANCE:BTCUSDT":100,"BITUNIX:BTCUSDT":200}
    f.db.close()

def test_railway_disabled_without_project_token(monkeypatch):
    monkeypatch.delenv("EDGE_RAILWAY_PROJECT_TOKEN",raising=False)
    assert observe()["available"] is False

def test_railway_only_reads_scoped_deployments(monkeypatch):
    monkeypatch.setenv("EDGE_RAILWAY_PROJECT_TOKEN","private-token")
    monkeypatch.setenv("RAILWAY_PROJECT_ID","project")
    monkeypatch.setenv("RAILWAY_ENVIRONMENT_ID","env")
    requests=[]
    class Response:
        def __init__(self,data): self.data=data
        def raise_for_status(self): pass
        def json(self): return {"data":self.data}
    class Client:
        def post(self,url,headers,json):
            requests.append(json)
            assert headers["Project-Access-Token"]=="private-token"
            assert json["query"].startswith("query")
            if len(requests)==1: return Response({"projectToken":{"projectId":"project","environmentId":"env"}})
            if len(requests)==2: return Response({"environment":{"id":"env","name":"production","serviceInstances":{"edges":[{"node":{"serviceName":"worker","latestDeployment":{"id":"deploy","status":"SUCCESS"}}}]}}})
            assert json["variables"]=={"deploymentId":"deploy","limit":50}
            return Response({"deploymentLogs":[{"timestamp":"now","severity":"error","message":"database lock secret-key"}]})
    data=observe("worker",client=Client())
    assert data["available"] is True
    assert data["logs"]["events"][0]["event"]=="database_lock"
    assert "secret-key" not in json.dumps(data) and "private-token" not in json.dumps(data)
    assert len(requests)==3
    assert classify_logs([{"severity":"error","message":"unrecognized secret"}])[0]["event"]=="unclassified_warning_or_error"

@pytest.mark.parametrize("route,payload",[
    ("/assistant/chat",{"owner":"someone","message":"show balances"}),
    ("/assistant/history/clear",{"owner":"someone"}),
    ("/assistant/drafts/abc/confirm",{"owner":"someone"}),
])
def test_assistant_routes_require_authentication(monkeypatch,route,payload):
    monkeypatch.setenv("DASHBOARD_TOKEN","expected")
    from app import app
    with TestClient(app) as client:
        assert client.post(route,json=payload).status_code==401
        assert client.post(route,json=payload,headers={"Authorization":"Bearer wrong"}).status_code==401
