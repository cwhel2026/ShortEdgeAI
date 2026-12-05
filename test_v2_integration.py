from fastapi.testclient import TestClient
from app import app
from universal import UniversalLedger

def test_v2_terminal(tmp_path,monkeypatch):
    monkeypatch.delenv("DATABASE_URL",raising=False)
    path=str(tmp_path/"research.sqlite")
    monkeypatch.setenv("PAPER_DB",path)
    monkeypatch.setenv("DASHBOARD_TOKEN","test-only")
    ledger=UniversalLedger(path)
    ledger.account("strategy")
    assert ledger.open("trade","strategy","BTCUSDT","long",100,100,1,0,97,106,200)
    assert ledger.close("trade",150,106,1,0,"target")
    ledger.db.close()
    with TestClient(app) as client:
        headers={"Authorization":"Bearer test-only"}
        assert client.get("/research/v2/trades").status_code==401
        response=client.get("/research/v2/trades",headers=headers)
        assert response.status_code==200
        trade=response.json()["trades"][0]
        assert trade["planned_risk"]==50
        assert trade["leverage"]==10
        assert client.get("/research/v2/trades?side=short",headers=headers).json()["total"]==0
        a=client.get("/research/v2/analytics/strategy",headers=headers).json()
        assert a["summary"]["trades"]==1
        assert a["summary"]["net"]==trade["realized"]
        with client.websocket_connect("/research/v2/live") as ws:
            ws.send_text("test-only")
            assert ws.receive_json()["accounts"][0]["id"]=="strategy"
