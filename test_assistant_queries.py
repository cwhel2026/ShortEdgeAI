import json
import pytest

from factory import Factory
from universal import UniversalLedger
from assistant_queries import read_project
import assistant_service

SPEC={"direction":"short","entries":{"short":[{"feature":"rsi","frame":300,"op":">","value":75}]},"stop_pct":.03,"target_pct":.08}

def setup(tmp_path):
    path=str(tmp_path/"queries.sqlite")
    f=Factory(path)
    ledger=UniversalLedger(path)
    ids=[]
    for n in range(3):
        sid=f.register(dict(SPEC,target_pct=.08+n*.01),"Searchable strategy "+str(n))
        ledger.account(sid)
        ids.append(sid)
    ledger.db.close()
    return path,f,ids

def test_search_pagination_and_exact_strategy(tmp_path):
    path,f,ids=setup(tmp_path)
    a=read_project(f.db,"owner",{"operation":"strategies","query":"Searchable","limit":2})
    assert len(a["rows"])==2 and a["next_offset"]==2
    b=read_project(f.db,"owner",{"operation":"strategies","query":"Searchable","limit":2,"offset":2})
    assert len(b["rows"])==1 and b["next_offset"] is None
    assert {r["id"] for r in a["rows"]+b["rows"]}==set(ids)
    detail=read_project(f.db,"owner",{"operation":"strategy","strategy_id":ids[0][:12]})
    assert detail["rows"][0]["definition"]==SPEC
    assert detail["rows"][0]["open"]==0
    with pytest.raises(ValueError): read_project(f.db,"owner",{"operation":"strategy","strategy_id":"bad"})
    with pytest.raises(ValueError): read_project(f.db,"owner",{"operation":"delete"})
    with pytest.raises(ValueError): read_project(f.db,"owner",{"operation":"system","sql":"SELECT * FROM live_credentials"})
    f.db.close()

def test_live_queries_are_owner_scoped(tmp_path):
    path,f,ids=setup(tmp_path)
    f.db.execute("CREATE TABLE live_strategy_preferences(telegram_id TEXT,strategy_id TEXT,settings TEXT,updated_ts REAL)")
    f.db.execute("INSERT INTO live_strategy_preferences VALUES(?,?,?,?)",("owner",ids[0],"{}",10))
    f.db.execute("INSERT INTO live_strategy_preferences VALUES(?,?,?,?)",("other",ids[1],"{}",10))
    f.db.execute("CREATE TABLE live_credentials(telegram_id TEXT,ciphertext TEXT)")
    f.db.execute("INSERT INTO live_credentials VALUES(?,?)",("owner","never-return-this"))
    f.db.commit()
    answer=read_project(f.db,"owner",{"operation":"live"})
    assert [r["strategy_id"] for r in answer["bindings"]]==[ids[0]]
    assert "never-return-this" not in json.dumps(answer)
    assert ids[1] not in json.dumps(answer)
    f.db.close()

def test_forward_evidence_and_trade_lookup(tmp_path):
    path,f,ids=setup(tmp_path)
    f.evidence(ids[0],"forward",1,2,{"closed":0})
    f.evidence(ids[0],"backtest",1,2,{"closed":100})
    r=read_project(f.db,"owner",{"operation":"evidence","strategy_id":ids[0]})
    assert [x["phase"] for x in r["rows"]]==["forward"]
    trades=read_project(f.db,"owner",{"operation":"trades","strategy_id":ids[0],"status":"open"})
    assert trades["total"]==0 and trades["rows"]==[]
    f.db.close()

def test_model_can_retrieve_exact_strategy(tmp_path,monkeypatch):
    path,f,ids=setup(tmp_path); f.db.close()
    monkeypatch.setenv("OPENAI_API_KEY","test")
    monkeypatch.setenv("STRATEGY_MODEL","test")
    calls=[]
    class Response:
        def __init__(self,message): self.message=message
        def raise_for_status(self): pass
        def json(self): return {"choices":[{"message":self.message}]}
    def post(url,**kw):
        req=kw["json"]; calls.append(req)
        if len(calls)==1:
            assert req["tools"][0]["function"]["name"]=="read_project"
            return Response({"content":None,"tool_calls":[{"id":"c1","type":"function","function":{"name":"read_project","arguments":json.dumps({"operation":"strategy","strategy_id":ids[0]})}}]})
        data=json.loads(req["messages"][-1]["content"])
        assert data["rows"][0]["id"]==ids[0]
        return Response({"content":json.dumps({"answer":"Verified strategy","generation_config":None})})
    monkeypatch.setattr(assistant_service.httpx,"post",post)
    result=assistant_service.chat(path,"owner","Inspect strategy "+ids[0])
    assert result["answer"]=="Verified strategy" and result["draft_id"] is None
    assert len(calls)==2
