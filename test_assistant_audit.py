import json
from factory import Factory
from universal import UniversalLedger
import assistant_service
from assistant_audit import is_system_audit

QUESTION="Audit my entire system, check the collector, scanner, trade tracking and live execution. Tell me everything that isn't working correctly."

def test_exact_telegram_question_returns_diagnostics_without_model(tmp_path,monkeypatch):
    path=str(tmp_path/"audit.sqlite")
    Factory(path).db.close()
    UniversalLedger(path).db.close()
    monkeypatch.delenv("REDIS_URL",raising=False)
    monkeypatch.delenv("EDGE_RAILWAY_PROJECT_TOKEN",raising=False)
    def forbidden(*args,**kwargs): raise AssertionError("Audit must work without model")
    monkeypatch.setattr(assistant_service.httpx,"post",forbidden)
    result=assistant_service.chat(path,"owner",QUESTION)
    for section in ("COLLECTOR / FEED","SCANNER","TRADE TRACKING","LIVE EXECUTION","RAILWAY","UNVERIFIED"):
        assert section in result["answer"]
    assert result["draft_id"] is None
    assert not is_system_audit("Create strategy after checking collector")
    assert not is_system_audit("Check scanner for strategy abcd1234")

def test_parallel_tool_calls_do_not_reject_request(tmp_path,monkeypatch):
    path=str(tmp_path/"parallel.sqlite")
    f=Factory(path)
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
            return Response({"content":None,"tool_calls":[{"id":str(i),"type":"function","function":{"name":"read_project","arguments":json.dumps({"operation":"system"})}} for i in range(10)]})
        records=[m for m in req["messages"] if m["role"]=="tool"]
        assert len(records)==10
        assert "Query budget reached" in records[-1]["content"]
        assert "tools" not in req
        return Response({"content":json.dumps({"answer":"Partial findings","generation_config":None})})
    monkeypatch.setattr(assistant_service.httpx,"post",post)
    result=assistant_service._ask_model(f.db,"owner",{"request":"Compare project checks"})
    assert result["answer"]=="Partial findings"
    f.db.close()
