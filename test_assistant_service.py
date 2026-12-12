import json
import sqlite3

import assistant_service
from factory import Factory


def database(tmp_path):
    path=str(tmp_path/"assistant.sqlite")
    factory=Factory(path)
    sid=factory.register({"direction":"short","entries":{"short":[{"feature":"rsi","frame":300,"op":">","value":75}]},"stop_pct":.03,"target_pct":.08},"Fade overbought momentum after confirmation")
    factory.db.execute("CREATE TABLE research_accounts(id TEXT PRIMARY KEY,initial_balance REAL,balance REAL)")
    factory.db.execute("CREATE TABLE research_positions(id TEXT PRIMARY KEY,account_id TEXT,exit_ts REAL,realized REAL)")
    factory.db.execute("INSERT INTO research_accounts VALUES(?,?,?)",(sid,1000,1075))
    factory.db.commit(); factory.db.close()
    return path


def test_project_context_contains_real_strategy_data(tmp_path):
    path=database(tmp_path); db=sqlite3.connect(path); db.row_factory=sqlite3.Row
    context=assistant_service.project_context(db,"123")
    assert context["strategy_count"]==1
    assert context["best_and_worst_strategies"][0]["balance"]==1075
    assert context["best_and_worst_strategies"][0]["definition"]["direction"]=="short"


def test_chat_persists_conversation_and_requires_confirmation(tmp_path,monkeypatch):
    path=database(tmp_path)
    output={"answer":"I suggest testing a selective reversal.","generation_config":{"count":3,"direction":"short","style":"swing","strictness":"strict","notes":"Wait for an overextended pump and confirmed bearish structure before entering.","execution":{"market":"pump_swings","daily_max":3,"cooldown":3600,"leverage":12,"risk_pct":.01,"max_positions":3,"one_per_day":True}}}
    class Response:
        def raise_for_status(self): pass
        def json(self): return {"choices":[{"message":{"content":json.dumps(output)}}]}
    monkeypatch.setattr(assistant_service.httpx,"post",lambda *a,**k:Response())
    monkeypatch.setenv("OPENAI_API_KEY","test"); monkeypatch.setenv("STRATEGY_MODEL","test")
    result=assistant_service.chat(path,"123","Make three pump reversal strategies")
    assert result["draft_id"]
    assert result["generation_config"]["execution"]["leverage"]==5
    assert assistant_service.pending_draft(path,"123",result["draft_id"])["count"]==3
    db=sqlite3.connect(path)
    assert db.execute("SELECT count(*) FROM assistant_messages").fetchone()[0]==2


def test_clear_history_cancels_pending_drafts(tmp_path):
    path=database(tmp_path); db=sqlite3.connect(path)
    assistant_service.ensure_schema(db)
    db.execute("INSERT INTO assistant_drafts VALUES('draft','123','{}',?,'pending',NULL)",(1,)); db.commit(); db.close()
    assistant_service.clear_history(path,"123")
    db=sqlite3.connect(path)
    assert db.execute("SELECT status FROM assistant_drafts").fetchone()[0]=="cancelled"


def test_top5_cohort_is_persistent_and_excludes_legacy_accounts(tmp_path,monkeypatch):
    path=database(tmp_path)
    f=Factory(path)
    base=f.db.execute("SELECT id,definition FROM strategy_registry").fetchone()
    parent=base["id"]
    spec=json.loads(base["definition"])
    clone=f.register(dict(spec,execution={"daily_max":0,"max_positions":3}),"24/7 top-5 clone of "+parent[:12]+": Test original",parent)
    legacy=f.register(dict(spec,target_pct=.09),"Legacy high balance")
    f.db.execute("INSERT INTO research_accounts VALUES(?,?,?)",(clone,1000,990))
    f.db.execute("INSERT INTO research_accounts VALUES(?,?,?)",(legacy,10000,10027.76))
    f.db.execute("INSERT INTO research_positions VALUES(?,?,?,?)",("trade",clone,100,-10))
    f.db.commit()
    ctx=assistant_service.project_context(f.db,"123")
    assert ctx["best_and_worst_strategies"][0]["id"]==parent
    assert ctx["best_and_worst_strategies"][0]["open"]==0
    assert [x["id"] for x in ctx["legacy_strategies"]]==[legacy]
    assert [x["id"] for x in ctx["top5_24_7_strategies"]]==[clone]
    f.db.close()
    def no_model(*args,**kwargs):
        raise AssertionError("Factual cohort lookup must not use the model")
    monkeypatch.setattr(assistant_service.httpx,"post",no_model)
    result=assistant_service.chat(path,"123","Lost my top 5 strategy's that have no min trades how they currently doing")
    assert clone[:12] in result["answer"]
    assert legacy[:12] not in result["answer"]
    assert "$990.00" in result["answer"]
    assert "-1.00%" in result["answer"]
    assert "Closed: 1" in result["answer"]
    assert result["draft_id"] is None


def test_empty_cohort_does_not_substitute_other_accounts(tmp_path):
    path=database(tmp_path)
    result=assistant_service.chat(path,"123","Show my top 5 unlimited daily trades strategies")
    assert "No matching" in result["answer"]
    assert result["draft_id"] is None
    assert not assistant_service.is_top5_cohort_query("Recreate top 5 24/7")
