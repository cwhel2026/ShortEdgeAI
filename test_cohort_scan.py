import time
import json
from dynamic import DynamicWorker
from factory import Factory
from cohort_scan import read_status
from scheduler import retire_overexposed

def test_owner_cohort_receives_slot_under_hard_cap(tmp_path,monkeypatch):
    monkeypatch.setenv("RESEARCH_ACTIVE_STRATEGY_LIMIT","2")
    monkeypatch.setenv("RESEARCH_ACTIVE_LEADERBOARD_PIN","2")
    monkeypatch.setenv("RESEARCH_AUTO_RESUME_TOP_LEADERBOARD","0")
    path=str(tmp_path/"cohort.sqlite")
    w=DynamicWorker(path)
    f=Factory(path)
    spec={"direction":"long","entries":{"long":[{"feature":"rsi","frame":60,"op":">","value":50}]},"stop_pct":.02,"target_pct":.05}
    parent=f.register(spec,"Original")
    other=f.register(dict(spec,target_pct=.06),"Another")
    cloned=dict(spec,execution={"daily_max":0,"max_positions":3,"cooldown":0,"one_per_day":False})
    child=f.register(cloned,"24/7 top-5 clone of "+parent[:12]+": Original",parent)
    f.db.close()
    for sid,definition in ((parent,spec),(other,dict(spec,target_pct=.06)),(child,cloned)):
        w.activate(sid,definition)
    w.db.execute("UPDATE research_accounts SET balance=1100 WHERE id=?",(parent,))
    w.db.execute("UPDATE research_accounts SET balance=1050 WHERE id=?",(other,))
    w.db.commit()
    w.refresh_catalog()
    assert child in w.routing_index.specs
    assert len(w.catalog)==2
    assert read_status(w.db,child)["reason"]=="scanning"
    ts=time.time()
    w.observe("BINANCE:BTCUSDT",ts,100,{("rsi",60):60,("_bar_end",60):ts})
    w.observe("BINANCE:BTCUSDT",ts+.1,100,{},allow_entries=True)
    assert any(p["account_id"]==child for p in w.positions("BINANCE:BTCUSDT"))
    assert json.loads(w.db.execute("SELECT definition FROM strategy_registry WHERE id=?",(child,)).fetchone()[0])==cloned
    w.db.execute("INSERT INTO research_paused VALUES(?)",(child,))
    w.db.commit();w.refresh_at=0;w.refresh_catalog()
    assert child not in w.catalog
    assert read_status(w.db,child)["reason"]=="paused"
    w.db.close()

def test_unlimited_cohort_not_retired_for_frequency(tmp_path,monkeypatch):
    path=str(tmp_path/"frequency.sqlite")
    w=DynamicWorker(path)
    f=Factory(path)
    spec={"direction":"long","entries":{"long":[{"feature":"rsi","frame":60,"op":">","value":50}]},"stop_pct":.02,"target_pct":.05}
    parent=f.register(spec,"Original")
    clone_spec=dict(spec,execution={"daily_max":0,"max_positions":3,"cooldown":0,"one_per_day":False})
    child=f.register(clone_spec,"24/7 top-5 clone of "+parent[:12]+": Original",parent)
    f.db.close()
    w.activate(parent,spec);w.activate(child,clone_spec)
    for sid in (parent,child):
        for i in range(20):
            w.db.execute("""INSERT INTO research_positions(id,account_id,symbol,side,entry_ts,entry,qty,entry_fee,stop,target,expires,exit_ts,exit_price,exit_fee,funding,realized,reason)
             VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)""",(sid+str(i),sid,"BINANCE:BTCUSDT","long",i*60,100,1,.06,98,105,10000,i*60+1,105,.06,0,4.88,"target"))
    w.db.commit();w.db.close()
    retired=retire_overexposed(path)
    assert parent in retired and child not in retired
