"""Synthetic forward-event unit fixtures, never historical market replay."""
import json
import pytest
from universal import UniversalLedger
from independent_paper_execution import ensure_schema,consume_tick

STREAM="shortedge:trades:live"

def seed(ledger,account="a",pid="p"):
    ensure_schema(ledger.db)
    ledger.account(account)
    assert ledger.open(pid,account,"BINANCE:BTCUSDT","long",100,100,1,.06,95,110,200)
    with ledger.db:
        # Deliberately pre-provision test ownership. No production transition exists.
        ledger.db.execute("INSERT INTO research_exit_ownership VALUES(?,?,?,?)",(pid,"independent",1,"1000-0"))
        ledger.db.execute("INSERT INTO research_independent_progress VALUES(?,?,?,?,?,?,?)",
                          (pid,1,STREAM,"1000-0",100,101.,json.dumps({"trail_pct":.05})))

def tick(n,price,ts=102,stream=STREAM):
    return {"symbol":"BINANCE:BTCUSDT","id":str(n),"ts":str(ts),"price":str(price),
            "primary_stream":stream,"primary_event_id":str(1000+n-100)+"-0"}

def test_fenced_consumer_closes_once_after_independent_trailing_stop(tmp_path):
    l=UniversalLedger(tmp_path/"independent.db")
    try:
        seed(l)
        assert not l.close("p",102,94,.06,0,"stop")
        assert consume_tick(l,"p",0,tick(101,108),102.1)=="not_owner"
        assert consume_tick(l,"p",1,tick(102,108),102.1)=="sequence_gap"
        assert consume_tick(l,"p",1,tick(101,108),102.1)=="protected"
        assert l.db.execute("SELECT stop FROM research_positions WHERE id='p'").fetchone()[0]==pytest.approx(102.6)
        assert consume_tick(l,"p",1,tick(101,108),102.1)=="duplicate_or_old"
        assert consume_tick(l,"p",1,tick(102,102,103),103.1)=="closed"
        assert consume_tick(l,"p",1,tick(102,102,103),103.1)=="not_open"
        p=l.db.execute("SELECT reason,exit_price FROM research_positions WHERE id='p'").fetchone()
        assert p[0]=="stop" and p[1]==pytest.approx(102*.9995)
        origin=json.loads(l.db.execute("SELECT payload FROM research_fill_origin WHERE trade_id='p' AND leg='exit'").fetchone()[0])
        assert origin["exit_epoch"]==1 and origin["exit_owner"]=="independent"
        assert l.db.execute("SELECT closed FROM research_forward_stats WHERE account_id='a'").fetchone()[0]==1
        assert l.db.execute("SELECT aggregate_id FROM research_independent_progress WHERE position_id='p'").fetchone()[0]==102
    finally:l.db.close()

def test_fenced_consumer_rollback_preserves_progress_balance_and_open_state(tmp_path,monkeypatch):
    import research_evolution
    l=UniversalLedger(tmp_path/"failure.db")
    try:
        seed(l)
        balance=l.db.execute("SELECT balance FROM research_accounts WHERE id='a'").fetchone()[0]
        def fail(*args,**kwargs):raise RuntimeError("outbox failure")
        with monkeypatch.context() as m:
            m.setattr(research_evolution,"enqueue_profile",fail)
            with pytest.raises(RuntimeError,match="outbox failure"):
                consume_tick(l,"p",1,tick(101,94),102.1)
        assert l.db.execute("SELECT exit_ts FROM research_positions WHERE id='p'").fetchone()[0] is None
        assert l.db.execute("SELECT balance FROM research_accounts WHERE id='a'").fetchone()[0]==balance
        assert l.db.execute("SELECT aggregate_id FROM research_independent_progress WHERE position_id='p'").fetchone()[0]==100
        assert l.db.execute("SELECT count(*) FROM research_position_excursions WHERE id='p'").fetchone()[0]==0
        assert consume_tick(l,"p",1,tick(101,94),102.1)=="closed"
    finally:l.db.close()
