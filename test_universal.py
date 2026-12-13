import pytest
from universal import UniversalLedger

def test_independent_accounts(tmp_path):
    path=tmp_path/"research.db"
    l=UniversalLedger(path)
    for a in ("L","S"):
        l.account(a,1000,150)
    assert l.open("l","L","ABC","long",1,100,1,1,95,110,100)
    assert l.open("s","S","ABC","short",1,100,1,1,105,90,100)
    assert not l.open("extra","L","XYZ","long",1,100,2,1,95,110,100)
    for id,side,stop in (("l",1,95),("s",-1,105)):
        p=l.db.execute("SELECT * FROM research_positions WHERE id=?",(id,)).fetchone()
        fill=stop*(1-side*.0005)
        assert p["qty"]*(abs(100-fill)+.0006*(100+fill))==pytest.approx(50)
        assert p["entry_fee"]==pytest.approx(p["qty"]*100*.0006)
    l.db.close()
    l=UniversalLedger(path)
    for id,account,sign in (("l","L",1),("s","S",-1)):
        p=l.db.execute("SELECT * FROM research_positions WHERE id=?",(id,)).fetchone()
        fee=110*p["qty"]*.0006
        assert l.close(id,2,110,fee,0,"target" if sign==1 else "stop")
        assert not l.close(id,2,110,fee,0,"stop")
        expected=1000+sign*10*p["qty"]-p["entry_fee"]-fee
        assert l.db.execute("SELECT balance FROM research_accounts WHERE id=?",(account,)).fetchone()[0]==pytest.approx(expected)
    l.db.close()

def test_reject_unsafe_stop_and_legacy_account(tmp_path):
    l=UniversalLedger(tmp_path/"risk.db")
    l.account("new")
    l.account("old",10000,2000)
    assert not l.open("wide","new","ABC","long",1,100,1,0,90,120,100)
    assert not l.open("legacy","old","ABC","long",1,100,1,0,95,120,100)
    l.db.close()


def test_close_rolls_back_every_ledger_mutation_on_analytics_enqueue_failure(tmp_path,monkeypatch):
    import research_evolution
    ledger=UniversalLedger(tmp_path/"atomic.db")
    ledger.account("a")
    assert ledger.open("p","a","BINANCE:BTCUSDT","long",100,100,1,.06,95,110,200)
    before=ledger.db.execute("SELECT balance FROM research_accounts WHERE id='a'").fetchone()[0]
    evidence={"symbol":"BINANCE:BTCUSDT","ts":150.,"price":110.,"exchange_trade_id":"123"}
    def fail(*args,**kwargs):raise RuntimeError("injected outbox failure")
    with monkeypatch.context() as m:
        m.setattr(research_evolution,"enqueue_profile",fail)
        with pytest.raises(RuntimeError,match="injected outbox"):
            ledger.close("p",150,110,.06,0,"target",price_evidence=evidence)
    assert ledger.db.execute("SELECT exit_ts FROM research_positions WHERE id='p'").fetchone()[0] is None
    assert ledger.db.execute("SELECT balance FROM research_accounts WHERE id='a'").fetchone()[0]==before
    assert ledger.db.execute("SELECT count(*) FROM research_fill_evidence WHERE trade_id='p' AND leg='exit'").fetchone()[0]==0
    assert ledger.db.execute("SELECT count(*) FROM research_forward_stats WHERE account_id='a'").fetchone()[0]==0
    assert ledger.close("p",150,110,.06,0,"target",price_evidence=evidence)
    assert not ledger.close("p",150,110,.06,0,"target",price_evidence=evidence)
    assert ledger.db.execute("SELECT closed FROM research_forward_stats WHERE account_id='a'").fetchone()[0]==1
    assert ledger.db.execute("SELECT revision FROM research_evolution_pending WHERE strategy_id='a'").fetchone()[0]==1
    ledger.db.close()

def test_close_rejects_stale_protection_snapshot(tmp_path):
    ledger=UniversalLedger(tmp_path/"stale.db")
    ledger.account("a")
    assert ledger.open("p","a","BINANCE:BTCUSDT","long",100,100,1,.06,95,110,200)
    old=dict(ledger.db.execute("SELECT * FROM research_positions WHERE id='p'").fetchone())
    with ledger.db:ledger.db.execute("UPDATE research_positions SET stop=98 WHERE id='p'")
    assert not ledger.close("p",150,94,.06,0,"stop",expected_position=old)
    assert ledger.db.execute("SELECT exit_ts FROM research_positions WHERE id='p'").fetchone()[0] is None
    current=dict(ledger.db.execute("SELECT * FROM research_positions WHERE id='p'").fetchone())
    assert ledger.close("p",150,94,.06,0,"stop",expected_position=current)
    ledger.db.close()
