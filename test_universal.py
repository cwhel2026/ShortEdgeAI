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
