import pytest
from universal import UniversalLedger

def test_independent_accounts(tmp_path):
    path=tmp_path/"research.db"
    l=UniversalLedger(path)
    for a in ("L","S"):
        l.account(a,1000,200)
    assert l.open("l","L","ABC","long",1,100,1,1,95,110,100)
    assert l.open("s","S","ABC","short",1,100,1,1,105,90,100)
    assert not l.open("extra","L","XYZ","long",1,100,2,1,95,110,100)
    l.db.close()
    l=UniversalLedger(path)
    assert l.close("l",2,110,1,0,"target")
    assert l.close("s",2,110,1,0,"stop")
    assert not l.close("s",2,110,1,0,"stop")
    assert l.db.execute("SELECT balance FROM research_accounts WHERE id='L'").fetchone()[0]==pytest.approx(1008)
    assert l.db.execute("SELECT balance FROM research_accounts WHERE id='S'").fetchone()[0]==pytest.approx(988)
    l.db.close()
