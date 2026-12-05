from ledger import PaperLedger
import pytest

def test_restart_and_duplicate_fills(tmp_path):
    path=tmp_path/"paper.db"
    l=PaperLedger(path)
    args=("a","balanced","ABC",1,100,2,.12,103,94)
    assert l.open(*args)
    assert not l.open(*args)
    l.db.close()
    l=PaperLedger(path)
    assert l.summary()["open"]==1
    assert l.close("a",2,94,.1128,.1,"target")
    assert not l.close("a",3,90,.1,0,"target")
    assert l.summary()["closed"]==1
    assert l.summary()["realized_pnl"]==pytest.approx(11.6672)
    l.db.close()
