import pytest
from paper_engine import PaperEngine

def test_restart_stop(tmp_path):
    path=tmp_path/"paper.db"
    e=PaperEngine(path,fee_bps=0,slippage_bps=0)
    assert e.enter("signal1","balanced","ABC",1,100,200)
    e.account.db.close()
    e=PaperEngine(path,fee_bps=0,slippage_bps=0)
    assert e.observe("ABC",2,110)==["signal1"]
    assert e.observe("ABC",2,110)==[]
    assert e.account.summary()["realized_pnl"]==pytest.approx(-20)
    e.account.db.close()

def test_stale_tick(tmp_path):
    e=PaperEngine(tmp_path/"paper.db")
    e.enter("s","balanced","ABC",1,100,200)
    e.observe("ABC",3,100)
    assert e.observe("ABC",2,120)==[]
    assert e.account.summary()["open"]==1
    e.account.db.close()
