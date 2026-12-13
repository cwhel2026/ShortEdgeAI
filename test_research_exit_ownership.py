import pytest
from universal import UniversalLedger
from research_exit_ownership import read_fence,research_authorized,update_research_stop

def test_legacy_default_and_reserved_independent_fence(tmp_path):
    l=UniversalLedger(tmp_path/"fence.db")
    try:
        l.account("a")
        assert l.open("p","a","BINANCE:BTCUSDT","long",100,100,1,.06,95,110,200)
        assert read_fence(l.db,"p").epoch==0
        assert update_research_stop(l.db,"p",95,96)
        assert not update_research_stop(l.db,"p",95,97)
        # Test fixture only. Production has no transfer API.
        with l.db:
            l.db.execute("INSERT INTO research_exit_ownership VALUES(?,?,?,?)",("p","independent",1,"100-1"))
        assert not research_authorized(l.db,"p")
        assert not update_research_stop(l.db,"p",96,97)
        assert not l.close("p",150,94,.06,0,"stop")
        assert l.db.execute("SELECT exit_ts FROM research_positions WHERE id='p'").fetchone()[0] is None
        with l.db:
            l.db.execute("UPDATE research_exit_ownership SET owner='research',epoch=2 WHERE position_id='p'")
        assert not research_authorized(l.db,"p",1)
        assert research_authorized(l.db,"p",2)
        assert not l.close("p",150,94,.06,0,"stop")
        # No production handoff or failback is enabled in this release.
    finally:l.db.close()

def test_legacy_ownership_preserves_normal_close(tmp_path):
    l=UniversalLedger(tmp_path/"legacy.db")
    try:
        l.account("a")
        assert l.open("p","a","BINANCE:BTCUSDT","long",100,100,1,.06,95,110,200)
        assert l.close("p",150,94,.06,0,"stop")
        assert not l.close("p",151,93,.06,0,"stop")
    finally:l.db.close()
