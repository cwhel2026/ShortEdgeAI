from decimal import Decimal
import pytest
from universal import UniversalLedger
from native_paper import ensure as ensure_native
from native_funding_evidence import ensure_schema as ensure_evidence,record_settlements
from native_funding_accounting import ensure_schema,reconcile_position,reconcile_batch

def setup(path,side="long"):
    l=UniversalLedger(path)
    ensure_native(l.db)
    ensure_evidence(l.db,now=120)
    ensure_schema(l.db,now=130)
    l.account("funded")
    assert l.open("trade","funded","BITUNIX:BTCUSDT",side,100,100,1,.06,
                  95 if side=="long" else 105,110 if side=="long" else 90,300)
    with l.db:
        l.db.execute("INSERT INTO native_paper_accounts VALUES(?,?,?)",("funded","parent",100))
    return l

def settle(l,ms=150000,rate=".001"):
    return record_settlements(l.db,"BTCUSDT",[{"fundingTime":str(ms),"fundingRate":rate,"markPrice":"110"}],120,200)

@pytest.mark.parametrize("side",["long","short"])
def test_closed_funding_is_applied_once_to_position_balance_and_statistics(tmp_path,side):
    l=setup(tmp_path/"funding.db",side)
    try:
        settle(l,125000)
        settle(l)
        assert reconcile_position(l.db,"trade",130)["status"]=="not_closed"
        assert l.close("trade",160,100,.06,0,"expiry")
        p=l.db.execute("SELECT qty,realized FROM research_positions WHERE id='trade'").fetchone()
        before=l.db.execute("SELECT balance FROM research_accounts WHERE id='funded'").fetchone()[0]
        expected=float(Decimal(str(p["qty"]))*Decimal(".11")*(1 if side=="long" else -1))
        result=reconcile_position(l.db,"trade",130,now=170)
        assert result["applied"]==1
        trade=l.db.execute("SELECT funding,realized FROM research_positions WHERE id='trade'").fetchone()
        assert trade[0]==pytest.approx(expected)
        assert trade[1]==pytest.approx(p["realized"]-expected)
        assert l.db.execute("SELECT balance FROM research_accounts WHERE id='funded'").fetchone()[0]==pytest.approx(before-expected)
        stats=l.db.execute("SELECT closed,wins,net_pnl FROM research_forward_stats WHERE account_id='funded'").fetchone()
        assert stats[0]==1 and stats[1]==int(trade[1]>0)
        assert stats[2]==pytest.approx(trade[1])
        assert reconcile_batch(l.db,130)["applied"]==0
        assert reconcile_position(l.db,"trade",130)["applied"]==0
    finally:l.db.close()

def test_late_evidence_and_atomic_rollback(tmp_path,monkeypatch):
    import research_evolution
    l=setup(tmp_path/"late.db")
    try:
        assert l.close("trade",160,100,.06,0,"expiry")
        settle(l)
        before=l.db.execute("SELECT balance FROM research_accounts WHERE id='funded'").fetchone()[0]
        def fail(*args):raise RuntimeError("injected")
        with monkeypatch.context() as m:
            m.setattr(research_evolution,"enqueue_profile",fail)
            with pytest.raises(RuntimeError):reconcile_position(l.db,"trade",130)
        assert l.db.execute("SELECT balance FROM research_accounts WHERE id='funded'").fetchone()[0]==before
        assert l.db.execute("SELECT funding FROM research_positions WHERE id='trade'").fetchone()[0]==0
        assert l.db.execute("SELECT COUNT(*) FROM native_funding_applied").fetchone()[0]==0
        assert reconcile_position(l.db,"trade",130)["applied"]==1
    finally:l.db.close()

def test_conflicting_settlement_blocks_accounting(tmp_path):
    l=setup(tmp_path/"conflicts.db")
    try:
        settle(l)
        assert settle(l,rate=".002")["conflicts"]==1
        assert l.close("trade",160,100,.06,0,"expiry")
        assert reconcile_position(l.db,"trade",130)["status"]=="conflicting_evidence"
        assert reconcile_batch(l.db,130)["applied"]==0
    finally:l.db.close()
