import pytest
from native_maintenance_diagnostics import maintenance_snapshot

def pos(side="long"):
    return {"symbol":"BITUNIX:BTCUSDT","side":side,"entry":100.,"qty":2.,
            "risk_leverage":10,"entry_ts":100.}

def contract():
    return {"symbol":"BITUNIX:BTCUSDT","ts":101.,"tiers":[
        {"lo":0,"hi":200,"maintenance":.005},{"lo":200,"hi":1000,"maintenance":.01}]}

def mark(price,ts=110.):
    return {"mark_price":price,"mark_received_ts":ts}

def test_long_short_margin_diagnostics_at_current_notional():
    p=maintenance_snapshot(pos(),contract(),mark(95),111)
    assert p["modeled_initial_margin"]==20
    assert p["unrealized_pnl_before_fees"]==-10
    assert p["modeled_maintenance"]==pytest.approx(.95)
    assert p["modeled_margin_excess"]==pytest.approx(9.05)
    assert not p["modeled_buffer_breached"]
    assert maintenance_snapshot(pos(),contract(),mark(90),111)["modeled_buffer_breached"]
    short=maintenance_snapshot(pos("short"),contract(),mark(110),111)
    assert short["modeled_maintenance"]==pytest.approx(2.2)
    assert short["modeled_buffer_breached"]
    assert short["liquidation_enabled"] is False
    assert short["authoritative"] is False

def test_unavailable_evidence_never_becomes_liquidation():
    for c,m,t,expected in [(None,mark(100),111,"missing_evidence"),
                           (contract(),mark(100),126,"stale_evidence"),
                           (contract(),mark(float("nan")),111,"invalid_evidence"),
                           (contract(),mark(100,112),111,"stale_evidence"),
                           (contract(),mark(500),111,"tier_unavailable"),
                           ({**contract(),"symbol":"BITUNIX:ETHUSDT"},mark(100),111,"wrong_source")]:
        result=maintenance_snapshot(pos(),c,m,t)
        assert result["status"]==expected
        assert result["liquidation_enabled"] is False
        assert "modeled_buffer_breached" not in result
