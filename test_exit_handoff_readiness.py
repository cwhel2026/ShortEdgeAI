import pytest
from universal import UniversalLedger
from research_continuity import Coverage
from exit_handoff_readiness import inspect_positions

def test_handoff_reports_coverage_gaps_and_never_authorizes_transfer(tmp_path):
    l=UniversalLedger(tmp_path/"ready.db")
    try:
        l.account("a")
        assert l.open("p","a","BINANCE:BTCUSDT","long",100,100,1,.06,95,110,200,
                     price_evidence={"symbol":"BINANCE:BTCUSDT","ts":100,"price":100,"exchange_trade_id":"100"})
        coverage=Coverage(l.db)
        with l.db:
            l.db.execute("INSERT INTO research_prices VALUES(?,?,?)",("BINANCE:BTCUSDT",102,101))
        coverage.observe("BINANCE:BTCUSDT","100",100)
        coverage.observe("BINANCE:BTCUSDT","101",102)
        coverage.flush()
        result=inspect_positions(l.db,now=103)
        assert result["base_model_supported"]==1
        assert result["positions"][0]["blockers"]==[]
        assert result["transfer_enabled"] is False
        coverage.observe("BINANCE:BTCUSDT","103",104)
        coverage.flush()
        result=inspect_positions(l.db,now=105)
        assert result["blocker_counts"]["coverage_gap_detected"]==1
        assert inspect_positions(l.db,now=140)["blocker_counts"]["mark_stale_or_invalid"]==1
    finally:l.db.close()
