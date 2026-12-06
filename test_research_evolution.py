import json

from research_evolution import analyze_forward_closes, confidence_label, refresh_profile
from universal import UniversalLedger


def test_confidence_gates():
    assert confidence_label(10, 1.0, 2.0) == "insufficient_sample"
    assert confidence_label(35, -1.0, 0.8) == "mutation_watch"
    assert confidence_label(55, 2.0, 1.5) == "promotion_eligible"


def test_analyze_forward_closes_from_paper_only(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    ledger = UniversalLedger(path)
    ledger.account("strat")
    ledger.db.execute(
        "CREATE TABLE IF NOT EXISTS research_entry_context(id TEXT PRIMARY KEY, context TEXT NOT NULL)"
    )
    assert ledger.open(
        "t1", "strat", "BITUNIX:BTCUSDT", "long", 100, 100, 1, 0.06, 95, 110, 200
    )
    with ledger.db:
        ledger.db.execute(
            "INSERT INTO research_entry_context VALUES(?,?)",
            (
                "t1",
                json.dumps({"regimes": ["bullish"], "signal_ts": 100}),
            ),
        )
    assert ledger.close("t1", 150, 105, 0.06, 0, "target")
    profile = analyze_forward_closes(ledger.db, "strat")
    assert profile["metrics"]["closed"] == 1
    assert profile["confidence"] == "insufficient_sample"
    assert profile["regimes"].get("bullish") == 1
    refresh_profile(ledger.db, "strat")
    row = ledger.db.execute(
        "SELECT confidence FROM research_evolution_profile WHERE strategy_id=?",
        ("strat",),
    ).fetchone()
    assert row[0] == "insufficient_sample"
    ledger.db.close()