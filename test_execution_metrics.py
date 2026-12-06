from collections import deque

from execution_metrics import read_metrics, write_metrics
from event_worker import history_ready, readiness_snapshot, research_tick_active, research_universe
from features import Features


def test_write_and_read_metrics(tmp_path):
    from storage import connect

    db = connect(tmp_path / "m.sqlite")
    try:
        write_metrics(
            db,
            {"queue_depth": 10, "throughput_eps": 200.5, "indicator_readiness": {"BINANCE": {}}},
            now=1000,
        )
        out = read_metrics(db)
        assert out["queue_depth"] == 10
        assert out["collected_at"] == 1000
    finally:
        db.close()


def test_history_ready_requires_contiguous_tail():
    frame = 60
    history = deque([[i, 1, 1, 1, None, 1, 1] for i in range(26)])
    end = 26 * frame  # last completed bucket index is 25
    assert history_ready(history, frame, end)
    history[-1][0] = 50
    assert not history_ready(history, frame, end)


def test_research_universe_includes_open_positions():
    uni = research_universe({"BINANCE:AAA"}, {"BINANCE:BBB"}, "BINANCE")
    assert "BINANCE:AAA" in uni
    assert "BINANCE:BBB" in uni


def test_research_tick_active_respects_eligible_set():
    eligible = {"BINANCE:AAA"}
    research = research_universe(eligible, set(), "BINANCE")
    assert research_tick_active("BINANCE:AAA", "BINANCE", eligible, research)
    assert not research_tick_active("BINANCE:ZZZ", "BINANCE", eligible, research)


def test_readiness_snapshot_percent(tmp_path):
    features = Features()
    for i in range(26):
        features.history["BINANCE:BTCUSDT", 60].append([i, 1, 1, 1, None, 1, 1])
        features.calculate("BINANCE:BTCUSDT", 60, features.history["BINANCE:BTCUSDT", 60])
    snap = readiness_snapshot(features, 26 * 60 + 30)
    frame = snap["BINANCE"]["60"]
    assert frame["series"] == 1
    assert frame["ready"] == 1
    assert frame["pct"] == 100.0