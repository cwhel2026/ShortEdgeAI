"""Pipeline wiring: modules exercised together on the forward execution path."""
import hashlib
import json
import os

from dynamic import DynamicWorker
from factory import canonical, validate
from research_capacity import ResearchCapacityManager
from research_indicator_store import load_frame, save_frame
from research_leases import PartitionLeaseManager, entry_claim_key, try_claim
from research_partition import consumer_stream, load_shard_config, partition_for_symbol
from universal import UniversalLedger


def _spec(frame=60):
    spec = {
        "direction": "long",
        "entries": {"long": [{"feature": "rsi", "frame": frame, "op": "<", "value": 30}]},
        "stop_pct": 0.02,
        "target_pct": 0.04,
    }
    validate(spec)
    return spec


def test_event_worker_module_graph_importable():
    import event_worker  # noqa: F401
    from event_worker import entry_is_fresh, research_tick_active, research_universe

    assert entry_is_fresh(100, 103) is True
    assert entry_is_fresh(100, 200) is False
    universe = research_universe({"BINANCE:BTCUSDT"}, {"BITUNIX:ETHUSDT"}, "BITUNIX")
    assert "BITUNIX:ETHUSDT" in universe
    assert research_tick_active("BITUNIX:ETHUSDT", "BITUNIX", {"BINANCE:BTCUSDT"}, universe)


def test_partition_lease_indicator_route_open_close_path(tmp_path, monkeypatch):
    monkeypatch.setenv("RESEARCH_WORKER_COUNT", "2")
    monkeypatch.setenv("RESEARCH_WORKER_ID", "1")
    monkeypatch.setenv("RESEARCH_EXECUTION_ROLE", "shard")
    path = str(tmp_path / "wire.sqlite")
    shard = load_shard_config()
    stream = consumer_stream(shard)
    assert "p1" in stream or stream.endswith(":p1")
    symbol = "BINANCE:SYM0USDT"
    assert partition_for_symbol(symbol, 2) in (0, 1)

    worker = DynamicWorker(path)
    body = canonical(_spec())
    sid = hashlib.sha256(b"wire-strategy").hexdigest()
    worker.activate(sid, json.loads(body))
    worker.refresh_catalog()
    worker.ledger.account(sid)
    ResearchCapacityManager(worker.db, limit=100).promote(sid)

    leases = PartitionLeaseManager(worker.db, shard.worker_id, "wire-holder")
    acquired, fence = leases.acquire()
    assert acquired
    worker.lease_holder = "wire-holder"
    worker.fence_token = fence

    bar_end = 1000.0
    feats = {
        ("_bar_end", 60): bar_end,
        ("rsi", 60): 25.0,
        ("return_pct", 60): 0.5,
        ("atr_pct", 60): 0.2,
        ("ema_distance", 60): 0.1,
        ("volume_ratio", 60): 1.0,
    }
    save_frame(worker.db, symbol, 60, bar_end, {k: v for k, v in feats.items() if k[1] == 60})
    assert load_frame(worker.db, symbol, 60)

    ts = bar_end + 1
    assert try_claim(
        worker.db, entry_claim_key(sid, symbol, bar_end, "long"), worker.lease_holder, fence
    )
    worker.observe(symbol, ts, 100.0, feats, allow_entries=True, catalog_refreshed=True)
    pending = worker.db.execute(
        "SELECT 1 FROM dynamic_pending WHERE account_id=?", (sid,)
    ).fetchone()
    assert pending
    worker.observe(symbol, ts + 0.1, 100.0, feats, allow_entries=True, catalog_refreshed=True)
    open_row = worker.db.execute(
        "SELECT id FROM research_positions WHERE account_id=? AND exit_ts IS NULL", (sid,)
    ).fetchone()
    assert open_row
    pos_id = open_row["id"]
    worker.observe(
        symbol,
        ts + 1,
        104.0,
        feats,
        allow_entries=False,
        bar_high=104.5,
        bar_low=99.0,
        catalog_refreshed=True,
    )
    closed = worker.db.execute(
        "SELECT reason FROM research_positions WHERE id=?", (pos_id,)
    ).fetchone()
    assert closed["reason"] == "target"
    exc = worker.db.execute(
        "SELECT mfe_pct FROM research_position_excursions WHERE id=?", (pos_id,)
    ).fetchone()
    assert exc is not None
    # Closing persists a durable analytics job, not a synchronous profile.
    assert worker.db.execute("SELECT revision FROM research_evolution_pending WHERE strategy_id=?",(sid,)).fetchone()[0]==1
    from research_evolution import drain_pending_profiles
    assert drain_pending_profiles(worker.db)["remaining"]==0
    profile = worker.db.execute(
        "SELECT confidence FROM research_evolution_profile WHERE strategy_id=?", (sid,)
    ).fetchone()
    assert profile is not None
    worker.db.close()