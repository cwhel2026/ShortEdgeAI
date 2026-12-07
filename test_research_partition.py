import os

import pytest

from research_partition import (
    advisory_lock_key,
    consumer_group,
    consumer_stream,
    load_shard_config,
    owns_symbol,
    partition_for_symbol,
    trade_stream_for_symbol,
    live_stream_for_symbol,
    consumer_live_stream,
)


def test_partition_is_stable_and_balanced():
    symbols = [f"BINANCE:SYM{i}" for i in range(500)]
    counts = [0, 0, 0, 0]
    for symbol in symbols:
        counts[partition_for_symbol(symbol, 4)] += 1
    assert all(c > 0 for c in counts)


def test_trade_stream_single_vs_sharded():
    sym = "BINANCE:BTCUSDT"
    assert trade_stream_for_symbol(sym, 1) == "shortedge:trades"
    assert trade_stream_for_symbol(sym, 4) == f"shortedge:trades:p{partition_for_symbol(sym, 4)}"


def test_consumer_stream_per_worker():
    from research_partition import WorkerShardConfig

    sym = "BINANCE:BTCUSDT"
    single = WorkerShardConfig("single", 0, 1)
    shard1 = WorkerShardConfig("shard", 1, 4)
    assert consumer_stream(single) == "shortedge:trades"
    assert consumer_stream(shard1) == "shortedge:trades:p1"
    assert consumer_group(shard1) == "execution-p1"
    assert live_stream_for_symbol(sym, 1) == "shortedge:trades:live"
    assert live_stream_for_symbol(sym, 4) == f"shortedge:trades:live:p{partition_for_symbol(sym, 4)}"
    assert consumer_live_stream(shard1) == "shortedge:trades:live:p1"


def test_advisory_lock_keys_unique_per_shard():
    from research_partition import WorkerShardConfig

    assert advisory_lock_key(WorkerShardConfig("single", 0, 1)) == advisory_lock_key(
        WorkerShardConfig("single", 0, 1)
    )
    assert advisory_lock_key(WorkerShardConfig("shard", 0, 2)) != advisory_lock_key(
        WorkerShardConfig("shard", 1, 2)
    )


def test_load_shard_config_env(monkeypatch):
    monkeypatch.setenv("RESEARCH_WORKER_ID", "2")
    monkeypatch.setenv("RESEARCH_WORKER_COUNT", "5")
    monkeypatch.setenv("RESEARCH_EXECUTION_ROLE", "shard")
    cfg = load_shard_config()
    assert cfg.worker_id == 2
    assert cfg.worker_count == 5
    assert owns_symbol("BINANCE:ETHUSDT", 2, 5) == (
        partition_for_symbol("BINANCE:ETHUSDT", 5) == 2
    )


def test_invalid_shard_config(monkeypatch):
    monkeypatch.setenv("RESEARCH_WORKER_ID", "3")
    monkeypatch.setenv("RESEARCH_WORKER_COUNT", "2")
    with pytest.raises(ValueError):
        load_shard_config()
