"""E2E-style forward research path benchmarks (sqlite; no leaderboard pollution)."""
import hashlib
import json
import time

import pytest

from factory import canonical, validate
from research_indicator_store import load_frame, save_frame
from research_partition import partition_for_symbol, trade_stream_for_symbol
from research_routing import StrategyRoutingIndex
from research_stats_incremental import record_close


def _spec(frame=60, idx=0):
    spec = {
        "direction": "long",
        "entries": {"long": [{"feature": "rsi", "frame": frame, "op": "<", "value": 30}]},
        "stop_pct": 0.02,
        "target_pct": 0.04,
    }
    validate(spec)
    return spec


def _catalog(n):
    catalog = {}
    frames = (60, 300, 900)
    for i in range(n):
        body = canonical(_spec(frames[i % 3], i))
        sid = hashlib.sha256(f"e2e-{i}-{body}".encode()).hexdigest()
        catalog[sid] = (json.loads(body), (frames[i % 3],))
    return catalog


@pytest.mark.parametrize("n", [100, 1000, 5000])
def test_e2e_partition_routing_indicator_path(tmp_path, n):
    from storage import connect

    db = connect(str(tmp_path / f"bench-{n}.sqlite"))
    catalog = _catalog(n)
    index = StrategyRoutingIndex.from_catalog(catalog)
    symbols = [f"BINANCE:SYM{i % 200}" for i in range(50)]
    worker_count = 4
    started = time.perf_counter()
    routes = 0
    persists = 0
    for symbol in symbols:
        stream = trade_stream_for_symbol(symbol, worker_count)
        assert stream.startswith("shortedge:trades")
        partition_for_symbol(symbol, worker_count)
        routed = index.route(symbol, [60], {})
        routes += len(routed)
        values = {("rsi", 60): 25.0, ("_bar_end", 60): 1000.0}
        save_frame(db, symbol, 60, 1000.0, values)
        if load_frame(db, symbol, 60):
            persists += 1
        if routed:
            account = next(iter(routed))
            record_close(db, account, 1.5)
    elapsed_ms = (time.perf_counter() - started) * 1000
    print(
        f"E2E n={n} symbols=50 routes={routes} indicator_hits={persists} ms={elapsed_ms:.2f}"
    )
    assert routes > 0
    assert persists == len(symbols)
    db.close()