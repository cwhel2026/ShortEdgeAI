"""Synthetic routing/evaluation scale benchmarks (no leaderboard writes)."""
import hashlib
import json
import time

import pytest

from factory import canonical, validate
from research_features import FeatureDependencyGraph
from research_routing import StrategyRoutingIndex


def _synthetic_spec(frame, feature="rsi", idx=0):
    spec = {
        "direction": "long" if idx % 2 == 0 else "short",
        "entries": {
            ("long" if idx % 2 == 0 else "short"): [
                {"feature": feature, "frame": frame, "op": "<", "value": 30 + (idx % 5)}
            ]
        },
        "stop_pct": 0.02,
        "target_pct": 0.04,
    }
    validate(spec)
    return spec


def _build_catalog(n):
    catalog = {}
    frames = (60, 300, 900)
    features = ("rsi", "return_pct", "volume_ratio")
    for i in range(n):
        body = canonical(_synthetic_spec(frames[i % 3], features[i % 3], i))
        strategy_id = hashlib.sha256(f"bench-{i}-{body}".encode()).hexdigest()
        catalog[strategy_id] = (json.loads(body), (frames[i % 3],))
    return catalog


def _eval_pass(index, routed, features, ts):
    evaluated = 0
    missing = 0
    for strategy_id in routed:
        evaluated += 1
        required = index.features[strategy_id]
        if FeatureDependencyGraph.missing(required, features):
            missing += 1
            continue
        if not FeatureDependencyGraph.frames_ready(required, features, ts):
            missing += 1
    return evaluated, missing


@pytest.mark.parametrize("n", [100, 1000, 10000])
def test_routing_evaluation_counts(n):
    catalog = _build_catalog(n)
    index = StrategyRoutingIndex.from_catalog(catalog)
    changed = [60]
    symbol = "BINANCE:BTCUSDT"
    started = time.perf_counter()
    routed = index.route(symbol, changed, {})
    route_ms = (time.perf_counter() - started) * 1000
    features = {
        ("rsi", 60): 28.0,
        ("return_pct", 60): 0.5,
        ("volume_ratio", 60): 1.1,
        ("_bar_end", 60): 1000.0,
    }
    ts = 1000.0
    started = time.perf_counter()
    evaluated, missing_hits = _eval_pass(index, routed, features, ts)
    eval_ms = (time.perf_counter() - started) * 1000
  # Routed subset should be ~1/3 of catalog for a single-frame bar change (three frames).
    assert len(routed) == sum(1 for i in range(n) if i % 3 == 0)
    assert evaluated == len(routed)
    assert route_ms < 5000, f"routing too slow at n={n}: {route_ms:.1f}ms"
    assert eval_ms < 5000, f"eval too slow at n={n}: {eval_ms:.1f}ms"
    print(
        f"BENCH n={n} routed={len(routed)} evaluated={evaluated} "
        f"route_ms={route_ms:.2f} eval_ms={eval_ms:.2f}"
    )