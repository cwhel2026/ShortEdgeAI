import json

from factory import validate, canonical
from research_routing import StrategyRoutingIndex, market_allowed, rule_features


def _spec(frame=60, feature="rsi", market="all"):
    spec = {
        "direction": "long",
        "entries": {"long": [{"feature": feature, "frame": frame, "op": "<", "value": 30}]},
        "stop_pct": 0.02,
        "target_pct": 0.04,
        "execution": {"market": market},
    }
    validate(spec)
    return spec


def test_rule_features_collects_entries():
    spec = _spec()
    assert ("rsi", 60) in rule_features(spec)


def test_route_filters_by_frame_and_market():
    index = StrategyRoutingIndex()
    index.add("a", _spec(frame=60))
    index.add("b", _spec(frame=300))
    index.add("c", _spec(frame=60, market="gainers10"))
    routed = index.route("BITUNIX:BTCUSDT", [60], {"gainers": ["OTHER"]})
    assert routed == {"a"}
    assert market_allowed(
        _spec(market="gainers10"), "BITUNIX:BTCUSDT", {"gainers": ["BITUNIX:BTCUSDT"] + ["OTHER"] * 9}
    )


def test_from_rows_json_definitions():
    body = canonical(_spec(frame=300))
    rows = [("s1", body)]
    index = StrategyRoutingIndex.from_rows(rows)
    assert index.candidate_ids([300]) == {"s1"}
    assert ("rsi", 300) in index.features["s1"]