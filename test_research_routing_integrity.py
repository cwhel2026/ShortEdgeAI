"""Routing invariants: pre-routing entry timing, intrabar ticks, exit fidelity."""
import hashlib
import json

from dynamic import DynamicWorker
from factory import canonical, validate
from research_routing import StrategyRoutingIndex
from universal import UniversalLedger


def _long_rsi_spec(frame=60):
    spec = {
        "direction": "long",
        "entries": {"long": [{"feature": "rsi", "frame": frame, "op": "<", "value": 30}]},
        "stop_pct": 0.03,
        "target_pct": 0.06,
    }
    validate(spec)
    return spec


def _regime_features(bar_end, rsi=25.0, frame=60):
    """Features valid for market_regimes + entry rules at ts=bar_end+1."""
    return {
        ("_bar_end", frame): bar_end,
        ("rsi", frame): rsi,
        ("return_pct", frame): 0.5,
        ("atr_pct", frame): 0.2,
        ("ema_distance", frame): 0.1,
        ("volume_ratio", frame): 1.0,
    }


def _legacy_frame_candidates(frame_index, changed_frames):
    """Pre-routing candidate union from dynamic.frame_index (no market filter)."""
    out = set()
    for frame in changed_frames:
        out |= frame_index.get(frame, set())
    return out


def test_routing_invariant_candidate_set_equals_legacy_frame_index_union(tmp_path):
    """Routing must not drop strategies the legacy frame_index union would evaluate."""
    path = str(tmp_path / "paper.sqlite")
    worker = DynamicWorker(path)
    specs = []
    for idx, frame in enumerate((60, 300, 900)):
        body = canonical(_long_rsi_spec(frame))
        strategy_id = hashlib.sha256(f"route-{idx}-{body}".encode()).hexdigest()
        worker.activate(strategy_id, json.loads(body))
        specs.append((strategy_id, frame))
    worker.refresh_catalog()
    symbol = "BITUNIX:BTCUSDT"
    for changed in ([60], [300], [60, 300], []):
        legacy = _legacy_frame_candidates(worker.frame_index, changed)
        routed = worker.routing_index.route(symbol, changed, {})
        assert routed == legacy, f"changed={changed}"
    worker.db.close()


def test_routing_invariant_market_filter_only_narrows_candidates(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    worker = DynamicWorker(path)
    worker.activate("all", json.loads(canonical(_long_rsi_spec())))
    worker.activate(
        "gainer",
        json.loads(
            canonical({**_long_rsi_spec(), "execution": {"market": "gainers10"}})
        ),
    )
    worker.refresh_catalog()
    ranks = {"gainers": ["BINANCE:ETHUSDT"] + ["OTHER"] * 9}
    routed = worker.routing_index.route("BINANCE:ETHUSDT", [60], ranks)
    assert routed == {"all", "gainer"}
    filtered = worker.routing_index.route(
        "BINANCE:ETHUSDT", [60], {"gainers": ["BINANCE:BTCUSDT"] * 10}
    )
    assert filtered == {"all"}
    worker.db.close()


def test_routing_invariant_entry_eval_requires_bar_end_change(tmp_path):
    """INTRABAR: within-bar ticks do not re-run entry routing (unchanged from pre-routing)."""
    path = str(tmp_path / "paper.sqlite")
    worker = DynamicWorker(path)
    body = canonical(_long_rsi_spec())
    account = "acct-" + hashlib.sha256(body.encode()).hexdigest()[:8]
    worker.activate(account, json.loads(body))
    worker.refresh_catalog()
    symbol = "BITUNIX:BTCUSDT"
    features = _regime_features(120)
    ts = 121.0
    worker.observe(
        symbol, ts, 100.0, features, catalog_refreshed=True, market_ranks={}
    )
    pending_first = worker.db.execute("SELECT count(*) FROM dynamic_pending").fetchone()[0]
    assert pending_first == 1
    worker.observe(
        symbol,
        122.0,
        100.5,
        features,
        catalog_refreshed=True,
        market_ranks={},
    )
    assert worker.db.execute("SELECT count(*) FROM dynamic_pending").fetchone()[0] == 0
    assert (
        worker.db.execute(
            "SELECT count(*) FROM research_positions WHERE exit_ts IS NULL"
        ).fetchone()[0]
        == 1
    )
    worker.observe(
        symbol,
        123.0,
        100.6,
        features,
        catalog_refreshed=True,
        market_ranks={},
    )
    assert worker.db.execute("SELECT count(*) FROM dynamic_pending").fetchone()[0] == 0
    assert (
        worker.db.execute(
            "SELECT count(*) FROM research_positions WHERE exit_ts IS NULL"
        ).fetchone()[0]
        == 1
    )
    worker.db.close()


def test_routing_invariant_bar_change_entry_timing_matches_legacy_subset(tmp_path):
    """BAR-CHANGE: first bar-end advance enqueues pending exactly once (legacy timing)."""
    path = str(tmp_path / "paper.sqlite")
    worker = DynamicWorker(path)
    body = canonical(_long_rsi_spec())
    account = hashlib.sha256(body.encode()).hexdigest()
    worker.activate(account, json.loads(body))
    worker.refresh_catalog()
    symbol = "BITUNIX:BTCUSDT"
    worker.last_bars[symbol] = {60: 60}
    changed = [60]
    legacy = _legacy_frame_candidates(worker.frame_index, changed)
    assert worker.routing_index.route(symbol, changed, {}) == legacy
    features = _regime_features(120)
    worker.observe(symbol, 121.0, 100.0, features, catalog_refreshed=True)
    row = worker.db.execute(
        "SELECT account_id, ts FROM dynamic_pending"
    ).fetchone()
    assert row is not None
    assert row[0] == account
    assert row[1] == 121.0
    worker.db.close()


def test_routing_invariant_intrabar_pending_fill_without_bar_change(tmp_path):
    """TICK PATH: pending entries fill on subsequent ticks even when bar_end unchanged."""
    path = str(tmp_path / "paper.sqlite")
    worker = DynamicWorker(path)
    body = canonical(_long_rsi_spec())
    account = hashlib.sha256(body.encode()).hexdigest()
    worker.activate(account, json.loads(body))
    worker.ledger.account(account)
    pending_id = hashlib.sha256(b"pending").hexdigest()
    with worker.db:
        worker.db.execute(
            "INSERT INTO dynamic_pending VALUES(?,?,?,?,?)",
            (pending_id, account, "BITUNIX:BTCUSDT", "long", 100.0),
        )
    features = _regime_features(120)
    worker.observe(
        "BITUNIX:BTCUSDT",
        101.0,
        100.0,
        features,
        allow_entries=True,
        catalog_refreshed=True,
    )
    open_row = worker.db.execute(
        "SELECT entry_ts FROM research_positions WHERE account_id=?", (account,)
    ).fetchone()
    assert open_row is not None
    assert open_row[0] == 101.0
    worker.db.close()


def test_routing_invariant_exits_full_fidelity_without_bar_change(tmp_path):
    """EXITS: open positions exit on tick path before entry routing (unaffected by routing)."""
    path = str(tmp_path / "paper.sqlite")
    trade_id = "exit-route"
    UniversalLedger(path).account("a")
    UniversalLedger(path).open(
        trade_id,
        "a",
        "BITUNIX:BTCUSDT",
        "long",
        100,
        100,
        1,
        0.06,
        95,
        110,
        200,
    )
    UniversalLedger(path).db.close()
    worker = DynamicWorker(path)
    worker.refresh_catalog()
    worker.last_bars["BITUNIX:BTCUSDT"] = {60: 120}
    worker.observe(
        "BITUNIX:BTCUSDT",
        150,
        101,
        {},
        allow_entries=True,
        bar_high=102,
        bar_low=94,
        catalog_refreshed=True,
    )
    row = worker.db.execute(
        "SELECT reason FROM research_positions WHERE id=?", (trade_id,)
    ).fetchone()
    assert row["reason"] == "stop"
    worker.db.close()


def test_routing_index_matches_dynamic_worker_catalog(tmp_path):
    path = str(tmp_path / "paper.sqlite")
    worker = DynamicWorker(path)
    for frame in (60, 300):
        body = canonical(_long_rsi_spec(frame))
        worker.activate(hashlib.sha256(body.encode()).hexdigest(), json.loads(body))
    worker.refresh_catalog()
    rebuilt = StrategyRoutingIndex.from_catalog(worker.catalog)
    assert rebuilt.by_frame.keys() == worker.routing_index.by_frame.keys()
    for frame in rebuilt.by_frame:
        assert rebuilt.by_frame[frame] == worker.routing_index.by_frame[frame]
    worker.db.close()

def test_stateless_pump_cache_skips_only_unchanged_nonmatching_rules(tmp_path):
    worker=DynamicWorker(str(tmp_path/"pump-cache.sqlite"))
    spec={"direction":"short","entries":{"short":[{"feature":"rsi","frame":60,"op":">","value":70}]},
          "stop_pct":.03,"target_pct":.06,"execution":{"market":"pump_swings","leverage":5}}
    worker.activate("pump-cache",json.loads(canonical(spec)))
    worker.refresh_catalog()
    symbol="BINANCE:BTCUSDT"
    ranks={"pump_swings":[symbol],"pump_swing_levels":{symbol:{"phase":"top_confirmed"}}}
    features=_regime_features(120,rsi=25)
    worker.observe(symbol,121.,100.,features,catalog_refreshed=True,market_ranks=ranks)
    before=worker.entry_evaluations_total
    assert before==1
    worker.observe(symbol,122.,100.,features,catalog_refreshed=True,market_ranks=ranks)
    assert worker.entry_evaluations_total==before
    assert worker.pump_cached_skips==1
    assert worker.db.execute("SELECT count(*) FROM dynamic_pending").fetchone()[0]==0
    # Changed input is evaluated even within the same completed bar.
    features=_regime_features(120,rsi=80)
    worker.observe(symbol,123.,100.,features,catalog_refreshed=True,market_ranks=ranks)
    assert worker.entry_evaluations_total==before+1
    assert worker.db.execute("SELECT count(*) FROM dynamic_pending").fetchone()[0]==1
    worker.db.close()

def test_pump_reversal_route_does_not_resurrect_sleeping_strategy(tmp_path):
    worker=DynamicWorker(str(tmp_path/"sleep-pump.sqlite"))
    spec={"direction":"short","entries":{"short":[{"feature":"rsi","frame":60,"op":">","value":70}]},
          "stop_pct":.03,"target_pct":.06,"execution":{"market":"pump_swings","leverage":5}}
    worker.activate("sleep-pump",json.loads(canonical(spec)))
    worker.refresh_catalog()
    # Model the scheduler removing a capped strategy from its active index.
    worker.routing_index=StrategyRoutingIndex()
    symbol="BINANCE:BTCUSDT"
    ranks={"pump_swings":[symbol],"pump_swing_levels":{symbol:{"phase":"top_confirmed"}}}
    worker.observe(symbol,121.,100.,_regime_features(120,rsi=80),catalog_refreshed=True,market_ranks=ranks)
    assert worker.entry_evaluations_total==0
    assert worker.db.execute("SELECT count(*) FROM dynamic_pending").fetchone()[0]==0
    worker.db.close()
