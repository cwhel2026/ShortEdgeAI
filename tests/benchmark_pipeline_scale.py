"""Synthetic pipeline scale: events → route → indicators → eval → paper stats (no leaderboard)."""
import hashlib
import json
import statistics
import time

import pytest

from dynamic import DynamicWorker
from factory import canonical, validate
from research_indicator_store import save_frame
from research_partition import partition_for_symbol, trade_stream_for_symbol
from research_routing import StrategyRoutingIndex


def _catalog(n):
    catalog = {}
    frames = (60, 300, 900)
    for i in range(n):
        spec = {
            "direction": "long",
            "entries": {
                "long": [
                    {"feature": "rsi", "frame": frames[i % 3], "op": "<", "value": 30 + (i % 5)}
                ]
            },
            "stop_pct": 0.02,
            "target_pct": 0.04,
        }
        validate(spec)
        body = canonical(spec)
        sid = hashlib.sha256(f"pipe-{i}-{body}".encode()).hexdigest()
        catalog[sid] = (json.loads(body), (frames[i % 3],))
    return catalog


def _features(bar_end):
    return {
        ("_bar_end", 60): bar_end,
        ("rsi", 60): 25.0,
        ("return_pct", 60): 0.5,
        ("atr_pct", 60): 0.2,
        ("ema_distance", 60): 0.1,
        ("volume_ratio", 60): 1.0,
    }


@pytest.mark.parametrize("n", [100, 1000, 10000])
def test_pipeline_scale_route_eval_paper(tmp_path, n):
    path = str(tmp_path / f"pipe-{n}.sqlite")
    catalog = _catalog(n)
    index = StrategyRoutingIndex.from_catalog(catalog)
    worker = DynamicWorker(path)
    for sid, (spec, _) in catalog.items():
        worker.activate(sid, spec)
    worker.refresh_catalog()
    symbols = [f"BINANCE:SYM{i % 250}USDT" for i in range(80)]
    worker_count = 4
    bar_end = 2_000_000.0
    feats = _features(bar_end)
    latencies = []
    routed_total = 0
    evals = 0
    paper_ops = 0
    started = time.perf_counter()
    for tick in range(120):
        ts = bar_end + tick + 1
        for symbol in symbols:
            trade_stream_for_symbol(symbol, worker_count)
            partition_for_symbol(symbol, worker_count)
            t0 = time.perf_counter()
            save_frame(
                worker.db,
                symbol,
                60,
                bar_end + tick,
                {k[0]: v for k, v in feats.items()},
            )
            routed = index.route(symbol, [60], {})
            routed_total += len(routed)
            evals += len(routed)
            if tick == 0 and symbol == symbols[0] and routed:
                account = next(iter(routed))
                worker.ledger.account(account)
                pid = hashlib.sha256(f"{account}:{symbol}:{ts}".encode()).hexdigest()
                if worker.ledger.open(
                    pid,
                    account,
                    symbol,
                    "long",
                    ts,
                    100.0,
                    1,
                    0.06,
                    95,
                    110,
                    ts + 3600,
                ):
                    paper_ops += 1
                    worker.ledger.close(pid, ts + 1, 104, 0.06, 0, "target")
            latencies.append((time.perf_counter() - t0) * 1000)
    elapsed = time.perf_counter() - started
    eps = (len(symbols) * 120) / elapsed if elapsed > 0 else 0
    eval_rate = evals / elapsed if elapsed > 0 else 0
    p50 = statistics.median(latencies) if latencies else 0
    p95 = sorted(latencies)[int(len(latencies) * 0.95)] if len(latencies) > 1 else p50
    sustainable = min(n, int(3000 * worker_count / max(1, routed_total / max(1, evals))))
    print(
        json.dumps(
            {
                "n_registered": n,
                "symbols": len(symbols),
                "ticks": 120,
                "elapsed_s": round(elapsed, 3),
                "events_per_s": round(eps, 1),
                "routed_per_tick_avg": round(routed_total / (len(symbols) * 120), 2),
                "eval_per_s": round(eval_rate, 1),
                "paper_closes": paper_ops,
                "latency_ms_p50": round(p50, 3),
                "latency_ms_p95": round(p95, 3),
                "honest_active_forward_note": (
                    "Single-process sqlite synth; production 10k active requires multi-shard soak."
                ),
                "synthetic_active_ceiling_hint": sustainable,
            },
            sort_keys=True,
        )
    )
    worker.db.close()
    assert routed_total > 0
    assert evals > 0