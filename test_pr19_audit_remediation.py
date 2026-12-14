import time
from unittest.mock import MagicMock

import httpx
import pytest

from live_exchange_poller import normalize_reads
from live_execution_worker import LiveExecution, observation_from_order, run_disabled_idle
from live_order_lifecycle import OrderJournal
from live_readiness_collector import collect_evidence
from live_reconciliation import parse_position_quantity, snapshot_reconcile_flags
from live_worker_health import LIVE_EXECUTION_WORKER_ID, PAPER_COLLECTOR_ID, live_execution_worker_health, touch_health
from storage import connect


def test_live_worker_health_ignores_paper_collector(tmp_path):
    db = connect(str(tmp_path / "h.db"))
    now = 100.0
    touch_health(db, PAPER_COLLECTOR_ID, now=now, mode="ok")
    live = live_execution_worker_health(db, now=now + 1)
    assert live["passed"] is False
    touch_health(db, LIVE_EXECUTION_WORKER_ID, now=now, mode="disabled")
    live = live_execution_worker_health(db, now=now + 1)
    assert live["passed"] is True
    assert live["healthy"] is True
    assert live["execution_ready"] is False
    touch_health(db, LIVE_EXECUTION_WORKER_ID, now=now, mode="ok")
    live = live_execution_worker_health(db, now=now + 1)
    assert live["execution_ready"] is True


def test_partial_journal_unresolved(tmp_path):
    path = str(tmp_path / "j.db")
    journal = OrderJournal(path)
    cid = journal.reserve("alice", "sig", "entry")
    journal.transition(cid, "reserved", "unknown")
    journal.transition(cid, "unknown", "partial", "ex-1")
    journal.close()
    db = connect(path)
    flags = snapshot_reconcile_flags(db, "alice", pending_orders=[], positions=[])
    assert flags["unresolved_intents"] == 1
    assert flags["reconciled"] is False


def test_malformed_position_qty_not_zero_exposure(tmp_path):
    flags = snapshot_reconcile_flags(
        connect(str(tmp_path / "q.db")),
        "alice",
        pending_orders=[],
        positions=[{"symbol": "BTCUSDT", "positionId": "p1"}],
    )
    assert flags["quantity_unknown"] is True
    assert flags["pending_unknown"] is True
    qty, status = parse_position_quantity({"symbol": "BTCUSDT"})
    assert status == "unknown"
    assert qty is None


def test_normalize_reads_malformed_position_raises_pending_unknown():
    reads = {
        "account": {"data": {"available": "1", "marginCoin": "USDT"}, "observed_ts": 1.0},
        "positions": {"data": [{"symbol": "BTCUSDT", "positionId": "x"}], "observed_ts": 1.0},
        "orders": {"data": [], "observed_ts": 1.0},
    }
    with pytest.raises(ValueError, match="Invalid exchange position row"):
        normalize_reads(reads, reconciled=True, protection_verified=True, pending_unknown=False)


def test_partial_without_exchange_protection_blocks(tmp_path, monkeypatch):
    path = str(tmp_path / "p.db")
    journal = OrderJournal(path)
    cid = journal.reserve("alice", "sig", "entry")
    journal.transition(cid, "reserved", "unknown")

    class Client:
        def place_position_tpsl(self, _order):
            return {"outcome": "confirmed", "observed_ts": 100.0, "data": {}}

        def verify_pending_tpsl(self, **kwargs):
            return {"outcome": "confirmed", "observed_ts": 100.0, "verified": False, "matched": {}, "notes": []}

    signal_row = {
        "symbol": "BITUNIX:oneUSDT",
        "side": "long",
        "stop": 97,
        "target": 106,
        "entry": 100,
        "id": "sig",
    }
    intent = {
        "client_id": cid,
        "symbol": "oneUSDT",
        "side": "long",
        "quantity": "0.02",
        "entry_reference": 100,
        "stop": 97,
        "target": 106,
    }
    obs = observation_from_order(
        intent,
        {"orderId": "ex", "status": "PARTIALLY_FILLED", "dealVol": "0.01", "avgPrice": "100"},
        observed_ts=100.0,
    )
    execution = LiveExecution(journal, Client())
    monkeypatch.setattr(
        "live_execution_worker.load_snapshot",
        lambda *_: {"raw": {"positions": []}},
    )
    out = execution._finish_entry("alice", intent, signal_row, {}, obs, 100.0, cid)
    assert out["block_entries"] is True
    assert out["protection"]["protected"] is False
    row = journal.db.execute("SELECT state FROM order_intents WHERE client_id=?", (cid,)).fetchone()
    assert row["state"] == "partial"
    journal.close()


def test_protection_requires_exchange_matched_ids(tmp_path, monkeypatch):
    path = str(tmp_path / "prot.db")
    journal = OrderJournal(path)

    class Client:
        def place_position_tpsl(self, _order):
            return {"outcome": "confirmed", "observed_ts": 100.0}

        def verify_pending_tpsl(self, **kwargs):
            return {
                "outcome": "confirmed",
                "observed_ts": 100.0,
                "verified": True,
                "matched": {"tp": "tp-1", "sl": "sl-1"},
                "notes": ["rest_pending_only_not_ws_final"],
            }

    signal_row = {"symbol": "BITUNIX:oneUSDT", "side": "long", "stop": 97, "target": 106, "entry": 100, "id": "sig"}
    cid = journal.reserve("alice", "sig", "entry")
    journal.transition(cid, "reserved", "unknown")
    intent = {
        "client_id": cid,
        "symbol": "oneUSDT",
        "side": "long",
        "quantity": "0.01",
        "entry_reference": 100,
        "stop": 97,
        "target": 106,
    }
    obs = observation_from_order(
        intent,
        {"orderId": "ex", "status": "FILLED", "dealVol": "0.01", "avgPrice": "100", "qty": "0.01"},
        observed_ts=100.0,
    )
    execution = LiveExecution(journal, Client())
    monkeypatch.setattr(
        "live_execution_worker.load_snapshot",
        lambda *_: {
            "raw": {
                "positions": [
                    {
                        "symbol": "oneUSDT",
                        "holdVol": "0.01",
                        "positionId": "pos-1",
                        "side": "long",
                        "avgOpenPrice": "100",
                    }
                ]
            }
        },
    )
    out = execution._finish_entry("alice", intent, signal_row, {}, obs, 100.0, cid)
    assert out["protection"]["protected"] is True
    journal.close()


def test_disabled_idle_survives_db_error(tmp_path, monkeypatch):
    path = str(tmp_path / "idle.db")
    connect(path).close()
    attempts = {"n": 0}
    real_connect = connect

    def flaky_connect(p):
        attempts["n"] += 1
        if attempts["n"] == 1:
            raise OSError("db down")
        return real_connect(p)

    monkeypatch.setattr("storage.connect", flaky_connect)
    monkeypatch.setattr("live_execution_worker.time.sleep", lambda *_: None)
    cycles = run_disabled_idle(path, interval=0.01, stop_after=1)
    assert cycles == 1
    db = real_connect(path)
    health = live_execution_worker_health(db, now=time.time())
    assert health["passed"] is True
    db.close()


def test_readiness_copy_distinguishes_disabled_worker(tmp_path, monkeypatch):
    from live_execution_profile import format_readiness_telegram

    report = {
        "preflight_ready": False,
        "missing": ["execution_integration_test"],
        "worker_healthy": True,
        "worker_execution_ready": False,
        "worker_health": {"detail": {"mode": "disabled"}},
    }
    profile = {
        "strategy_id": "a" * 64,
        "configured": True,
        "paused": False,
        "shadow_tracking_active": True,
        "live_trading_enabled": False,
        "worker_should_execute": False,
    }
    text = format_readiness_telegram(report, profile)
    assert "healthy (idle/disabled" in text
    assert "Execution-ready" in text