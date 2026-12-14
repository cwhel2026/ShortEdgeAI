import json
import time

import httpx
import pytest
from cryptography.fernet import Fernet

from live_accounts import LiveAccounts
from live_activation import activate_user, set_platform_global
from live_exchange_poller import ensure_schema as ensure_poller_schema, persist_snapshot
from live_execution_profile import execution_profile
from live_execution_worker import (
    LiveExecution,
    ensure_schema,
    format_live_fills_telegram,
    observation_from_order,
    pending_notices,
    run_cycle,
    run_disabled_idle,
    worker_enabled,
)
from live_worker_health import LIVE_EXECUTION_WORKER_ID, read_health
from live_order_lifecycle import OrderJournal
from universal import UniversalLedger

CONTRACT = {
    "symbolStatus": "OPEN",
    "isApiSupported": True,
    "minLeverage": 1,
    "maxLeverage": 10,
    "basePrecision": 3,
    "minTradeVolume": "0.001",
    "maxMarketOrderVolume": "100",
}


def _transport(*, fill_qty="0.01"):
    def handler(request):
        if request.url.path.endswith("place_order"):
            return httpx.Response(200, json={"code": 0, "data": {"orderId": "ex-1", "clientId": "cid"}})
        if request.url.path.endswith("get_order_detail"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": {
                        "orderId": "ex-1",
                        "clientId": request.url.params.get("clientId", "cid"),
                        "status": "FILLED",
                        "symbol": "oneUSDT",
                        "dealVol": fill_qty,
                        "avgPrice": "100",
                        "qty": fill_qty,
                    },
                },
            )
        if request.url.path.endswith("position/place_order"):
            return httpx.Response(200, json={"code": 0, "data": {"orderId": "tpsl-1"}})
        if request.url.path.endswith("get_pending_orders"):
            return httpx.Response(
                200,
                json={
                    "code": 0,
                    "data": [
                        {
                            "positionId": "pos-1",
                            "tpPrice": "106",
                            "slPrice": "97",
                            "tpQty": fill_qty,
                            "slQty": fill_qty,
                            "id": "tp-1",
                        },
                        {
                            "positionId": "pos-1",
                            "slPrice": "97",
                            "slQty": fill_qty,
                            "id": "sl-1",
                        },
                    ],
                },
            )
        return httpx.Response(404, json={"code": 404})

    return httpx.MockTransport(handler)


@pytest.fixture
def store(tmp_path, monkeypatch):
    path = str(tmp_path / "paper.db")
    ledger = UniversalLedger(path)
    ledger.db.execute(
        "INSERT INTO research_accounts VALUES(?,?,?,?)",
        ("a" * 64, 1000, 1000, 1000),
    )
    ledger.db.commit()
    ledger.db.close()
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("LIVE_EXECUTION_GLOBAL_ENABLED", "true")
    monkeypatch.setenv("LIVE_EXECUTION_WORKER_ENABLED", "false")
    s = LiveAccounts(path)
    s.enroll("alice", s.issue("admin", "invite"))
    yield s
    s.close()


def _seed_live_ready(store, monkeypatch, now=100.0):
    monkeypatch.setenv("LIVE_EXECUTION_INTEGRATION_TEST_PASSED", "true")
    monkeypatch.setenv("LIVE_EMERGENCY_MANAGEMENT_READY", "true")
    store.save(store.issue("alice", "connect"), "fake-key-123", "fake-secret-123")
    row = store.db.execute(
        "SELECT updated_ts FROM live_credentials WHERE telegram_id=?", ("alice",)
    ).fetchone()
    store._record_verification("alice", row["updated_ts"], "verified")
    store.configure("alice", "a" * 64, 1000, 1, 3, 2, 5)
    set_platform_global(store.db, True, now=now)
    activate_user(store.db, "alice", now=now)
    state = {
        "global_enabled": True,
        "paused": False,
        "reconciled": True,
        "protection_verified": True,
        "account_ts": now,
        "position_ts": now,
        "quote_ts": now,
        "pending_unknown": False,
        "available": "1000",
        "daily_loss": 0,
        "reserved_loss": 0,
        "positions": 0,
    }
    raw = {
        "positions": [
            {
                "symbol": "oneUSDT",
                "holdVol": "0.01",
                "positionId": "pos-1",
                "side": "long",
                "avgOpenPrice": "100",
            }
        ],
        "orders": [],
    }
    ensure_poller_schema(store.db)
    persist_snapshot(store.db, "alice", now, state, raw)


def _seed_signal(store, signal_id="sig-one", ts=99.0):
    store.db.execute(
        """INSERT INTO research_positions
        (id,account_id,symbol,side,entry_ts,entry,qty,entry_fee,stop,target,expires)
        VALUES(?,?,?,?,?,?,?,?,?,?,?)""",
        (signal_id, "a" * 64, "BITUNIX:oneUSDT", "long", ts, 100, 1, 0, 97, 106, 10000),
    )
    store.db.commit()


def test_worker_disabled_by_default(monkeypatch):
    monkeypatch.delenv("LIVE_EXECUTION_WORKER_ENABLED", raising=False)
    assert worker_enabled() is False


def test_run_cycle_places_order_and_notice(store, monkeypatch):
    now = 100.0
    monkeypatch.setattr("time.time", lambda: now)

    def fake_preview(settings, contract, entry, stop, target, side, available, quote, checked, **kw):
        return {
            "quantity": "0.01",
            "estimated_loss": "3",
            "margin": "10",
            "simulated_entry": "100",
            "signal_entry": "100",
            "quote_ts": str(checked),
        }

    monkeypatch.setattr("live_execution_worker.execution_preview", fake_preview)
    _seed_live_ready(store, monkeypatch, now=now)
    _seed_signal(store, ts=99.5)
    contracts = {"oneUSDT": CONTRACT}
    quote = lambda symbol: {"bid": 100, "ask": 100, "ts": now, "bids": [["100", "10"]], "asks": [["100", "10"]]}
    profile = execution_profile(store.db, "alice")
    assert profile["worker_should_execute"]
    result = run_cycle(
        store.db,
        transport=_transport(),
        contracts=contracts,
        quote_provider=quote,
        now=now,
        candidates=[profile],
    )
    assert result["processed"] == 1
    row = store.db.execute(
        "SELECT state,exchange_id FROM order_intents WHERE owner=?", ("alice",)
    ).fetchone()
    assert row["state"] == "filled"
    assert row["exchange_id"] == "ex-1"
    notices = pending_notices(store.db)
    assert notices
    assert "exchange-confirmed" in notices[0]["body"]
    text = format_live_fills_telegram(store.db, "alice")
    assert "LIVE FILLS" in text and "ex-1" in text


def test_recovery_reserved_intent(store, monkeypatch):
    now = 100.0
    monkeypatch.setattr("time.time", lambda: now)
    _seed_live_ready(store, monkeypatch, now=now)
    _seed_signal(store, signal_id="sig-recover")
    db_path = store.db.execute("PRAGMA database_list").fetchone()["file"]
    journal = OrderJournal(db_path)
    cid = journal.reserve("alice", "sig-recover", "entry")
    journal.close()
    profile = execution_profile(store.db, "alice")
    state = {
        "global_enabled": True,
        "paused": False,
        "reconciled": True,
        "protection_verified": True,
        "account_ts": now,
        "position_ts": now,
        "quote_ts": now,
        "pending_unknown": False,
        "available": "1000",
        "daily_loss": 0,
        "reserved_loss": 0,
        "positions": 0,
    }
    raw = {
        "positions": [{"symbol": "oneUSDT", "holdVol": "0.01", "positionId": "pos-1", "side": "long", "avgOpenPrice": "100"}]
    }
    ensure_poller_schema(store.db)
    persist_snapshot(store.db, "alice", now, state, raw)
    result = run_cycle(
        store.db,
        transport=_transport(),
        contracts={"oneUSDT": CONTRACT},
        quote_provider=lambda s: {"bid": 100, "ask": 100, "ts": now},
        now=now,
        candidates=[profile],
    )
    assert result["processed"] == 1
    row = store.db.execute("SELECT state FROM order_intents WHERE client_id=?", (cid,)).fetchone()
    assert row["state"] == "filled"


def test_disabled_idle_writes_health(store, monkeypatch):
    path = store.db.execute("PRAGMA database_list").fetchone()["file"]
    monkeypatch.setattr("live_execution_worker.time.sleep", lambda *_: None)
    cycles = run_disabled_idle(path, interval=1, stop_after=2)
    assert cycles == 2
    health = read_health(store.db, LIVE_EXECUTION_WORKER_ID, now=time.time())
    assert health["passed"] is True
    assert health["detail"]["mode"] == "disabled"


def test_partial_fill_blocks_entries(store, monkeypatch):
    now = 100.0
    monkeypatch.setattr("time.time", lambda: now)
    intent = {
        "client_id": "cid-partial",
        "symbol": "oneUSDT",
        "side": "long",
        "quantity": "0.02",
        "exchange_id": "ex-p",
    }
    obs = observation_from_order(
        intent,
        {
            "orderId": "ex-p",
            "clientId": "cid-partial",
            "status": "PARTIALLY_FILLED",
            "dealVol": "0.01",
            "avgPrice": "100",
        },
        observed_ts=now,
    )
    assert obs["status"] == "partial"
    from live_reconciliation import reconcile

    result = reconcile(intent, obs)
    assert result["state"] == "partial"
    assert result["block_entries"] is True


def test_ensure_schema_notices(store):
    ensure_schema(store.db)
    store.db.execute(
        "INSERT INTO live_execution_notices(telegram_id,created_ts,kind,body) VALUES(?,?,?,?)",
        ("alice", 1.0, "test", "body"),
    )
    store.db.commit()
    assert pending_notices(store.db)

def test_documented_bitunix_trade_qty_and_part_filled():
    intent={"client_id":"c1","symbol":"BTCUSDT","side":"long","quantity":"1","entry_reference":"100"}
    data={"orderId":"o1","status":"PART_FILLED","qty":"1","tradeQty":"0.5","price":"100"}
    obs=observation_from_order(intent,data,observed_ts=100)
    assert obs["status"]=="partial"
    assert obs["filled_quantity"]=="0.5"
    data.update(status="FILLED",tradeQty="1")
    assert observation_from_order(intent,data,observed_ts=100)["filled_quantity"]=="1"
    data.update(status="NEW",tradeQty=0,dealVol="0.5")
    assert observation_from_order(intent,data,observed_ts=100)["filled_quantity"]=="0"
