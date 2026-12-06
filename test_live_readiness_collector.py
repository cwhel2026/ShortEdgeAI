import json
import time

import pytest
from cryptography.fernet import Fernet

from live_accounts import LiveAccounts
from live_activation import platform_global_enabled, set_platform_global
from live_exchange_poller import ensure_schema as ensure_poller_schema, persist_snapshot
from live_order_lifecycle import OrderJournal
from universal import UniversalLedger
from live_readiness_collector import collect_and_persist, collect_evidence, load_report


@pytest.fixture
def store(tmp_path, monkeypatch):
    path = str(tmp_path / "paper.db")
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY", Fernet.generate_key().decode())
    monkeypatch.setenv("LIVE_ACTIVATION_PHRASE", "ENABLE LIVE TRADING")
    s = LiveAccounts(path)
    s.enroll("alice", s.issue("admin", "invite"))
    yield s
    s.close()


def _seed_verified(store, owner, now=100.0):
    store.save(store.issue(owner, "connect"), "fake-key-123", "fake-secret-123")
    row = store.db.execute(
        "SELECT updated_ts FROM live_credentials WHERE telegram_id=?", (owner,)
    ).fetchone()
    store._record_verification(owner, row["updated_ts"], "verified")
    store.db.execute(
        "UPDATE live_verifications SET checked_ts=? WHERE telegram_id=?", (now, owner)
    )
    store.db.commit()


def _seed_snapshot(store, owner, now=100.0):
    ensure_poller_schema(store.db)
    state = {
        "global_enabled": False,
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
    persist_snapshot(store.db, owner, now, state, {"account": {}, "positions": [], "orders": []})


def _seed_worker(store, now=100.0):
    store.db.execute(
        "CREATE TABLE IF NOT EXISTS worker_health (id INTEGER PRIMARY KEY, last_processed REAL NOT NULL, events INTEGER NOT NULL)"
    )
    store.db.execute(
        "INSERT INTO worker_health VALUES(1,?,0) ON CONFLICT(id) DO UPDATE SET last_processed=excluded.last_processed",
        (now,),
    )
    store.db.commit()


def _seed_green(store, owner, monkeypatch, now=100.0):
    monkeypatch.setenv("LIVE_EXECUTION_INTEGRATION_TEST_PASSED", "true")
    monkeypatch.setenv("LIVE_EMERGENCY_MANAGEMENT_READY", "true")
    _seed_verified(store, owner, now=now)
    _seed_snapshot(store, owner, now=now)
    _seed_worker(store, now=now)
    db_path = store.db.execute("PRAGMA database_list").fetchone()["file"]
    OrderJournal(db_path).close()


def test_collect_evidence_reports_missing_snapshot(store):
    evidence = collect_evidence(store.db, "alice", now=100)
    assert evidence["account_snapshot"]["passed"] is False
    assert evidence["private_auth"]["passed"] is False


def test_collect_and_persist_green(monkeypatch, store):
    _seed_green(store, "alice", monkeypatch)
    report, evidence = collect_and_persist(store.db, "alice", now=100)
    assert report["preflight_ready"] is True
    assert report["execution_enabled"] is False
    saved = load_report(store.db, "alice")
    assert saved["report"]["preflight_ready"] is True
    assert json.loads(store.db.execute(
        "SELECT report FROM live_readiness_reports WHERE telegram_id=?", ("alice",)
    ).fetchone()["report"])["missing"] == []


def test_live_accounts_readiness_api(store, monkeypatch):
    _seed_green(store, "alice", monkeypatch)
    report = store.readiness_collect("alice", now=100)
    assert report["preflight_ready"]


def test_connect_and_configure_never_activate(store):
    store.save(store.issue("alice", "connect"), "k" * 12, "s" * 12)
    assert store.status("alice")["user_execution_enabled"] is False
    path = store.db.execute("PRAGMA database_list").fetchone()["file"]
    ledger = UniversalLedger(path)
    ledger.db.execute(
        "INSERT INTO research_accounts VALUES(?,?,?,?)", ("a" * 64, 1000, 1000, 1000)
    )
    ledger.db.commit()
    ledger.db.close()
    store.configure("alice", "a" * 64, 100, 1, 3, 1, 5)
    assert store.preferences("alice")["settings"]["execution_enabled"] is False
    assert store.status("alice")["execution_enabled"] is False


def test_activation_requires_readiness(monkeypatch, store):
    monkeypatch.setenv("LIVE_EXECUTION_GLOBAL_ENABLED", "true")
    set_platform_global(store.db, True, now=100)
    with pytest.raises(ValueError, match="Readiness"):
        store.confirm_activation("alice", button_confirm=True)


def test_activation_two_step(monkeypatch, store):
    monkeypatch.setenv("LIVE_EXECUTION_GLOBAL_ENABLED", "true")
    set_platform_global(store.db, True, now=100)
    _seed_green(store, "alice", monkeypatch)
    result = store.confirm_activation("alice", button_confirm=True, now=100)
    assert result["user_execution_enabled"] is True
    assert result["execution_enabled"] is True
    report = store.readiness_collect("alice", now=100)
    assert report["preflight_ready"] is False
    assert "operator_activation" in report["missing"]


def test_disconnect_clears_activation(monkeypatch, store):
    monkeypatch.setenv("LIVE_EXECUTION_GLOBAL_ENABLED", "true")
    set_platform_global(store.db, True, now=100)
    _seed_green(store, "alice", monkeypatch)
    store.confirm_activation("alice", button_confirm=True, now=100)
    store.disconnect("alice")
    assert store.status("alice")["user_execution_enabled"] is False


def test_admin_routes(monkeypatch, store):
    from fastapi.testclient import TestClient
    import app as api

    monkeypatch.setenv("DASHBOARD_TOKEN", "secret")
    monkeypatch.setenv("DATABASE_URL", store.db.execute("PRAGMA database_list").fetchone()["file"])
    _seed_green(store, "alice", monkeypatch)
    path = store.db.execute("PRAGMA database_list").fetchone()["file"]
    ledger = UniversalLedger(path)
    ledger.db.execute(
        "INSERT INTO research_accounts VALUES(?,?,?,?)", ("a" * 64, 1000, 1000, 1000)
    )
    ledger.db.commit()
    ledger.db.close()
    store.configure("alice", "a" * 64, 100, 1, 3, 1, 5)
    monkeypatch.setattr("time.time", lambda: 100.0)
    client = TestClient(api.app)
    headers = {"Authorization": "Bearer secret"}
    r = client.post("/live/admin/users/alice/readiness/collect", headers=headers)
    assert r.status_code == 200
    assert r.json()["preflight_ready"] is True
    monkeypatch.setenv("LIVE_EXECUTION_GLOBAL_ENABLED", "true")
    client.post(
        "/live/admin/platform/global",
        headers=headers,
        json={"enabled": True, "phrase": "ENABLE LIVE TRADING"},
    )
    assert platform_global_enabled(store.db) is True
    act = client.post(
        "/live/admin/users/alice/activation/confirm",
        headers=headers,
        json={"button_confirm": True},
    )
    assert act.status_code == 200
    assert act.json()["execution_enabled"] is True
    prof = client.get("/live/admin/users/alice/execution-profile", headers=headers)
    assert prof.status_code == 200
    assert prof.json()["strategy_id"] == "a" * 64
    assert prof.json()["worker_should_execute"] is True
    cands = client.get("/live/admin/execution/worker-candidates", headers=headers)
    assert cands.status_code == 200
    assert len(cands.json()["candidates"]) == 1