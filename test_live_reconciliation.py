import pytest

from live_accounts import LiveAccounts
from live_order_lifecycle import OrderJournal
from live_reconciliation import reconcile, snapshot_reconcile_flags

def test_reconcile():
    intent={"client_id":"a","symbol":"BTCUSDT","side":"long","quantity":"2"}
    obs=dict(intent,exchange_id="e",status="partial",filled_quantity="1",average_fill_price="100")
    assert reconcile(intent,None)["block_entries"]
    r=reconcile(intent,obs)
    assert r["requires_protection"] and r["block_entries"]
    assert not reconcile(intent, dict(obs, status="cancelled"))["requires_protection"]
    with pytest.raises(ValueError): reconcile(intent,dict(obs,status="filled"))
    with pytest.raises(ValueError): reconcile(intent,dict(obs,client_id="b"))
    assert reconcile(intent,dict(obs,status="filled",filled_quantity="2"))["state"]=="filled"


def test_snapshot_reconcile_empty_account(tmp_path):
    store = LiveAccounts(tmp_path / "r.db")
    flags = snapshot_reconcile_flags(store.db, "alice", pending_orders=[], positions=[])
    assert flags["reconciled"] is True
    assert flags["pending_unknown"] is False
    assert flags["protection_verified"] is True
    store.close()


def test_snapshot_reconcile_orphan_pending(tmp_path):
    store = LiveAccounts(tmp_path / "r2.db")
    flags = snapshot_reconcile_flags(
        store.db,
        "alice",
        pending_orders=[{"clientId": "unknown", "orderId": "99"}],
        positions=[],
    )
    assert flags["reconciled"] is False
    assert flags["pending_unknown"] is True
    store.close()


def test_snapshot_reconcile_unresolved_journal(tmp_path):
    path = tmp_path / "r3.db"
    store = LiveAccounts(path)
    journal = OrderJournal(str(path))
    journal.reserve("alice", "sig-1", "entry")
    journal.close()
    flags = snapshot_reconcile_flags(store.db, "alice", pending_orders=[], positions=[])
    assert flags["reconciled"] is False
    assert flags["unresolved_intents"] == 1
    store.close()
