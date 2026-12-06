"""Research paper ledger integrity — independent of live/shadow preferences."""
import json

import pytest

from performance import leaderboard
from universal import UniversalLedger


def test_duplicate_open_rejected(tmp_path):
    ledger = UniversalLedger(tmp_path / "r.db")
    ledger.account("s")
    assert ledger.open("one", "s", "BINANCE:AAA", "long", 1, 100, 1, 0.06, 95, 110, 100)
    assert not ledger.open("two", "s", "BINANCE:AAA", "long", 2, 100, 1, 0.06, 95, 110, 200)
    ledger.db.close()


def test_fees_reduce_balance_on_open_and_close(tmp_path):
    ledger = UniversalLedger(tmp_path / "fees.db")
    ledger.account("s", 1000, 1000)
    assert ledger.open("t", "s", "BINANCE:AAA", "long", 10, 100, 10, 6, 95, 110, 200)
    row = ledger.db.execute("SELECT qty,entry_fee,entry FROM research_positions WHERE id='t'").fetchone()
    bal_after_open = ledger.db.execute("SELECT balance FROM research_accounts WHERE id='s'").fetchone()[0]
    assert bal_after_open == pytest.approx(1000 - row["entry_fee"])
    exit_fee = row["qty"] * 110 * 0.0006
    assert ledger.close("t", 20, 110, exit_fee, 0, "target")
    bal_after_close = ledger.db.execute("SELECT balance FROM research_accounts WHERE id='s'").fetchone()[0]
    gross = (110 - row["entry"]) * row["qty"]
    assert bal_after_close == pytest.approx(1000 - row["entry_fee"] + gross - exit_fee)
    ledger.db.close()


def test_leaderboard_ignores_open_positions(tmp_path):
    ledger = UniversalLedger(tmp_path / "lb.db")
    ledger.account("s")
    ledger.open("open", "s", "BINANCE:AAA", "long", 1, 100, 1, 0.06, 95, 110, 1000)
    assert ledger.open("closed", "s", "BINANCE:BBB", "long", 2, 100, 1, 0.06, 95, 110, 100)
    closed = ledger.db.execute("SELECT qty FROM research_positions WHERE id='closed'").fetchone()
    assert ledger.close("closed", 3, 110, closed["qty"] * 110 * 0.0006, 0, "target")
    rows = ledger.db.execute("SELECT * FROM research_positions").fetchall()
    board = leaderboard([{**dict(r), "strategy": r["account_id"]} for r in rows])
    assert len(board) == 1
    assert board[0]["closed"] == 1
    ledger.db.close()


def test_live_preferences_do_not_mutate_research_account(tmp_path, monkeypatch):
    from cryptography.fernet import Fernet
    from live_accounts import LiveAccounts

    path = str(tmp_path / "iso.db")
    ledger = UniversalLedger(path)
    ledger.account("s" * 64, 1000, 1000)
    ledger.db.commit()
    ledger.db.close()
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY", Fernet.generate_key().decode())
    store = LiveAccounts(path)
    owner = "alice"
    store.db.execute(
        "INSERT INTO live_users(telegram_id,created_ts) VALUES(?,?)",
        (owner, 1.0),
    )
    store.db.execute(
        "INSERT INTO live_preferences(telegram_id,strategy_id,settings) VALUES(?,?,?)",
        (owner, "s" * 64, json.dumps({"capital": 50, "risk_pct": 1, "leverage": 2, "max_positions": 1, "daily_loss_pct": 5})),
    )
    store.db.commit()
    ledger = UniversalLedger(path)
    before = ledger.db.execute("SELECT balance FROM research_accounts WHERE id=?", ("s" * 64,)).fetchone()[0]
    store.configure(owner, "s" * 64, capital=9999, risk=5, leverage=10, positions=3, loss=5)
    after = ledger.db.execute("SELECT balance FROM research_accounts WHERE id=?", ("s" * 64,)).fetchone()[0]
    assert before == after == 1000
    store.db.close()
    ledger.db.close()


def test_restart_preserves_closed_realized(tmp_path):
    path = tmp_path / "restart.db"
    ledger = UniversalLedger(path)
    ledger.account("s")
    ledger.open("t", "s", "BINANCE:AAA", "long", 1, 100, 1, 0.06, 95, 110, 100)
    ledger.close("t", 2, 110, 0.066, 0, "target")
    ledger.db.close()
    ledger = UniversalLedger(path)
    row = ledger.db.execute("SELECT realized FROM research_positions WHERE id='t'").fetchone()
    assert row["realized"] is not None
    ledger.db.close()