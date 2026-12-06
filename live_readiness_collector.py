"""Gather readiness evidence from poller snapshots, journal, and worker health."""
import json
import os
import time

from live_activation import (
    EMERGENCY_READY_ENV,
    INTEGRATION_TEST_ENV,
    _truthy,
    ensure_schema as ensure_activation_schema,
    live_trading_enabled,
    platform_global_enabled,
)
from live_exchange_poller import STALE_SECONDS, ensure_schema as ensure_poller_schema, is_fresh, load_snapshot
from live_execution_profile import execution_profile
from live_readiness import readiness


def ensure_schema(db):
    ensure_activation_schema(db)
    ensure_poller_schema(db)
    db.execute(
        """CREATE TABLE IF NOT EXISTS live_readiness_reports(
        telegram_id TEXT PRIMARY KEY,
        collected_at REAL NOT NULL,
        evidence TEXT NOT NULL,
        report TEXT NOT NULL)"""
    )
    db.commit()


def _worker_health(db, now):
    exists = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='worker_health'"
        if not hasattr(db, "conn")
        else "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='worker_health'"
    ).fetchone()
    if not exists:
        return {"passed": False, "checked_at": now, "detail": "worker_health table missing"}
    row = db.execute("SELECT last_processed,events FROM worker_health WHERE id=1").fetchone()
    if not row:
        return {"passed": False, "checked_at": now, "detail": "no worker heartbeat"}
    age = now - float(row["last_processed"])
    fresh = 0 <= age <= 30
    return {
        "passed": fresh,
        "checked_at": now,
        "detail": {"age_seconds": age, "events": row["events"]},
    }


def _journal_health(db, now):
    exists = db.execute(
        "SELECT 1 FROM sqlite_master WHERE type='table' AND name='order_intents'"
        if not hasattr(db, "conn")
        else "SELECT 1 FROM information_schema.tables WHERE table_schema=current_schema() AND table_name='order_intents'"
    ).fetchone()
    if not exists:
        return {"passed": False, "checked_at": now, "detail": "order_intents table missing"}
    open_rows = db.execute(
        "SELECT count(*) AS n FROM order_intents WHERE state IN ('reserved','unknown','submitted')"
    ).fetchone()
    blocking = int(open_rows["n"]) if open_rows else 0
    return {
        "passed": True,
        "checked_at": now,
        "detail": {"unresolved_intents": blocking},
    }


def _private_auth(db, owner, now):
    row = db.execute(
        """SELECT v.checked_ts,v.outcome,c.updated_ts FROM live_verifications v
        JOIN live_credentials c ON c.telegram_id=v.telegram_id AND c.updated_ts=v.credential_ts
        WHERE v.telegram_id=?""",
        (str(owner),),
    ).fetchone()
    if not row:
        return {"passed": False, "checked_at": now, "detail": "not_verified"}
    age = now - float(row["checked_ts"])
    ok = row["outcome"] == "verified" and 0 <= age <= 900
    return {"passed": ok, "checked_at": float(row["checked_ts"]), "detail": row["outcome"]}


def _snapshot_evidence(db, owner, now):
    snap = load_snapshot(db, owner)
    if not snap:
        return None, {
            "account_snapshot": {"passed": False, "checked_at": now, "detail": "no snapshot"},
            "position_reconciliation": {"passed": False, "checked_at": now, "detail": "no snapshot"},
            "order_reconciliation": {"passed": False, "checked_at": now, "detail": "no snapshot"},
            "protective_order_verification": {"passed": False, "checked_at": now, "detail": "no snapshot"},
        }
    state = snap["state"]
    polled = float(snap["polled_at"])
    fresh = is_fresh(state, now, limit=STALE_SECONDS)
    account_ok = fresh and state.get("account_ts") is not None
    position_ok = fresh and state.get("reconciled") is True
    order_ok = fresh and state.get("reconciled") is True and state.get("pending_unknown") is False
    protection_ok = fresh and state.get("protection_verified") is True
    return state, {
        "account_snapshot": {
            "passed": account_ok,
            "checked_at": float(state.get("account_ts", polled)),
            "detail": {"fresh": fresh, "polled_at": polled},
        },
        "position_reconciliation": {
            "passed": position_ok,
            "checked_at": float(state.get("position_ts", polled)),
            "detail": {"reconciled": state.get("reconciled")},
        },
        "order_reconciliation": {
            "passed": order_ok,
            "checked_at": float(state.get("quote_ts", polled)),
            "detail": {
                "reconciled": state.get("reconciled"),
                "pending_unknown": state.get("pending_unknown"),
            },
        },
        "protective_order_verification": {
            "passed": protection_ok,
            "checked_at": float(state.get("quote_ts", polled)),
            "detail": {"protection_verified": state.get("protection_verified")},
        },
    }


def collect_evidence(db, owner, now=None):
    now = time.time() if now is None else now
    ensure_schema(db)
    state, snap_checks = _snapshot_evidence(db, owner, now)
    journal = _journal_health(db, now)
    worker = _worker_health(db, now)
    emergency = {
        "passed": _truthy(EMERGENCY_READY_ENV, False),
        "checked_at": now,
        "detail": EMERGENCY_READY_ENV,
    }
    integration = {
        "passed": _truthy(INTEGRATION_TEST_ENV, False),
        "checked_at": now,
        "detail": {"env": INTEGRATION_TEST_ENV, "worker_health": worker},
    }
    activation_ready = {
        "passed": not live_trading_enabled(db, owner),
        "checked_at": now,
        "detail": {
            "live_trading_enabled": live_trading_enabled(db, owner),
            "global_enabled": platform_global_enabled(db),
        },
    }
    evidence = {
        "private_auth": _private_auth(db, owner, now),
        **snap_checks,
        "emergency_management": emergency,
        "persistent_journal": journal,
        "execution_integration_test": integration,
        "operator_activation": activation_ready,
    }
    if state is not None:
        evidence["exchange_state"] = {"checked_at": now, "state": state}
    return evidence


def collect_and_persist(db, owner, now=None):
    now = time.time() if now is None else now
    evidence = collect_evidence(db, owner, now)
    report = readiness(evidence, now)
    profile = execution_profile(db, owner)
    report = {
        **report,
        "collected_at": now,
        "execution_enabled": False,
        "live_trading_enabled": live_trading_enabled(db, owner),
        "global_enabled": platform_global_enabled(db),
        "worker_health": evidence["execution_integration_test"]["detail"].get("worker_health"),
        "execution_profile": profile,
        "worker_should_execute": profile["worker_should_execute"],
    }
    with db:
        db.execute(
            """INSERT INTO live_readiness_reports VALUES(?,?,?,?)
            ON CONFLICT(telegram_id) DO UPDATE SET
            collected_at=excluded.collected_at,evidence=excluded.evidence,report=excluded.report""",
            (str(owner), now, json.dumps(evidence, sort_keys=True), json.dumps(report, sort_keys=True)),
        )
    return report, evidence


def load_report(db, owner):
    ensure_schema(db)
    row = db.execute(
        "SELECT collected_at,evidence,report FROM live_readiness_reports WHERE telegram_id=?",
        (str(owner),),
    ).fetchone()
    if not row:
        return None
    return {
        "collected_at": row["collected_at"],
        "evidence": json.loads(row["evidence"]),
        "report": json.loads(row["report"]),
    }

