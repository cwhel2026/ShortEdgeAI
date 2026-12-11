"""Bindings between research strategy preferences and live execution intent."""
import json

from live_activation import activation_status, live_trading_enabled, platform_global_enabled


def execution_profile(db, owner):
    """Single view for operators, Telegram, and the future live execution worker."""
    try:
        rows = db.execute(
            "SELECT strategy_id, settings FROM live_strategy_preferences WHERE telegram_id=? ORDER BY created_ts, strategy_id",
            (str(owner),),
        ).fetchall()
    except Exception:
        rows = []
    if not rows:
        row = db.execute(
            "SELECT strategy_id, settings FROM live_preferences WHERE telegram_id=?",
            (str(owner),),
        ).fetchone()
        rows = [row] if row else []
    paused = bool(db.execute("SELECT 1 FROM live_paused WHERE telegram_id=?", (str(owner),)).fetchone())
    creds = bool(db.execute("SELECT 1 FROM live_credentials WHERE telegram_id=?", (str(owner),)).fetchone())
    bindings = [{"strategy_id": row["strategy_id"], "risk_settings": json.loads(row["settings"])} for row in rows]
    row = rows[-1] if rows else None
    settings = bindings[-1]["risk_settings"] if bindings else None
    strategy_id = row["strategy_id"] if row else None
    act = activation_status(db, owner)
    configured = bool(bindings)
    worker_should_execute = bool(
        act["execution_enabled"]
        and not paused
        and configured
        and creds
        and platform_global_enabled(db)
    )
    return {
        "owner": str(owner),
        "strategy_id": strategy_id,
        "strategy_ids": [x["strategy_id"] for x in bindings],
        "strategy_bindings": bindings,
        "live_execution_intent": strategy_id,
        "risk_settings": settings,
        "paused": paused,
        "credentials_saved": creds,
        "configured": configured,
        **act,
        "shadow_tracking_active": configured and not paused,
        "live_trading_enabled": live_trading_enabled(db, owner),
        "worker_should_execute": worker_should_execute,
        "display_modes": {
            "shadow": "Hypothetical sizing from public quotes; not exchange fills.",
            "live": "Exchange-confirmed orders and positions (requires live worker).",
        },
    }


def list_worker_candidates(db):
    owners = db.execute(
        "SELECT telegram_id FROM live_credentials ORDER BY telegram_id"
    ).fetchall()
    out = []
    for row in owners:
        profile = execution_profile(db, row["telegram_id"])
        if profile["worker_should_execute"]:
            out.append(profile)
    return out


def format_profile_summary(profile):
    lines = [
        "Live execution profile",
        f"Strategies (live intent): {len(profile.get('strategy_bindings') or [])}",
        f"Configured: {profile['configured']} | Paused: {profile['paused']}",
        f"Shadow tracking: {profile['shadow_tracking_active']} (hypothetical signals)",
        f"Live trading enabled: {profile['live_trading_enabled']} (exchange-confirmed path)",
        f"Worker should execute: {profile['worker_should_execute']}",
    ]
    settings=profile.get("risk_settings") or {}
    mode=settings.get("sizing_mode", "risk_based")
    value=settings.get("sizing_value")
    if mode=="fixed_usdt":
        lines.insert(4, f"Position sizing: fixed ${float(value):g} USDT (risk cap still applies)")
    elif mode=="account_pct":
        lines.insert(4, f"Position sizing: {float(value):g}% of available account (risk cap still applies)")
    else:
        lines.insert(4, "Position sizing: risk-based (legacy default)")
    bindings=profile.get("strategy_bindings") or []
    if bindings:
        lines.insert(2, "Selected IDs: " + ", ".join(x["strategy_id"][:12] for x in bindings))
    if profile.get("live_activation_at"):
        lines.append(f"Activated at: {profile['live_activation_at']}")
    return "\n".join(lines)


def format_readiness_telegram(report, profile):
    worker = report.get("worker_health") or {}
    mode = (worker.get("detail") or {}).get("mode") if isinstance(worker.get("detail"), dict) else None
    if report.get("worker_healthy") and mode == "disabled":
        worker_line = "Live worker: healthy (idle/disabled — not execution-ready)."
    elif report.get("worker_execution_ready"):
        worker_line = "Live worker: execution-ready (enabled heartbeat)."
    elif report.get("worker_healthy"):
        worker_line = f"Live worker: heartbeat ok (mode={mode or 'ok'})."
    else:
        worker_line = "Live worker: missing or stale heartbeat (id=2 required; paper collector does not count)."
    lines = [
        "📊 LIVE READINESS",
        "━━━━━━━━━━━━━━━━━━━━",
        format_profile_summary(profile),
        "",
        worker_line,
        f"Preflight ready: {report['preflight_ready']}",
        "Execution-ready: activation + global gates + enabled worker (separate from preflight).",
    ]
    if report.get("missing"):
        lines.append("Missing checks: " + ", ".join(report["missing"]))
        actions = {
            "private_auth": "Run 💳 Check balance to verify the saved Bitunix key.",
            "account_snapshot": "Run 📈 Exchange status and ensure the read-only exchange poller is fresh.",
            "position_reconciliation": "The exchange poller must report reconciled positions.",
            "order_reconciliation": "The exchange poller must report no unknown/pending order state.",
            "protective_order_verification": "Protection verification must be green before live orders can be armed.",
            "emergency_management": "Emergency cancel/flatten management is not signed off in Railway yet.",
            "execution_integration_test": "The live execution integration test is not signed off in Railway yet.",
            "persistent_journal": "The persistent order journal is not ready.",
            "operator_activation": "Live activation is already on; revoke it before another readiness pass.",
        }
        for key in report["missing"]:
            if key in actions:
                lines.append("Next: " + actions[key])
    else:
        lines.append("All checks green — you may run step 2: Enable live trading.")
    if not profile["configured"]:
        lines.append("Select a strategy first; those risk settings apply to live execution after activation.")
    if profile["live_trading_enabled"]:
        lines.append("Account flag is on; arm LIVE_EXECUTION_WORKER_ENABLED on Railway to place Bitunix orders.")
    else:
        lines.append("Connect/configure/deposit never enable trading.")
    return "\n".join(lines)
