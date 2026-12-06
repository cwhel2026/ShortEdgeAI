"""Aggregated research infrastructure snapshot for APIs and dashboard."""
from research_evolution import ancestry_summary, platform_summary


def _safe_count(db, sql):
    try:
        return int(db.execute(sql).fetchone()[0])
    except Exception:
        return 0


def ops_snapshot(db, execution_metrics=None):
    execution_metrics = execution_metrics or {}
    retired = _safe_count(db, "SELECT count(*) FROM research_retired")
    dynamic_active = _safe_count(db, "SELECT count(*) FROM dynamic_active")
    registered = _safe_count(db, "SELECT count(*) FROM strategy_registry")
    open_positions = _safe_count(
        db, "SELECT count(*) FROM research_positions WHERE exit_ts IS NULL"
    )
    return {
        "retired_count": int(retired),
        "dynamic_active": int(dynamic_active),
        "registered_strategies": int(registered),
        "open_positions": int(open_positions),
        "evaluation_throughput_eps": execution_metrics.get("throughput_eps"),
        "active_scanners": execution_metrics.get("active_scanners"),
        "queue_depth": execution_metrics.get("queue_depth"),
        "oldest_event_age_s": execution_metrics.get("oldest_event_age_s"),
        "evolution_head": platform_summary(db, limit=15),
        "ancestry_recent": ancestry_summary(db, limit=15),
        "limit_model": {
            "per_strategy_account": [
                "balance",
                "equity_estimate",
                "daily_max",
                "daily_loss_pct",
                "max_positions",
                "risk_pct",
                "open_margin",
                "max_exposure",
                "fees_today",
                "daily_realized",
                "cooldown",
            ],
            "platform_global": [
                "RESEARCH_MAX_ACTIVE_FORWARD",
                "research_capacity_state",
            ],
            "enforcement": "Postgres pg_advisory_xact_lock per strategy account on entry",
        },
    }