"""Aggregated research infrastructure snapshot for APIs and dashboard."""
from research_evolution import ancestry_summary, platform_summary


def _safe_count(db, sql):
    try:
        return int(db.execute(sql).fetchone()[0])
    except Exception:
        return 0


def account_coverage(db):
    """Mutually exclusive account states; do not equate registration with scanning."""
    rows = db.execute("""
        SELECT CASE
          WHEN r.id IS NOT NULL THEN 'retired'
          WHEN p.id IS NOT NULL THEN 'paused'
          WHEN d.id IS NULL THEN 'not_in_dynamic_catalog'
          WHEN c.state IS NULL THEN 'capacity_unclassified'
          ELSE c.state END AS coverage_state, count(*) AS n
        FROM research_accounts a
        LEFT JOIN research_retired r ON r.id=a.id
        LEFT JOIN research_paused p ON p.id=a.id
        LEFT JOIN dynamic_active d ON d.id=a.id
        LEFT JOIN research_capacity_state c ON c.strategy_id=a.id
        GROUP BY 1
    """).fetchall()
    states = {row[0]: int(row[1]) for row in rows}
    return {"total_accounts": sum(states.values()), "states": states}


def ops_snapshot(db, execution_metrics=None):
    execution_metrics = execution_metrics or {}
    retired = _safe_count(db, "SELECT count(*) FROM research_retired")
    dynamic_active = _safe_count(db, "SELECT count(*) FROM dynamic_active")
    registered = _safe_count(db, "SELECT count(*) FROM strategy_registry")
    open_positions = _safe_count(
        db, "SELECT count(*) FROM research_positions WHERE exit_ts IS NULL"
    )
    return {
        "account_coverage": account_coverage(db),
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