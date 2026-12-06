"""Per-strategy account aggregates for atomic entry enforcement."""
import math


def account_day_bounds(ts):
    day_start = math.floor(ts / 86400) * 86400
    return day_start, day_start + 86400


def account_risk_snapshot(db, account_id, ts, leverage=10):
    """Balance, exposure, margin, fees, daily activity — under caller transaction."""
    acct = db.execute(
        "SELECT balance, initial_balance, max_exposure FROM research_accounts WHERE id=?",
        (account_id,),
    ).fetchone()
    if not acct:
        return None
    day_start, day_end = account_day_bounds(ts)
    open_row = db.execute(
        """SELECT coalesce(sum(entry*qty),0) AS notional,
                  coalesce(sum(entry_fee),0) AS open_fees,
                  count(*) AS open_count,
                  coalesce(sum(r.margin),0) AS margin
           FROM research_positions p
           LEFT JOIN research_position_risk r ON r.id=p.id
           WHERE p.account_id=? AND p.exit_ts IS NULL""",
        (account_id,),
    ).fetchone()
    closed_day = db.execute(
        """SELECT count(*) AS trades,
                  coalesce(sum(realized),0) AS realized,
                  coalesce(sum(entry_fee+exit_fee),0) AS fees
           FROM research_positions
           WHERE account_id=? AND exit_ts IS NOT NULL
             AND entry_ts>=? AND entry_ts<?""",
        (account_id, day_start, day_end),
    ).fetchone()
    daily_trades = db.execute(
        "SELECT count(*) FROM research_positions WHERE account_id=? AND entry_ts>=? AND entry_ts<?",
        (account_id, day_start, day_end),
    ).fetchone()[0]
    notional = float(open_row["notional"] or 0)
    margin = float(open_row["margin"] or 0)
    if margin <= 0 and notional > 0:
        margin = notional / max(1, leverage)
    balance = float(acct["balance"])
    daily_realized = float(closed_day["realized"] or 0)
    daily_loss = max(0.0, -daily_realized)
    return {
        "balance": balance,
        "initial_balance": float(acct["initial_balance"]),
        "max_exposure": float(acct["max_exposure"]),
        "open_positions": int(open_row["open_count"] or 0),
        "open_notional": notional,
        "open_margin": margin,
        "equity_estimate": balance + margin,
        "daily_trades": int(daily_trades),
        "daily_realized": daily_realized,
        "daily_loss": daily_loss,
        "fees_today": float(closed_day["fees"] or 0) + float(open_row["open_fees"] or 0),
    }