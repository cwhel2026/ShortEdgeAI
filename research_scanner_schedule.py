"""Batch global entry eligibility at catalogue refresh, not on every symbol/bar.

This is an *entry routing* optimisation. Position monitoring and pending
paper-fill checks remain outside the scanner index and must never be gated.
"""
import os
from research_account_limits import account_day_bounds


def global_entry_blocks(db, catalog, ts):
    """Return account_id -> reason for account-wide blocks.

    Market-specific cooldown and one-per-day rules intentionally stay in
    entry_blocks(), because a different symbol may still be eligible.
    Ledger-side atomic limits remain authoritative.
    """
    ids = sorted(catalog)
    if not ids:
        return {}
    start, end = account_day_bounds(ts)
    blocked = {}
    for offset in range(0, len(ids), 200):
        chunk = ids[offset:offset + 200]
        marks = ",".join("?" for _ in chunk)
        rows = db.execute("""
            SELECT a.id AS account_id, a.balance AS balance,
                a.initial_balance AS initial_balance,
                CASE WHEN r.id IS NOT NULL OR p.id IS NOT NULL THEN 1 ELSE 0 END AS disabled,
                coalesce(x.open_count, 0) AS open_count,
                coalesce(x.daily_count, 0) AS daily_count,
                coalesce(x.realized, 0) AS realized
            FROM research_accounts a
            LEFT JOIN research_retired r ON r.id = a.id
            LEFT JOIN research_paused p ON p.id = a.id
            LEFT JOIN (
                SELECT account_id,
                    sum(CASE WHEN exit_ts IS NULL THEN 1 ELSE 0 END) AS open_count,
                    sum(CASE WHEN entry_ts >= ? AND entry_ts < ? THEN 1 ELSE 0 END) AS daily_count,
                    sum(CASE WHEN exit_ts >= ? AND exit_ts < ? THEN realized ELSE 0 END) AS realized
                FROM research_positions
                WHERE account_id IN (""" + marks + """)
                    AND (exit_ts IS NULL OR entry_ts >= ? OR exit_ts >= ?)
                GROUP BY account_id
            ) x ON x.account_id = a.id
            WHERE a.id IN (""" + marks + ")",
            (start, end, start, end, *chunk, start, start, *chunk),
        ).fetchall()
        for row in rows:
            account = row["account_id"]
            config = catalog[account][0].get("execution", {})
            initial = row["initial_balance"]
            reason = None
            if row["disabled"] or initial != 1000 or row["balance"] <= 0:
                reason = "account_disabled"
            elif config.get("daily_max", 6) and row["daily_count"] >= config.get("daily_max", 6):
                reason = "daily_limit"
            elif (config.get("daily_loss_pct") is not None
                    and max(0, -row["realized"]) >= initial * float(config["daily_loss_pct"]) / 100):
                reason = "daily_loss_limit"
            elif row["open_count"] >= config.get(
                    "max_positions", max(1, int(os.environ.get("MAX_OPEN_POSITIONS", "3")))):
                reason = "position_limit"
            if reason:
                blocked[account] = reason
    return blocked



def prioritize_reversals(db, rows, definitions, reverse_rows, reverse_blocks, limit, pin, ts, priority_ids=()):
    """Transfer a paused parent's slot and lend entry-blocked slots to reversals."""
    reversals = sorted(
        (row for row in reverse_rows
         if row["id"] in definitions and row["funded"] and row["id"] not in reverse_blocks),
        key=lambda row: (row["created_ts"], row["id"]),
    )
    successors = {}
    for row in reversals:
        successors.setdefault(row["parent_id"], row["id"])

    eligible = [row for row in rows if row["paused_id"] is None or row["id"] in successors]
    reverse_ids = {row["id"] for row in reverse_rows}
    pinned = sorted(
        (row for row in eligible if row["initial_balance"] == 1000
         and row["id"] not in reverse_ids),
        key=lambda row: (-(row["balance"] / row["initial_balance"]), row["id"]),
    )[:pin] if pin else []
    # Explicitly requested 24/7 experiments are not ordinary new candidates.
    # Reserve their entry slots within the existing hard cap; respect pauses.
    priority_ids=set(priority_ids)
    reserved=[row for row in eligible if row["id"] in priority_ids and row["paused_id"] is None]
    reserved_ids={row["id"] for row in reserved}
    pinned=[row for row in pinned if row["id"] not in reserved_ids]
    pinned_ids = {row["id"] for row in pinned}
    ordered = reserved + pinned + [row for row in eligible if row["id"] not in pinned_ids|reserved_ids]
    selected = {}
    priority = {}
    for row in ordered:
        sid = row["id"]
        if row["paused_id"] is not None:
            sid = successors[sid]
            if sid not in selected:
                priority[sid] = "parent_slot"
        selected[sid] = definitions[sid]
        if len(selected) == limit:
            break

    waiting = [row["id"] for row in reversals if row["id"] not in selected]
    displaced = []
    if waiting and len(selected) == limit:
        blocked = global_entry_blocks(db, selected, ts)
        for sid in reversed(selected):
            if sid in blocked:
                displaced.append(sid)
                if len(displaced) == len(waiting):
                    break
        for sid, reverse in zip(displaced, waiting):
            del selected[sid]
            selected[reverse] = definitions[reverse]
            priority[reverse] = "borrowed_slot"
    return list(selected), priority, displaced
