"""Forward-only evolution intelligence from closed paper trades (no backtesting)."""
import json
import math
import statistics
import time
from collections import Counter, defaultdict

PROFILE_DDL = """CREATE TABLE IF NOT EXISTS research_evolution_profile(
  strategy_id TEXT PRIMARY KEY,
  closed INTEGER NOT NULL,
  confidence TEXT NOT NULL,
  metrics_json TEXT NOT NULL,
  regimes_json TEXT NOT NULL,
  weaknesses_json TEXT NOT NULL,
  updated_ts DOUBLE PRECISION NOT NULL
)"""

MIN_OBSERVE = 30
MIN_PROMOTE = 50
MIN_PF_PROMOTE = 1.2


def ensure_schema(db):
    db.execute(PROFILE_DDL)
    db.commit()


PENDING_DDL = """CREATE TABLE IF NOT EXISTS research_evolution_pending(
  strategy_id TEXT PRIMARY KEY, revision INTEGER NOT NULL, queued_at DOUBLE PRECISION NOT NULL)"""

def ensure_pending_schema(db):
    db.execute(PENDING_DDL)
    db.commit()

def enqueue_profile(db,strategy_id,now=None):
    """Called in the same transaction as the authoritative paper close."""
    db.execute("""INSERT INTO research_evolution_pending VALUES(?,1,?)
        ON CONFLICT(strategy_id) DO UPDATE SET
        revision=research_evolution_pending.revision+1,queued_at=excluded.queued_at""",
        (strategy_id,time.time() if now is None else now))

def drain_pending_profiles(db,limit=100):
    """Background analytics only. Conditional delete preserves newer closes."""
    rows=db.execute("""SELECT strategy_id,revision FROM research_evolution_pending
                       ORDER BY queued_at,strategy_id LIMIT ?""",(int(limit),)).fetchall()
    completed=0
    failed=0
    for strategy_id,revision in ((r[0],r[1]) for r in rows):
        try:
            profile=refresh_profile(db,strategy_id)
            if profile is None:
                failed+=1
                continue
            with db:
                db.execute("DELETE FROM research_evolution_pending WHERE strategy_id=? AND revision=?",
                           (strategy_id,revision))
            completed+=1
        except Exception:
            db.rollback() if hasattr(db,"rollback") else db.conn.rollback()
            __import__("logging").getLogger(__name__).exception("Forward profile refresh failed")
            failed+=1
    return {"completed":completed,"failed":failed,"remaining":db.execute("SELECT count(*) FROM research_evolution_pending").fetchone()[0]}

def _session_bucket(entry_ts):
    hour = time.gmtime(entry_ts).tm_hour
    if 0 <= hour < 8:
        return "asia"
    if 8 <= hour < 16:
        return "europe"
    return "us"


def confidence_label(closed, expectancy, profit_factor):
    if closed < MIN_OBSERVE:
        return "insufficient_sample"
    if closed >= MIN_PROMOTE and expectancy is not None and expectancy > 0:
        if profit_factor is not None and profit_factor >= MIN_PF_PROMOTE:
            return "promotion_eligible"
        if profit_factor is not None and profit_factor >= 1.0:
            return "qualified_observe"
    if closed >= MIN_OBSERVE and expectancy is not None and expectancy <= 0:
        return "mutation_watch"
    return "observe"


def analyze_forward_closes(db, strategy_id, limit=500):
    """Aggregate closed forward trades only for one strategy account."""
    from research_position_excursions import ensure_schema as ensure_excursions

    ensure_excursions(db)
    rows = db.execute(
        """SELECT p.*, r.planned_risk, r.initial_stop, r.leverage, c.context,
                  e.mfe_pct, e.mae_pct
           FROM research_positions p
           LEFT JOIN research_position_risk r ON r.id=p.id
           LEFT JOIN research_entry_context c ON c.id=p.id
           LEFT JOIN research_position_excursions e ON e.id=p.id
           WHERE p.account_id=? AND p.exit_ts IS NOT NULL
           ORDER BY p.exit_ts DESC LIMIT ?""",
        (strategy_id, int(limit)),
    ).fetchall()
    if not rows:
        return None
    pnls = []
    rs = []
    regimes = Counter()
    sessions = Counter()
    sides = Counter()
    reasons = Counter()
    vol_proxy = []
    symbols = Counter()
    mfes = []
    maes = []
    wins = 0
    losses = 0
    streak = 0
    max_loss_streak = 0
    equity = 0.0
    peak = 0.0
    max_dd = 0.0
    span_h = 0.0
    if len(rows) >= 2:
        span_h = max(0, (float(rows[0]["exit_ts"]) - float(rows[-1]["entry_ts"])) / 3600)
    for row in reversed(list(rows)):
        pnl = float(row["realized"])
        pnls.append(pnl)
        equity += pnl
        peak = max(peak, equity)
        max_dd = max(max_dd, peak - equity)
        if pnl > 0:
            wins += 1
            streak = 0
        else:
            losses += 1
            streak += 1
            max_loss_streak = max(max_loss_streak, streak)
        sides[row["side"]] += 1
        symbols[row["symbol"]] += 1
        reasons[row["reason"] or "unknown"] += 1
        if row["mfe_pct"] is not None:
            mfes.append(float(row["mfe_pct"]))
        if row["mae_pct"] is not None:
            maes.append(float(row["mae_pct"]))
        sessions[_session_bucket(float(row["entry_ts"]))] += 1
        risk = row["planned_risk"]
        if risk and float(risk) > 0:
            rs.append(pnl / float(risk))
        if row["context"]:
            try:
                ctx = json.loads(row["context"])
                for label in ctx.get("regimes", []):
                    regimes[str(label)] += 1
            except (json.JSONDecodeError, TypeError):
                pass
        entry, exit_p = float(row["entry"]), float(row["exit_price"])
        if entry > 0:
            move = abs(exit_p / entry - 1) * 100
            vol_proxy.append(move)
    gains = sum(x for x in pnls if x > 0)
    loss_sum = -sum(x for x in pnls if x < 0)
    expectancy = statistics.mean(pnls) if pnls else None
    pf = gains / loss_sum if loss_sum else None
    weaknesses = []
    if reasons.get("stop", 0) > len(pnls) * 0.55:
        weaknesses.append("stop-heavy exits")
    if max_loss_streak >= 5:
        weaknesses.append(f"loss_streak_{max_loss_streak}")
    if sessions and max(sessions.values()) / len(pnls) > 0.7:
        weaknesses.append("session_concentration")
    if mfes and maes and statistics.mean(mfes) < statistics.mean(maes) * 0.6:
        weaknesses.append("adverse_excursion_dominance")
    if mfes and maes and statistics.mean(mfes) > 0:
        eff = statistics.mean(maes) / statistics.mean(mfes)
        if eff > 1.4:
            weaknesses.append("poor_sl_tp_efficiency")
    metrics = {
        "closed": len(pnls),
        "wins": wins,
        "losses": losses,
        "expectancy_usd": expectancy,
        "profit_factor": pf,
        "win_rate": wins / len(pnls) if pnls else None,
        "avg_r": statistics.mean(rs) if rs else None,
        "max_loss_streak": max_loss_streak,
        "stop_rate": reasons.get("stop", 0) / len(pnls),
        "target_rate": reasons.get("target", 0) / len(pnls),
        "avg_abs_move_pct": statistics.mean(vol_proxy) if vol_proxy else None,
        "long_share": sides.get("long", 0) / len(pnls),
        "short_share": sides.get("short", 0) / len(pnls),
        "max_drawdown_usd": max_dd,
        "trades_per_day": len(pnls) / max(span_h / 24, 1 / 24),
        "avg_mfe_pct": statistics.mean(mfes) if mfes else None,
        "avg_mae_pct": statistics.mean(maes) if maes else None,
        "symbol_count": len(symbols),
    }
    confidence = confidence_label(len(pnls), expectancy, pf)
    return {
        "strategy_id": strategy_id,
        "confidence": confidence,
        "metrics": metrics,
        "regimes": dict(regimes),
        "sessions": dict(sessions),
        "symbols": dict(symbols),
        "weaknesses": weaknesses,
    }


def persist_profile(db, profile, now=None):
    if not profile:
        return
    ensure_schema(db)
    now = now or time.time()
    with db:
        db.execute(
            """INSERT INTO research_evolution_profile VALUES(?,?,?,?,?,?,?)
               ON CONFLICT(strategy_id) DO UPDATE SET
                 closed=excluded.closed,
                 confidence=excluded.confidence,
                 metrics_json=excluded.metrics_json,
                 regimes_json=excluded.regimes_json,
                 weaknesses_json=excluded.weaknesses_json,
                 updated_ts=excluded.updated_ts""",
            (
                profile["strategy_id"],
                profile["metrics"]["closed"],
                profile["confidence"],
                json.dumps(profile["metrics"], sort_keys=True),
                json.dumps(profile["regimes"], sort_keys=True),
                json.dumps(profile["weaknesses"]),
                now,
            ),
        )


def refresh_profile(db, strategy_id):
    profile = analyze_forward_closes(db, strategy_id)
    if profile:
        persist_profile(db, profile)
    return profile


def platform_summary(db, limit=25):
    ensure_schema(db)
    rows = db.execute(
        """SELECT strategy_id, closed, confidence, metrics_json, regimes_json, weaknesses_json, updated_ts
           FROM research_evolution_profile ORDER BY updated_ts DESC LIMIT ?""",
        (int(limit),),
    ).fetchall()
    out = []
    for row in rows:
        out.append(
            {
                "strategy_id": row[0],
                "closed": int(row[1]),
                "confidence": row[2],
                "metrics": json.loads(row[3]),
                "regimes": json.loads(row[4]),
                "weaknesses": json.loads(row[5]),
                "updated_ts": float(row[6]),
            }
        )
    return out


def lineage_row(db, strategy_id):
    reg = db.execute(
        "SELECT parent_id, hypothesis FROM strategy_registry WHERE id=?",
        (strategy_id,),
    ).fetchone()
    mut = db.execute(
        "SELECT parent_id, rationale, changes FROM strategy_mutations WHERE strategy_id=?",
        (strategy_id,),
    ).fetchone()
    if not reg:
        return None
    return {
        "strategy_id": strategy_id,
        "parent_id": reg["parent_id"],
        "hypothesis": reg["hypothesis"],
        "mutation_rationale": mut["rationale"] if mut else None,
        "mutation_changes": mut["changes"] if mut else None,
    }


def ancestry_summary(db, limit=20):
    db.execute(
        """CREATE TABLE IF NOT EXISTS strategy_mutations(
        strategy_id TEXT PRIMARY KEY, parent_id TEXT NOT NULL, evidence_id TEXT NOT NULL,
        rationale TEXT NOT NULL, changes TEXT NOT NULL)"""
    )
    db.commit()
    rows = db.execute(
        """SELECT s.id, s.parent_id, m.rationale
           FROM strategy_registry s
           LEFT JOIN strategy_mutations m ON m.strategy_id=s.id
           WHERE s.parent_id IS NOT NULL
           ORDER BY s.created_ts DESC LIMIT ?""",
        (int(limit),),
    ).fetchall()
    return [
        {"strategy_id": r[0], "parent_id": r[1], "mutation_rationale": r[2]}
        for r in rows
    ]