"""Incremental forward paper stats; avoids full-history leaderboard scans."""
import time

DDL = """CREATE TABLE IF NOT EXISTS research_forward_stats(
  account_id TEXT PRIMARY KEY,
  closed INTEGER NOT NULL,
  wins INTEGER NOT NULL,
  net_pnl DOUBLE PRECISION NOT NULL,
  updated_ts DOUBLE PRECISION NOT NULL
)"""


def ensure_schema(db):
    db.execute(DDL)
    db.commit()


def record_close(db, account_id, realized, now=None, initialize=True):
    if initialize:
        ensure_schema(db)
        with db:
            return record_close(db,account_id,realized,now,initialize=False)
    # Caller owns the transaction. No DDL, nested context or commit here.
    now = time.time() if now is None else now
    win = 1 if realized > 0 else 0
    db.execute(
            """INSERT INTO research_forward_stats VALUES(?,1,?,?,?)
               ON CONFLICT(account_id) DO UPDATE SET
                 closed=research_forward_stats.closed+1,
                 wins=research_forward_stats.wins+excluded.wins,
                 net_pnl=research_forward_stats.net_pnl+excluded.net_pnl,
                 updated_ts=excluded.updated_ts""",
            (account_id, win, float(realized), now),
        )


def read_account_stats(db, account_id):
    ensure_schema(db)
    row = db.execute(
        "SELECT closed, wins, net_pnl, updated_ts FROM research_forward_stats WHERE account_id=?",
        (account_id,),
    ).fetchone()
    if not row:
        return None
    closed = int(row[0])
    return {
        "closed": closed,
        "wins": int(row[1]),
        "net_pnl": float(row[2]),
        "win_rate": int(row[1]) / closed if closed else None,
        "updated_ts": float(row[3]),
    }


def leaderboard_snapshot(db, limit=100):
    ensure_schema(db)
    rows = db.execute(
        """SELECT account_id, closed, wins, net_pnl, updated_ts FROM research_forward_stats
           WHERE closed>0 ORDER BY net_pnl DESC LIMIT ?""",
        (int(limit),),
    ).fetchall()
    out = []
    for row in rows:
        closed = int(row[1])
        out.append(
            {
                "account_id": row[0],
                "closed": closed,
                "wins": int(row[2]),
                "net_pnl": float(row[3]),
                "win_rate": int(row[2]) / closed if closed else None,
                "updated_ts": float(row[4]),
            }
        )
    return out