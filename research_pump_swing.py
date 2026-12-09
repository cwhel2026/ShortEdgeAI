"""Dedicated forward-only pump exhaustion and swing-short candidate scanner."""
from collections import defaultdict
import math
import time
from storage import connect

WINDOWS = (86400, 259200, 604800)
THRESHOLD_PCT = 100.0
FRAME = 3600


def ensure_schema(db):
    db.execute("""CREATE TABLE IF NOT EXISTS pump_swing_candidates(
      symbol TEXT NOT NULL, window_seconds INTEGER NOT NULL, low REAL NOT NULL,
      peak REAL NOT NULL, last REAL NOT NULL, gain_pct REAL NOT NULL,
      retracement_pct REAL NOT NULL, reversal_confirmed INTEGER NOT NULL,
      reversal_reason TEXT NOT NULL, bars INTEGER NOT NULL, updated_ts REAL NOT NULL,
      PRIMARY KEY(symbol,window_seconds))""")
    # Index is provisioned once; do not issue CREATE INDEX on every 30-second scan.
    db.commit()


def _reversal(bars):
    if len(bars) < 4:
        return False, "insufficient_hourly_bars"