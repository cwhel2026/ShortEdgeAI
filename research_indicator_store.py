"""Persistent per-symbol/timeframe indicator state for shared recovery."""
import json
import time

DDL = """CREATE TABLE IF NOT EXISTS research_indicator_state(
  symbol TEXT NOT NULL,
  frame INTEGER NOT NULL,
  bar_end DOUBLE PRECISION NOT NULL,
  payload TEXT NOT NULL,
  updated_ts DOUBLE PRECISION NOT NULL,
  PRIMARY KEY(symbol, frame)
)"""


def ensure_schema(db):
    db.execute(DDL)
    db.commit()


def load_frame(db, symbol, frame, min_bar_end=None):
    ensure_schema(db)
    row = db.execute(
        "SELECT bar_end, payload FROM research_indicator_state WHERE symbol=? AND frame=?",
        (symbol, int(frame)),
    ).fetchone()
    if not row:
        return None
    bar_end = float(row[0])
    if min_bar_end is not None and bar_end < min_bar_end:
        return None
    data = json.loads(row[1])
    out = {}
    for item in data:
        key = (item["feature"], int(item["frame"]))
        out[key] = item["value"]
    return out


def save_frame(db, symbol, frame, bar_end, values, now=None):
    if not values:
        return
    ensure_schema(db)
    now = now or time.time()
    frame = int(frame)
    bar_end = float(bar_end)
    payload = [
        {"feature": key[0], "frame": int(key[1]), "value": val}
        for key, val in values.items()
        if isinstance(key, tuple) and len(key) == 2 and key[1] == frame
    ]
    if not payload:
        return
    body = json.dumps(payload, sort_keys=True, separators=(",", ":"))
    with db:
        db.execute(
            """INSERT INTO research_indicator_state VALUES(?,?,?,?,?)
               ON CONFLICT(symbol, frame) DO UPDATE SET
                 bar_end=excluded.bar_end,
                 payload=excluded.payload,
                 updated_ts=excluded.updated_ts
               WHERE excluded.bar_end>research_indicator_state.bar_end OR (excluded.bar_end=research_indicator_state.bar_end AND excluded.payload<>research_indicator_state.payload)""",
            (symbol, frame, bar_end, body, now),
        )


def merge_loaded(values, loaded):
    if not loaded:
        return values
    merged = dict(values)
    merged.update(loaded)
    return merged

def save_frames(db, frames):
    """Persist latest completed snapshots in bounded atomic batches."""
    if not frames:
        return
    rows=[]
    now=time.time()
    for (symbol,frame),(bar_end,values) in sorted(frames.items()):
        payload=[{"feature":key[0],"frame":int(key[1]),"value":val}
                 for key,val in values.items() if key[1]==frame]
        if payload:
            rows.append((symbol,frame,bar_end,json.dumps(payload,sort_keys=True,separators=(",",":")),now))
    with db:
        for start in range(0,len(rows),200):
            chunk=rows[start:start+200]
            db.execute("INSERT INTO research_indicator_state VALUES "+",".join(["(?,?,?,?,?)"]*len(chunk))+
                " ON CONFLICT(symbol,frame) DO UPDATE SET bar_end=excluded.bar_end,payload=excluded.payload,updated_ts=excluded.updated_ts WHERE excluded.bar_end>research_indicator_state.bar_end OR (excluded.bar_end=research_indicator_state.bar_end AND excluded.payload<>research_indicator_state.payload)",
                tuple(v for row in chunk for v in row))
