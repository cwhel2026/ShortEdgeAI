"""Paper exit ownership fence. No independent writer or transfer API in this release.

A missing row means the existing research executor owns the position at epoch 0.
Explicit fence rows are reserved for a future coordinated handoff. All close and
protection mutations must inspect the fence while holding the position row lock.
An independent owner is deliberately not executable yet.
"""
from dataclasses import dataclass

DDL="""CREATE TABLE IF NOT EXISTS research_exit_ownership(
    position_id TEXT PRIMARY KEY,
    owner TEXT NOT NULL CHECK(owner IN ('research','independent')),
    epoch BIGINT NOT NULL CHECK(epoch>0),
    stream_watermark TEXT NOT NULL
)"""

@dataclass(frozen=True)
class ExitFence:
    owner:str="research"
    epoch:int=0
    stream_watermark:str=""

def ensure_schema(db):
    db.execute(DDL)
    db.commit()

def read_fence(db,position_id):
    row=db.execute("SELECT owner,epoch,stream_watermark FROM research_exit_ownership WHERE position_id=?",(position_id,)).fetchone()
    return ExitFence(row[0],int(row[1]),row[2]) if row else ExitFence()

def research_authorized(db,position_id,epoch=0):
    fence=read_fence(db,position_id)
    return fence.owner=="research" and fence.epoch==epoch

def lock_position(db,position_id):
    # SQLite serializes writers; PostgreSQL serializes the same position row.
    # Future transition code must acquire this lock before changing the fence.
    sql="SELECT * FROM research_positions WHERE id=?"
    if hasattr(db,"conn"):sql+=" FOR UPDATE"
    return db.execute(sql,(position_id,)).fetchone()

def update_research_stop(db,position_id,old_stop,new_stop,epoch=0):
    """Compare-and-set stop protection only under the current research fence."""
    with db:
        p=lock_position(db,position_id)
        if p is None or p["exit_ts"] is not None or p["stop"]!=old_stop:
            return False
        if not research_authorized(db,position_id,epoch):
            return False
        return db.execute("UPDATE research_positions SET stop=? WHERE id=? AND exit_ts IS NULL AND stop=?",
                          (new_stop,position_id,old_stop)).rowcount==1
