"""Read-only exact-definition comparison; never match on names or returns."""
import json
from factory import canonical

def strategy_identity(definition):
    spec=json.loads(definition) if isinstance(definition,str) else dict(definition)
    # Provenance is not an execution rule. Keep direction, conditions, stops,
    # targets, execution options, and management intact.
    spec.pop("reverse_of",None)
    return canonical(spec)

def identities(db, strategy_ids):
    ids=sorted(set(strategy_ids))
    result={}
    if not ids:
        return result
    # Legacy SQLite test/install databases can contain ledger-only accounts.
    # Production PostgreSQL is expected to have the research registry.
    if not hasattr(db,"conn") and not db.execute("SELECT 1 FROM sqlite_master WHERE type='table' AND name='strategy_registry'").fetchone():
        return result
    for start in range(0,len(ids),200):
        chunk=ids[start:start+200]
        marks=",".join("?" for _ in chunk)
        for row in db.execute("SELECT id,definition FROM strategy_registry WHERE id IN ("+marks+")",tuple(chunk)).fetchall():
            result[row["id"]]=strategy_identity(row["definition"])
    return result

def equivalent_groups(db, strategy_ids):
    grouped={}
    for sid,key in identities(db,strategy_ids).items():
        grouped.setdefault(key,[]).append(sid)
    return [sorted(ids) for ids in grouped.values() if len(ids)>1]
