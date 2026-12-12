"""Owner-authorized, versioned paper migration. Never alters old trades or live bindings."""
import hashlib
import json
import logging
import time

from factory import canonical, reverse_spec, reverse_contract_status

VERSION="owner_exact_inverse_2026_12_12_v1"
ARCHIVE_REASON="superseded_exact_inverse_v1"

def migrate(db,now=None):
    now=time.time() if now is None else now
    db.execute("CREATE TABLE IF NOT EXISTS reverse_migration_runs(version TEXT PRIMARY KEY, completed_ts REAL NOT NULL, report TEXT NOT NULL)")
    db.execute("CREATE TABLE IF NOT EXISTS reverse_migration_items(old_id TEXT PRIMARY KEY, parent_id TEXT NOT NULL, replacement_id TEXT, status TEXT NOT NULL, detail TEXT NOT NULL)")
    db.commit()
    with db:
        # One release-specific claim, not an autonomous mutation loop.
        claim=db.execute("INSERT INTO reverse_migration_runs VALUES(?,?,?) ON CONFLICT DO NOTHING",(VERSION,now,"{}"))
        if not claim.rowcount:
            return json.loads(db.execute("SELECT report FROM reverse_migration_runs WHERE version=?",(VERSION,)).fetchone()[0])
        rows=db.execute("SELECT id,parent_id,definition,hypothesis,created_ts FROM strategy_registry ORDER BY created_ts,id").fetchall()
        definitions={r["id"]:r for r in rows}
        report={"version":VERSION,"examined":0,"already_correct":0,"replaced":0,"archived":0,"unsupported":0,"missing_parent":0,"unfunded":0,"live_bindings_require_review":0,"replacement_active":0}
        # Parent first, child last, but compare against actual immutable original.
        for row in rows:
            old=row["id"]; spec=json.loads(row["definition"]); parent=spec.get("reverse_of")
            if not parent: continue
            report["examined"]+=1
            original=definitions.get(parent)
            account=db.execute("SELECT initial_balance,max_exposure FROM research_accounts WHERE id=?",(old,)).fetchone()
            replacement=None
            status=None
            if not original:
                status="missing_parent"; detail={"status":status}
            else:
                parent_spec=json.loads(original["definition"])
                detail=reverse_contract_status(parent_spec,spec,parent)
                status=detail["status"]
            if status=="exact_inverse":
                report["already_correct"]+=1
                replacement=old
            elif not account:
                report["unfunded"]+=1
                status="unfunded"
            else:
                # Lock old account against concurrent paper entry; never edit any
                # old definition, balance, position or order. Retirement prevents
                # legacy automatic leaderboard resume.
                db.execute("UPDATE research_accounts SET balance=balance WHERE id=?",(old,))
                retired=db.execute("SELECT reason FROM research_retired WHERE id=?",(old,)).fetchone()
                paused=bool(db.execute("SELECT 1 FROM research_paused WHERE id=?",(old,)).fetchone())
                active=bool(db.execute("SELECT 1 FROM dynamic_active WHERE id=?",(old,)).fetchone())
                db.execute("INSERT INTO research_paused VALUES(?) ON CONFLICT DO NOTHING",(old,))
                db.execute("INSERT INTO research_retired VALUES(?,?,?) ON CONFLICT(id) DO UPDATE SET reason=excluded.reason",(old,now,ARCHIVE_REASON))
                db.execute("DELETE FROM dynamic_pending WHERE account_id=?",(old,))
                db.execute("DELETE FROM dynamic_active WHERE id=?",(old,))
                report["archived"]+=1
                # Keep live bindings and existing orders intact; never activate
                # a new strategy on a real account by copying a binding.
                from assistant_queries import _exists
                bound=False
                for table in ("live_strategy_preferences","live_preferences"):
                    if _exists(db,table) and db.execute("SELECT 1 FROM "+table+" WHERE strategy_id=? LIMIT 1",(old,)).fetchone():
                        bound=True
                if bound: report["live_bindings_require_review"]+=1
                detail.update({"was_paused":paused,"was_retired":bool(retired),"previous_retirement_reason":retired["reason"] if retired else None,"was_active":active,"live_binding_review":bound})
                if status=="legacy_mismatch" and account["initial_balance"]==1000:
                    corrected=reverse_spec(parent_spec,parent)
                    body=canonical(corrected)
                    replacement=hashlib.sha256(body.encode()).hexdigest()
                    # Unique canonical replacement; do not reset already-existing
                    # corrected accounts or their independent owner pause state.
                    inserted=db.execute("INSERT INTO strategy_registry VALUES(?,?,?,?,?) ON CONFLICT(id) DO NOTHING",(replacement,parent,body,"Exact inverse of "+parent[:12]+": "+original["hypothesis"],now)).rowcount
                    fresh=db.execute("INSERT INTO research_accounts VALUES(?,?,?,?) ON CONFLICT(id) DO NOTHING",(replacement,1000,1000,account["max_exposure"])).rowcount
                    if fresh:
                        if active and not paused and not retired:
                            db.execute("INSERT INTO dynamic_active VALUES(?,?) ON CONFLICT(id) DO NOTHING",(replacement,body))
                            report["replacement_active"]+=1
                        else:
                            db.execute("INSERT INTO research_paused VALUES(?) ON CONFLICT DO NOTHING",(replacement,))
                    status="replaced"
                    report["replaced"]+=1
                    detail.update({"new_definition":bool(inserted),"new_account":bool(fresh)})
                elif status=="missing_parent":
                    report["missing_parent"]+=1
                else:
                    report["unsupported"]+=1
                    if status=="legacy_mismatch": detail["reason"]="Non-current paper account; not reactivated"
            db.execute("INSERT INTO reverse_migration_items VALUES(?,?,?,?,?) ON CONFLICT(old_id) DO NOTHING",(old,parent,replacement,status,json.dumps(detail,sort_keys=True)))
        db.execute("UPDATE reverse_migration_runs SET report=? WHERE version=?",(json.dumps(report,sort_keys=True),VERSION))
    return report

def run(path):
    from dynamic import DynamicWorker
    from factory import Factory
    f=Factory(path); f.db.close()
    worker=DynamicWorker(path)
    try:
        report=migrate(worker.db)
        logging.info("OWNER REVERSE MIGRATION | %s",json.dumps(report,sort_keys=True))
        return report
    finally: worker.db.close()
