"""Run as a separate research service; daily database claim prevents repeat generation."""
import os
import time
import logging
from architect import generate

def admit_forward(path):
    import json
    from factory import Factory,validate
    from dynamic import DynamicWorker
    f=Factory(path)
    worker=DynamicWorker(path)
    admitted=[]
    try:
        worker.db.execute("CREATE TABLE IF NOT EXISTS forward_admissions(id TEXT PRIMARY KEY, admitted_ts REAL NOT NULL)")
        worker.db.commit()
        rows=f.db.execute("SELECT * FROM strategy_registry s WHERE NOT EXISTS (SELECT 1 FROM forward_admissions a WHERE a.id=s.id) ORDER BY created_ts,id").fetchall()
        for row in rows:
            spec=json.loads(row["definition"])
            try:
                validate(spec)
                rules=[r for group in spec["entries"].values() for r in group]+[r for stages in spec.get("sequence",{}).values() for group in stages for r in group]
                if any(r["feature"] in {"funding_rate","book_imbalance"} for r in rules): continue
                worker.activate(row["id"],spec)
                with worker.db:
                    worker.db.execute("INSERT INTO forward_admissions VALUES(?,?) ON CONFLICT(id) DO NOTHING",(row["id"],time.time()))
                admitted.append(row["id"])
            except (ValueError,KeyError,TypeError):
                logging.warning("Invalid forward candidate: %s",row["id"])
        return admitted
    finally:
        worker.db.close()
        f.db.close()

def main():
    logging.basicConfig(level=logging.INFO)
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    if not os.environ.get("OPENAI_API_KEY") or not os.environ.get("STRATEGY_MODEL"):
        raise RuntimeError("AI configuration required")
    while True:
        try:
            from feedback import snapshot
            snapshot(path)
            result=generate(path)
            logging.info("Daily generation result: %s",result)
        except Exception:
            logging.error("Daily generation failed; inspect architect run status")
        try:
            logging.info("Forward admissions: %s",admit_forward(path))
        except Exception:
            logging.exception("Forward admission failed")
        try:
            from equity import record_history
            logging.info("Equity snapshots: %s",record_history(path,time.time()))
        except Exception:
            logging.exception("Equity history failed")
        time.sleep(300)

if __name__=="__main__":
    main()
