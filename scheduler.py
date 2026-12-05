"""Run as a separate research service; daily database claim prevents repeat generation."""
import os
import time
import logging
from architect import generate

def main():
    logging.basicConfig(level=logging.INFO)
    path=os.environ.get("DATABASE_URL") or os.environ.get("PAPER_DB","paper.sqlite")
    from jobs import Jobs
    import datetime
    queue=Jobs(path)
    from operations import initialize,heartbeat,capture_equity
    initialize(path)
    while True:
        try:
            heartbeat(path,'scheduler',{'paper_only':True})
            capture_equity(path)
            from feedback import snapshot
            snapshot(path)
            day=datetime.datetime.now(datetime.timezone.utc).date().isoformat()
            queue.enqueue('daily:'+day,'generate',{'batch':day})
            job=queue.claim('generate')
            if job:
                try:
                    result=generate(path,job['payload']['batch'])
                    queue.finish(job,result)
                except Exception as exc:
                    queue.finish(job,{'error_type':type(exc).__name__},error=True)
            from dynamic import DynamicWorker
            from lifecycle import Lifecycle
            live=DynamicWorker(path)
            life=Lifecycle(path)
            try:
                life.revalidate_versions()
                life.review()
            finally:
                live.db.close()
                life.db.close()
        except Exception:
            logging.error("Daily generation failed; inspect architect run status")
        try:
            from validation import run,run_screens
            logging.info("Candle screening result: %s",run_screens(path))
            result=run(path,os.environ.get("DATABASE_URL") or os.environ.get("TRADE_DB","trades.sqlite"))
            logging.info("Validation result: %s",result)
        except Exception:
            logging.exception("Validation failed")
        time.sleep(300)

if __name__=="__main__":
    main()
