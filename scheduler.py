"""Run as a separate research service; daily database claim prevents repeat generation."""
import os
import time
import logging
from architect import generate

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
            from validation import run,run_screens
            logging.info("Candle screening result: %s",run_screens(path))
            result=run(path,os.environ.get("DATABASE_URL") or os.environ.get("TRADE_DB","trades.sqlite"))
            logging.info("Validation result: %s",result)
        except Exception:
            logging.exception("Validation failed")
        time.sleep(300)

if __name__=="__main__":
    main()
