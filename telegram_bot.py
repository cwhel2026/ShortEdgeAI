"""Run one replica with python -m telegram_bot. Paper research only."""
import os
import time
import logging
import httpx

COMMANDS={"/status":"/system/worker","/leaderboard":"/research/leaderboard","/accounts":"/research/equity","/data":"/research/data/coverage","/markets":"/market/tickers","/batches":"/research/batches","/generate":"/research/generate"}
HELP="Short Edge AI | Paper research\n/status - collector health\n/leaderboard - strategy rankings\n/accounts - paper accounts\n/data - data coverage\n/markets - market count\n/batches - generation history\n/generate - generate up to 20 strategies (API costs apply)"

def format_result(cmd,d):
    if cmd=="/status": return f"Collector: {d['status']}\nEvents: {d['events_processed']}\nLive trading: disabled"
    if cmd=="/generate": return f"Queued up to {d['max_candidates']} candidates. Check /batches."
    if cmd=="/data": return f"Candle series: {len(d['candles'])}\nCandles: {sum(x['bars'] for x in d['candles'])}\nTrade markets: {len(d['trades'])}"
    if cmd=="/markets": return f"Bitunix markets: {d['count']}"
    if cmd=="/leaderboard":
        return "\n\n".join(f"{x['hypothesis'][:180]}\nClosed: {x['metrics']['closed']} | Expectancy: {x['metrics']['expectancy_usd']}" for x in d["strategies"][:10]) or "No strategies yet."
    if cmd=="/accounts":
        return "\n".join(f"{x['id'][:10]} | Balance: {x['balance']:.2f} | Equity: {x['equity_before_funding']} | Open: {x['open_positions']}" for x in d["accounts"][:20]) or "No paper accounts yet."
    return "\n".join(f"{x['day']}: {x['status']}" for x in d["runs"][-15:]) or "No generation runs yet."

def command(text):
    text=text.strip().lower()
    if text.startswith("/"): return text.split()[0].split("@")[0]
    return {"status":"/status","show me the leaderboard":"/leaderboard","generate 20 strategies":"/generate","show accounts":"/accounts","data coverage":"/data"}.get(text,"/help")

def main():
    token=os.environ["TELEGRAM_BOT_TOKEN"]
    chat=os.environ["TELEGRAM_CHAT_ID"]
    if not chat.isdecimal(): raise ValueError("Use your private positive Telegram chat ID")
    base=os.environ["RESEARCH_API_URL"].rstrip("/")
    auth={"Authorization":"Bearer "+os.environ["DASHBOARD_TOKEN"]}
    url="https://api.telegram.org/bot"+token+"/"
    offset=None
    with httpx.Client(timeout=40) as client:
        def tg(method,body):
            response=client.post(url+method,json=body)
            if response.status_code!=200: raise RuntimeError("Telegram request failed")
            d=response.json()
            if not d.get("ok"): raise RuntimeError("Telegram rejected request")
            return d["result"]
        tg("deleteWebhook",{"drop_pending_updates":True})
        logging.info("Telegram polling started")
        while True:
            try:
                updates=tg("getUpdates",{"offset":offset,"timeout":25,"allowed_updates":["message"]})
                for u in updates:
                    offset=u["update_id"]+1
                    m=u.get("message",{})
                    if str(m.get("chat",{}).get("id"))!=chat or m.get("chat",{}).get("type")!="private" or str(m.get("from",{}).get("id"))!=chat: continue
                    cmd=command(m.get("text",""))
                    reply=HELP
                    if cmd in COMMANDS:
                        try:
                            response=client.request("POST" if cmd=="/generate" else "GET",base+COMMANDS[cmd],headers=auth)
                            reply=format_result(cmd,response.json()) if response.is_success else f"Research API returned {response.status_code}. Check configuration or generation limits."
                        except Exception: reply="Research API unavailable. Check Railway service logs."
                    tg("sendMessage",{"chat_id":chat,"text":reply[:3900]})
            except Exception:
                logging.warning("Telegram polling failed; retrying")
                time.sleep(5)

if __name__=="__main__":
    logging.basicConfig(level=logging.INFO)
    main()
