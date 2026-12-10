"""Read-only, bounded entry admission hints; ledger remains authoritative."""
import os
from research_account_limits import account_day_bounds

def entry_blocks(db, candidates, catalog, symbol, ts):
    start,end=account_day_bounds(ts)
    raw=symbol.split(":",1)[-1].replace("_","")
    aliases=(raw,"BITUNIX:"+raw,"BINANCE:"+raw,"MEXC:"+raw)
    blocked={}
    ids=sorted(set(candidates))
    for offset in range(0,len(ids),200):
        chunk=ids[offset:offset+200]
        marks=",".join("?" for _ in chunk)
        rows=db.execute("""
          SELECT a.id AS account_id,a.balance AS balance,a.initial_balance AS initial_balance,
            CASE WHEN r.id IS NOT NULL OR p.id IS NOT NULL THEN 1 ELSE 0 END AS disabled,
            coalesce(x.open_count,0) AS open_count,coalesce(x.daily_count,0) AS daily_count,coalesce(x.realized,0) AS realized,
            coalesce(x.market_daily,0) AS market_daily,x.last_exit AS last_exit
          FROM research_accounts a
          LEFT JOIN research_retired r ON r.id=a.id
          LEFT JOIN research_paused p ON p.id=a.id
          LEFT JOIN (
            SELECT account_id,
              sum(CASE WHEN exit_ts IS NULL THEN 1 ELSE 0 END) AS open_count,
              sum(CASE WHEN entry_ts>=? AND entry_ts<? THEN 1 ELSE 0 END) AS daily_count,
              sum(CASE WHEN exit_ts>=? AND exit_ts<? THEN realized ELSE 0 END) AS realized,
              sum(CASE WHEN symbol IN (?,?,?,?) AND entry_ts>=? AND entry_ts<? THEN 1 ELSE 0 END) AS market_daily,
              max(CASE WHEN symbol IN (?,?,?,?) THEN exit_ts ELSE NULL END) AS last_exit
            FROM research_positions WHERE account_id IN ("""+marks+""")
              AND (exit_ts IS NULL OR entry_ts>=? OR exit_ts>=? OR symbol IN (?,?,?,?))
            GROUP BY account_id
          ) x ON x.account_id=a.id
          WHERE a.id IN ("""+marks+")",
          (start,end,start,end,*aliases,start,end,*aliases,*chunk,start,start,*aliases,*chunk)).fetchall()
        for row in rows:
            account,balance,initial,disabled,opened,daily,realized,market_daily,last_exit=[row[key] for key in ("account_id","balance","initial_balance","disabled","open_count","daily_count","realized","market_daily","last_exit")]
            spec=catalog[account][0]
            config=spec.get("execution",{})
            hold=spec.get("hold_seconds") or 3153600000
            cooldown=config.get("cooldown",60 if hold<=300 else 900 if hold<=14400 else 3600)
            reason=None
            if disabled or initial!=1000 or balance<=0: reason="account_disabled"
            elif config.get("daily_max",6) and daily>=config.get("daily_max",6): reason="daily_limit"
            elif config.get("daily_loss_pct") is not None and max(0,-realized)>=initial*float(config["daily_loss_pct"])/100: reason="daily_loss_limit"
            elif opened>=config.get("max_positions",max(1,int(os.environ.get("MAX_OPEN_POSITIONS","3")))): reason="position_limit"
            elif config.get("one_per_day") and market_daily: reason="market_daily_limit"
            elif last_exit is not None and ts-last_exit<cooldown: reason="market_cooldown"
            if reason: blocked[account]=reason
    return blocked
