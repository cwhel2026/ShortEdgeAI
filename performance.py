"""Observed paper performance, not a forecast or portfolio equity curve."""
from collections import defaultdict

def leaderboard(rows):
    groups=defaultdict(list)
    for row in rows:
        if row["exit_ts"] is not None and row["realized"] is not None:
            groups[row["strategy"]].append(row)
    results=[]
    for strategy,trades in groups.items():
        trades.sort(key=lambda t:(t["exit_ts"],t["id"]))
        pnl=[t["realized"] for t in trades]
        returns=[t["realized"]/(t["entry"]*t["qty"])*100 for t in trades]
        wins=sum(x>0 for x in pnl)
        losses=-sum(x for x in pnl if x<0)
        gains=sum(x for x in pnl if x>0)
        equity=peak=drawdown=0
        for x in pnl:
            equity+=x
            peak=max(peak,equity)
            drawdown=max(drawdown,peak-equity)
        results.append(dict(strategy=strategy,closed=len(pnl),wins=wins,
            win_rate_pct=100*wins/len(pnl),net_pnl_before_funding=sum(pnl),
            expectancy_pct=sum(returns)/len(returns),
            profit_factor=gains/losses if losses else None,
            closed_pnl_drawdown=drawdown,
            sample_status="limited" if len(pnl)<30 else "research_sample",
            funding_modelled=False))
    return sorted(results,key=lambda r:r["expectancy_pct"],reverse=True)
