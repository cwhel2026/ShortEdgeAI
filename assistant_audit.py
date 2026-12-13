"""Read-only system audit with explicit evidence and unavailable checks."""
import re
import time
import logging

def is_system_audit(message):
    q=message.lower()
    return bool(re.search(r"\b(?:audit|health check|healthcheck|diagnose|check)\b",q)
        and re.search(r"\b(?:entire|whole|system|platform|everything|collector|scanner|execution)\b",q)
        and not re.search(r"\b(?:create|generate|change|enable|disable|reset|delete|reverse)\b",q)
        and not re.search(r"\b[0-9a-f]{6,64}\b",q))

def audit(db,owner):
    from assistant_queries import read_project,_exists
    from assistant_diagnostics import runtime,exchange
    from assistant_railway import observe
    now=time.time()
    sections=[]
    def check(name,fn):
        try:
            data=fn()
            if not isinstance(data,list): raise ValueError("Invalid diagnostic")
            sections.append((name,data or ["No observations available."]))
        except Exception as exc:
            logging.warning("Edge audit section unavailable | section=%s type=%s",name,type(exc).__name__)
            sections.append((name,["UNVERIFIED: diagnostic source could not be read."]))
    def feed():
        d=runtime(db); lines=[]
        f=d.get("market_feed")
        if f:
            venue=f.get("active_venue")
            lines.append("Active feed: "+str(venue or "unknown")+".")
            lines.append("Eligible markets: "+str(f.get("eligible_count") if f.get("eligible_count") is not None else "unknown")+"; ranking cache "+("present" if f.get("rankings_available") else "missing")+".")
            pub=f.get("entry_publications")
            if not pub or not pub.get("fresh"): lines.append("ISSUE: fresh entry publications not confirmed; exit monitoring may still be active.")
            else: lines.append(f"Entry feed publication age: {pub['age_seconds']:.1f}s.")
            if not venue or venue=="NONE": lines.append("ISSUE: no active market-data venue reported.")
            if venue in ("BINANCE","MEXC"): lines.append("LIMITATION: primary feed differs from Bitunix execution venue.")
        else: lines.append("UNVERIFIED: market feed state unavailable.")
        h=d.get("worker_heartbeats")
        if h:
            fresh=sum(w.get("age_seconds") is not None and w["age_seconds"]<=90 for w in h.get("workers",[]))
            lines.append(f"Fresh worker heartbeats: {fresh}/{h['expected']}"+(" — ISSUE: missing or stale workers." if fresh<h["expected"] else "."))
        m=d.get("execution_metrics")
        if m:
            lines.append("Execution metrics "+("fresh" if m["fresh"] else "STALE")+".")
            metrics=m["metrics"]
            for k,label in (("queue_depth","Queue depth"),("live_oldest_event_age_s","Live oldest event age (s)"),("throughput_eps","Events/sec"),("active_scanners","Active scanners"),("entry_ticks","Entry ticks in last window"),("entry_evaluations","Strategy evaluations in last window")):
                if k in metrics: lines.append(f"{label}: {metrics[k]}.")
        else: lines.append("UNVERIFIED: execution metrics unavailable.")
        leases=d.get("partition_leases")
        if leases is not None:
            expired=sum(bool(x["expired"]) for x in leases)
            if expired: lines.append(f"ISSUE: {expired} expired partition leases recorded.")
        marks=d.get("price_coverage")
        if marks:
            lines.append(f"Fresh stored prices (30s): {marks[0]['fresh_symbols'] or 0}/{marks[0]['symbols']}.")
        return lines
    def scanner():
        d=read_project(db,owner,{"operation":"system"}); lines=[]
        worker=d.get("worker")
        if worker: lines.append(f"Worker heartbeat: {worker['status']} ({worker['age_seconds']:.1f}s old).")
        else: lines.append("UNVERIFIED: worker heartbeat missing.")
        lines.append(f"Registered strategies: {d['strategy_count']}.")
        if d.get("capacity") is not None:
            lines.extend(f"{row['state']}: {row['count']}." for row in d["capacity"])
        else: lines.append("UNVERIFIED: capacity state unavailable.")
        return lines
    def tracking():
        if not _exists(db,"research_positions") or not _exists(db,"research_accounts"): return ["UNVERIFIED: paper journal unavailable."]
        r=db.execute("""SELECT COUNT(*) AS total,COUNT(*) FILTER (WHERE p.exit_ts IS NULL) AS open,
          COUNT(*) FILTER (WHERE p.exit_ts IS NOT NULL) AS closed,MAX(p.entry_ts) AS last_entry,
          MAX(p.exit_ts) AS last_exit FROM research_positions p JOIN research_accounts a ON a.id=p.account_id
          WHERE a.initial_balance=1000""").fetchone()
        lines=[f"Current paper accounts: {r['open']} open / {r['closed']} closed trades."]
        for field,label in (("last_entry","Latest entry"),("last_exit","Latest close")):
            if r[field] is not None: lines.append(f"{label}: {max(0,now-r[field])/60:.1f} min ago.")
        lines.append("Funding not modelled. Trade counts do not establish fill accuracy or stop recovery.")
        return lines
    def live():
        d=exchange(db,owner); lines=[]
        a=d.get("activation")
        lines.append("Owner execution flag: "+("enabled" if a["execution_enabled"] else "disabled" if a else "unknown")+".") if a else lines.append("Owner execution flag: unknown.")
        s=d.get("exchange_snapshot")
        if not s: return lines+["UNVERIFIED: no exchange-poller snapshot."]
        if not s["fresh"]: return lines+["ISSUE: exchange-poller snapshot stale; current account/positions not verified."]
        state=s["state"]
        lines.append("Exchange-poller snapshot fresh.")
        lines.append("Open positions: "+str(state.get("positions","unknown"))+".")
        lines.append("Protection verified: "+str(state.get("protection_verified","unknown"))+".")
        lines.append("Reconciled: "+str(state.get("reconciled","unknown"))+".")
        if state.get("positions") and not state.get("protection_verified"): lines.append("ISSUE: open positions without confirmed protection.")
        return lines
    def railway():
        d=observe()
        if not d.get("available"): return ["UNVERIFIED: "+str(d.get("reason","Railway data unavailable"))+"."]
        return [f"{s['name']}: {s['status']}." for s in d.get("services",[])]
    def lab():
        from assistant_analytics import orderflow,format_orderflow
        return format_orderflow(orderflow(db)).splitlines()[1:]
    for name,fn in (("ORDER FLOW LAB",lab),("COLLECTOR / FEED",feed),("SCANNER",scanner),("TRADE TRACKING",tracking),("LIVE EXECUTION",live),("RAILWAY",railway)):
        check(name,fn)
    parts=["🔎 SHORT EDGE AI — SYSTEM AUDIT",time.strftime("%Y-%m-%d %H:%M:%S UTC",time.gmtime(now))]
    for name,lines in sections: parts.append("\n"+name+"\n"+"\n".join("• "+x for x in lines))
    parts.append("\nRead-only observations. Not a complete code, fill or gap audit. No trading settings changed.")
    return "\n".join(parts)
