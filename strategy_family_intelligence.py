"""Read-only family research analytics, using recorded forward paper closes."""
import json
from collections import defaultdict,Counter
from strategy_design import FAMILIES,validate_design

MAX_BATCHES=2000

def declared_families(db):
    from assistant_queries import _exists
    if not _exists(db,"architect_runs"):
        return {},False
    rows=db.execute("SELECT detail FROM architect_runs WHERE status IN ('complete','partial') AND detail IS NOT NULL ORDER BY day DESC LIMIT ?",(MAX_BATCHES+1,)).fetchall()
    labels=defaultdict(set)
    for row in rows[:MAX_BATCHES]:
        try:
            detail=json.loads(row[0])
            family=(detail.get("configuration") or {}).get("family")
            if family in FAMILIES:
                for sid in detail.get("accepted_ids",[]):
                    if isinstance(sid,str):labels[sid].add(family)
        except (TypeError,ValueError,AttributeError):continue
    return labels,len(rows)>MAX_BATCHES

def classify(spec,hypothesis="",declared=()):
    """Keep special cohorts separate; never invent historical design intent."""
    if spec.get("reverse_of"):return "reverse","explicit_cohort"
    if str(hypothesis).startswith("24/7 top-5 clone of "):return "top5_24_7","explicit_cohort"
    if (spec.get("execution") or {}).get("market")=="pump_swings":return "pump_swing","explicit_cohort"
    if len(declared)==1:
        return next(iter(declared)),"recorded_generation"
    if len(declared)>1:return "ambiguous","conflicting_generation"
    matches=[]
    for family in FAMILIES:
        try:validate_design(spec,family)
        except (ValueError,TypeError,KeyError,AttributeError):continue
        matches.append(family)
    if len(matches)==1:return matches[0],"inferred_rule_contract"
    return ("ambiguous" if matches else "unclassified"),"inferred_rule_contract"

def entry_signature(spec):
    """Exact rule overlap, ignoring sizing/exits; not measured signal correlation."""
    from factory import canonical
    normalized=json.loads(canonical(spec))
    return json.dumps({k:normalized[k] for k in ("direction","entries","sequence","sequence_timeout") if k in normalized},sort_keys=True,separators=(",",":"))

def report(db,period="week",scope="current",now=None):
    import time
    from assistant_analytics import window
    from assistant_queries import _scope,_exists
    now=time.time() if now is None else now
    start,end=window(period,now)
    metadata,truncated=declared_families(db)
    rows=db.execute("""SELECT s.id,s.definition,s.hypothesis,a.id AS account_id,
        COUNT(p.id) AS closed,COALESCE(SUM(p.realized),0) AS pnl,
        COALESCE(SUM(CASE WHEN p.realized>0 THEN 1 ELSE 0 END),0) AS wins,
        COALESCE(SUM(CASE WHEN p.realized>0 THEN p.realized ELSE 0 END),0) AS gains,
        COALESCE(SUM(CASE WHEN p.realized<0 THEN -p.realized ELSE 0 END),0) AS losses
        FROM strategy_registry s JOIN research_accounts a ON s.id=a.id
        LEFT JOIN research_positions p ON p.account_id=a.id AND p.exit_ts>=? AND p.exit_ts<?
        WHERE """+_scope(scope)+""" GROUP BY s.id,s.definition,s.hypothesis,a.id""",(start,end)).fetchall()
    keys=list(FAMILIES)+["reverse","top5_24_7","pump_swing","ambiguous","unclassified"]
    groups={k:dict(family=k,accounts=0,traded_accounts=0,profitable_accounts=0,closed=0,pnl=0.,wins=0,gains=0.,losses=0.,attribution={}) for k in keys}
    signatures=defaultdict(list)
    for row in rows:
        try:
            spec=json.loads(row["definition"])
            family,source=classify(spec,row["hypothesis"],metadata.get(row["id"],()))
        except (ValueError,TypeError,KeyError,AttributeError):
            spec=None;family,source="unclassified","invalid_definition"
        g=groups[family]
        g["accounts"]+=1
        g["attribution"][source]=g["attribution"].get(source,0)+1
        n=int(row["closed"])
        g["closed"]+=n
        if n:
            g["traded_accounts"]+=1
            g["profitable_accounts"]+=int(row["pnl"]>0)
        for key in ("pnl","gains","losses"):g[key]+=float(row[key])
        g["wins"]+=int(row["wins"])
        if spec is not None:
            try:signatures[entry_signature(spec)].append(row["id"])
            except (ValueError,TypeError,KeyError,AttributeError):pass
    for g in groups.values():
        n=g["closed"]
        g["expectancy"]=g["pnl"]/n if n else None
        g["profit_factor"]=g["gains"]/g["losses"] if g["losses"] else None
        g["win_rate"]=g["wins"]/n if n else None
        g["sample_status"]="no_closes" if not n else "limited" if n<50 else "sample_milestone"
    # Include absent families as research gaps, not as proof of opportunity.
    overlaps=sorted((sorted(ids) for ids in signatures.values() if len(ids)>1),key=lambda x:(-len(x),x[0]))
    return {"period":period,"scope":scope,"start_ts":start,"end_ts":end,"observed_ts":now,
            "accounts_scanned":len(rows),"families":list(groups.values()),
            "empty_families":[k for k in FAMILIES if groups[k]["accounts"]==0],
            "no_close_families":[k for k in FAMILIES if groups[k]["accounts"] and not groups[k]["closed"]],
            "exact_entry_overlap":{"groups":len(overlaps),"accounts":sum(map(len,overlaps)),
                                   "examples":[{"count":len(ids),"ids":ids[:10]} for ids in overlaps[:10]]},
            "generation_history_truncated":truncated,
            "note":"Closed recorded paper P&L, includes retired history; fees already reflected, funding not modelled. Legacy family inference can be ambiguous. Exact entry overlap ignores execution and exit settings; not actual trade correlation. Empty or low-sample families are research gaps, not proven edge."}

def format_report(data):
    lines=["🧬 FAMILY INTELLIGENCE",f"Period: {data['period']} | {data['scope']} accounts | {data['accounts_scanned']} scanned",""]
    for row in data["families"]:
        key=row["family"]
        name=FAMILIES[key][0] if key in FAMILIES else key.replace("_"," ").title()
        pnl=row["pnl"];n=row["closed"]
        evidence=f"{n} closes · P&L ${pnl:+.2f}" if n else "No closed evidence"
        lines.append(f"{name}: {row['accounts']} accounts · {evidence}")
    lines.extend(["",f"Exact entry overlap: {data['exact_entry_overlap']['groups']} groups / {data['exact_entry_overlap']['accounts']} accounts",
                  "Unexplored: "+(", ".join(data["empty_families"]) or "None in this scope"),
                  "No closes: "+(", ".join(data["no_close_families"]) or "None in this scope"),data["note"]])
    if data["generation_history_truncated"]:lines.append("Older generation metadata not fully inspected.")
    return "\n".join(lines)
