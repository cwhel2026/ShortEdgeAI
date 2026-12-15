import json
import pytest
from factory import Factory
from strategy_family_intelligence import classify,entry_signature,report
from assistant_queries import read_project

def rule(feature,value,op=">",frame=300):
    return dict(feature=feature,value=value,op=op,frame=frame)

def candidate(target=.04):
    return {"direction":"long","entries":{"long":[rule("breakout_pct",.2),rule("volume_ratio",1.5)]},"stop_pct":.02,"target_pct":target}

def test_family_classification_preserves_uncertainty_and_cohorts():
    spec=candidate()
    assert classify(spec)==("breakout","inferred_rule_contract")
    assert classify(spec,declared={"momentum"})==("momentum","recorded_generation")
    assert classify(spec,declared={"momentum","breakout"})==("ambiguous","conflicting_generation")
    assert classify(spec,"24/7 top-5 clone of abc")[0]=="top5_24_7"
    assert classify(dict(spec,reverse_of="a"*64))[0]=="reverse"
    assert classify(dict(spec,execution={"market":"pump_swings"}))[0]=="pump_swing"
    assert classify(dict(spec,entries={"long":[rule("rsi",40)]}))[0]=="unclassified"

def test_entry_overlap_ignores_exit_and_rule_order_but_not_direction():
    a=candidate();b=candidate(.06)
    b["entries"]["long"].reverse()
    assert entry_signature(a)==entry_signature(b)
    c=dict(a,direction="short",entries={"short":a["entries"]["long"]})
    assert entry_signature(a)!=entry_signature(c)

def test_family_report_uses_all_matching_closes_not_balances(tmp_path):
    f=Factory(str(tmp_path/"family.db"))
    try:
        a=f.register(candidate(),"First hypothesis")
        b=f.register(candidate(.06),"Second hypothesis")
        c=f.register(candidate(.07),"Legacy hypothesis")
        f.db.executescript("""
          CREATE TABLE research_accounts(id TEXT PRIMARY KEY, initial_balance REAL,balance REAL);
          CREATE TABLE research_positions(id TEXT PRIMARY KEY,account_id TEXT,exit_ts REAL,realized REAL);
          CREATE TABLE architect_runs(day TEXT PRIMARY KEY,status TEXT,detail TEXT);
        """)
        f.db.executemany("INSERT INTO research_accounts VALUES(?,?,?)",[(a,1000,9999),(b,1000,1),(c,10000,30000)])
        f.db.executemany("INSERT INTO research_positions VALUES(?,?,?,?)",[("p1",a,900,30),("p2",a,901,-10),("p3",c,902,500),("future",a,2000,700),("open",a,None,100)])
        f.db.execute("INSERT INTO architect_runs VALUES(?,?,?)",("manual-one","complete",json.dumps({"configuration":{"family":"breakout"},"accepted_ids":[a]})))
        f.db.commit()
        data=report(f.db,"lifetime",now=1000)
        assert data["accounts_scanned"]==2
        row=next(r for r in data["families"] if r["family"]=="breakout")
        assert row["accounts"]==2 and row["traded_accounts"]==1
        assert row["closed"]==2 and row["pnl"]==20 and row["profit_factor"]==3
        assert row["expectancy"]==10 and row["sample_status"]=="limited"
        assert row["attribution"]=={"recorded_generation":1,"inferred_rule_contract":1}
        assert data["exact_entry_overlap"]["accounts"]==2
        assert "compression" in data["empty_families"]
        assert read_project(f.db,"owner",{"operation":"family_intelligence","period":"lifetime"})["accounts_scanned"]==2
    finally:f.db.close()
