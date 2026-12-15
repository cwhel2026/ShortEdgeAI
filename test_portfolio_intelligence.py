import sqlite3
import pytest
from portfolio_intelligence import DAY,correlation,report
from assistant_queries import read_project

A="a"*64
B="b"*64
C="c"*64

def database():
    db=sqlite3.connect(":memory:")
    db.row_factory=sqlite3.Row
    db.executescript("""
        CREATE TABLE strategy_registry(id TEXT PRIMARY KEY,created_ts REAL);
        CREATE TABLE research_accounts(id TEXT PRIMARY KEY,initial_balance REAL);
        CREATE TABLE research_positions(id TEXT PRIMARY KEY,account_id TEXT,entry_ts REAL,exit_ts REAL,realized REAL,symbol TEXT,side TEXT);
    """)
    db.executemany("INSERT INTO strategy_registry VALUES(?,?)",[(A,0),(B,0),(C,9*DAY+100)])
    db.executemany("INSERT INTO research_accounts VALUES(?,?)",[(A,1000),(B,2000),(C,1000)])
    return db

def test_correlation_requires_variation_and_evidence():
    assert correlation([1,2,3],[1,2,3]) is None
    assert correlation([1,0,0,0,0,0,0],[1,0,0,0,0,0,0]) is None
    assert correlation([1]*7,[1]*7) is None
    assert correlation([1,2,3,4,5,6,7],[2,4,6,8,10,12,14])==pytest.approx(1)
    assert correlation([1,2,3,4,5,6,7],[-1,-2,-3,-4,-5,-6,-7])==pytest.approx(-1)

def test_portfolio_uses_forward_closes_and_venue_side_entry_buckets():
    db=database()
    try:
        for i in range(1,8):
            ts=i*DAY+601
            db.execute("INSERT INTO research_positions VALUES(?,?,?,?,?,?,?)",(f"a{i}",A,ts,ts+100,i*10,"BITUNIX:BTCUSDT","long"))
            db.execute("INSERT INTO research_positions VALUES(?,?,?,?,?,?,?)",(f"b{i}",B,ts+3,ts+100,i*20,"BITUNIX:BTCUSDT","long"))
        db.executemany("INSERT INTO research_positions VALUES(?,?,?,?,?,?,?)",[
            ("other_venue",B,DAY+601,None,None,"BINANCE:BTCUSDT","long"),
            ("other_side",B,DAY+601,None,None,"BITUNIX:BTCUSDT","short"),
            ("unknown_venue",A,DAY+601,None,None,"BTCUSDT","long"),
            ("duplicate_bucket",A,DAY+605,None,None,"BITUNIX:BTCUSDT","long"),
            ("partial_day",A,10*DAY+10,10*DAY+100,9000,"BITUNIX:BTCUSDT","long")])
        result=report(db,[A[:12],B[:12]],days=10,now=10*DAY+200)
        assert result["complete_common_utc_days"]==10
        assert result["closed_rows"]==14
        pair=result["pairs"][0]
        assert pair["daily_realized_pnl_correlation"]==pytest.approx(1)
        assert pair["shared_entry_buckets"]==7
        assert pair["union_entry_buckets"]==9
        assert pair["entry_bucket_jaccard"]==pytest.approx(7/9)
        assert result["accounts"][0]["entries_without_qualified_symbol_or_side"]==1
        assert report(db,[A,C],days=10,now=10*DAY+200)["status"]=="insufficient_common_history"
        with pytest.raises(ValueError):report(db,[A,A[:12]],days=10,now=10*DAY+200)
    finally:db.close()

def test_read_only_tool_and_limits():
    db=database()
    try:
        result=read_project(db,"owner",{"operation":"portfolio_intelligence","strategy_ids":[A,B],"days":7})
        assert result["operation"]=="portfolio_intelligence"
        assert result["pairs"][0]["daily_realized_pnl_correlation"] is None
        assert result["pairs"][0]["entry_bucket_jaccard"] is None
        with pytest.raises(ValueError):report(db,[A,B],days=31)
    finally:db.close()
