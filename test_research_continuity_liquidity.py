import json
import pytest
from storage import connect
from price_integrity import ensure_schema,record
from research_continuity import Coverage,report
from research_liquidity import normalise,assess

SYMBOL="BINANCE:BTCUSDT"

def test_contiguous_intervals_across_restart_and_gap(tmp_path):
    path=str(tmp_path/"coverage.sqlite");db=connect(path);ensure_schema(db)
    coverage=Coverage(db)
    for i in range(100,104):coverage.observe(SYMBOL,str(i),1000+i)
    coverage.flush();db.close()
    db=connect(path);coverage=Coverage(db)
    coverage.observe(SYMBOL,"104",1104)
    coverage.observe(SYMBOL,"106",1106)
    coverage.observe(SYMBOL,"105",1105) # late repair cannot rewrite consumed coverage
    coverage.observe(SYMBOL,"107",1107)
    coverage.flush()
    for id,a,b in (("continuous",100,104),("gap",100,107),("new",106,107),("missing",99,107)):
        record(db,id,"entry",{"symbol":SYMBOL,"ts":1000+a,"price":100,"exchange_trade_id":str(a)},100)
        record(db,id,"exit",{"symbol":SYMBOL,"ts":1000+b,"price":100,"exchange_trade_id":str(b)},100)
    db.commit()
    assert report(db,{"id":"continuous","symbol":SYMBOL})["status"]=="contiguous_observed_ids"
    assert report(db,{"id":"gap","symbol":SYMBOL})["status"]=="gap_detected"
    assert report(db,{"id":"new","symbol":SYMBOL})["aggregate_count"]==2
    assert report(db,{"id":"missing","symbol":SYMBOL})["status"]=="coverage_incomplete"
    assert report(db,{"id":"gap","symbol":"BITUNIX:BTCUSDT"})["status"]=="unsupported_sequence"
    db.close()

def test_depth_side_and_full_quantity():
    book=normalise(SYMBOL,[[99,1],[98,2]],[[101,1],[102,2]],1000,999.9,"base_asset")
    a=assess(book,SYMBOL,1001,"long","entry",2,101)
    assert a["status"]=="more_adverse_snapshot" and a["depth_vwap"]==101.5
    b=assess(book,SYMBOL,1001,"long","exit",2,98)
    assert b["status"]=="snapshot_price_supported" and b["depth_vwap"]==98.5
    assert assess(book,SYMBOL,1001,"short","entry",4,99)["status"]=="insufficient_displayed_depth"
    assert assess(book,SYMBOL,1001,"short","exit",2,101)["order_side"]=="buy"
    assert assess(book,SYMBOL,1001,"long","entry",2,101,True)["status"]=="limit_queue_unverified"

def test_missing_future_stale_and_wrong_venue_never_supported():
    book=normalise(SYMBOL,[[99,1]],[[101,1]],1000,999.9,"base_asset")
    assert assess(None,SYMBOL,1001,"long","entry",1,101)["status"]=="missing_book"
    assert assess(book,SYMBOL,999.99,"long","entry",1,101)["status"]=="stale_or_future_book"
    assert assess(book,SYMBOL,1004,"long","entry",1,101)["status"]=="stale_or_future_book"
    assert assess(book,"BITUNIX:BTCUSDT",1001,"long","entry",1,101)["status"]=="wrong_venue"
    assert assess({**book,"quantity_unit":"unverified_contract_quantity"},SYMBOL,1001,"long","entry",1,101)["status"]=="quantity_units_unverified"
    with pytest.raises(ValueError):normalise(SYMBOL,[[101,1]],[[100,1]],1000,999.9,"base_asset")

def test_bitunix_units_label_and_recorded_liquidity():
    symbol="BITUNIX:BTCUSDT"
    b=normalise(symbol,[[99,1]],[[101,1]],1000,None,"provisional_base_amount")
    r=assess(b,symbol,1001,"long","entry",1,101)
    assert r["status"]=="snapshot_price_supported" and r["provisional_units"]


def test_quality_requires_both_observations_continuity_and_nonprovisional_depth(tmp_path):
    from research_integrity_audit import ensure,review_closed,summary
    db=connect(str(tmp_path/"quality.sqlite"));ensure_schema(db);ensure(db)
    coverage=Coverage(db)
    for i in range(10,14):coverage.observe(SYMBOL,str(i),1000+i)
    coverage.flush()
    db.execute("CREATE TABLE research_positions(id TEXT PRIMARY KEY,account_id TEXT,symbol TEXT,exit_ts REAL,realized REAL)")
    for id in ("good","missing","bad"):
        db.execute("INSERT INTO research_positions VALUES(?,?,?,?,?)",(id,"a",SYMBOL,1013,10.))
        for leg,n in (("entry",10),("exit",13)):
            liquidity={"status":"snapshot_price_supported","provisional_units":False}
            if id=="missing":liquidity={"status":"missing_book"}
            if id=="bad" and leg=="exit":liquidity={"status":"insufficient_displayed_depth"}
            record(db,id,leg,{"symbol":SYMBOL,"ts":1000+n,"price":100,"exchange_trade_id":str(n),"liquidity":liquidity},100)
            db.execute("INSERT INTO research_fill_audit VALUES(?,?,?,?,?,?)",(id,leg,"matched_observation",1100,1,"{}"))
    db.commit()
    assert review_closed(db,1200)==3
    s=summary(db)
    assert s["quality_counts"]=={"sampled_evidence_supported":1,"incomplete_evidence":1,"review_required":1}
    assert s["sampled_evidence_subset"]=={"closed":1,"pnl":10.}
    assert s["both_observations_matched"]=={"closed":3,"pnl":30.}
    assert db.execute("SELECT SUM(realized) FROM research_positions").fetchone()[0]==30.
    db.close()
