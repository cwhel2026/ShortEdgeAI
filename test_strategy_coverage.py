import json
from storage import connect
from research_indicator_store import save_frame
from strategy_coverage import load_coverage, IndicatorCoverage
from assistant_queries import read_project

def test_joint_coverage_does_not_combine_different_symbols_or_venues(tmp_path):
    db=connect(str(tmp_path/"coverage.db"))
    try:
        now=601
        save_frame(db,"BITUNIX:AAAUSDT",60,600,{("_bar_end",60):600,("rsi",60):40},now)
        save_frame(db,"BITUNIX:BBBUSDT",300,600,{("_bar_end",300):600,("volume_ratio",300):2},now)
        save_frame(db,"BINANCE:AAAUSDT",300,600,{("_bar_end",300):600,("volume_ratio",300):2},now)
        save_frame(db,"BITUNIX:CCCUSDT",60,540,{("_bar_end",60):540,("rsi",60):50},now)
        spec={"entries":{"long":[{"feature":"rsi","frame":60}]},"sequence":{"long":[[{"feature":"volume_ratio","frame":300}]]}}
        coverage=load_coverage(db,now)
        assert coverage.summary()["venues"]["BITUNIX"]["fresh_features"]["60"]=={"rsi":1}
        assert coverage.candidate(spec)["venues"]["BITUNIX"]["jointly_ready"]==0
        save_frame(db,"BITUNIX:AAAUSDT",300,600,{("_bar_end",300):600,("volume_ratio",300):2},now)
        assert load_coverage(db,now).candidate(spec)["venues"]["BITUNIX"]["jointly_ready"]==1
        spec["management"]={"atr_frame":300}
        assert load_coverage(db,now).candidate(spec)["venues"]["BITUNIX"]["jointly_ready"]==0
    finally:db.close()

def test_stale_future_invalid_and_duplicate_snapshots_do_not_count():
    def row(symbol,end,payload):
        return {"symbol":symbol,"frame":60,"bar_end":end,"payload":json.dumps(payload)}
    feature={"feature":"rsi","frame":60,"value":40}
    rows=[row("STALE",540,[feature]),row("FUTURE",660,[feature]),
          row("INVALID",600,[dict(feature,value=float("nan"))]),
          row("DUPLICATE",600,[feature,feature]),
          row("MISMATCH",600,[feature,{"feature":"_bar_end","frame":60,"value":540}]),
          row("GOOD",600,[feature])]
    report=IndicatorCoverage(rows,601,truncated=True).summary()
    assert report["truncated"] and report["invalid_rows"]==3
    assert report["venues"]["BITUNIX"]["observed_symbols"]==6
    assert report["venues"]["BITUNIX"]["fresh_features"]["60"]=={"rsi":1}

def test_missing_table_is_reported_without_creating_it(tmp_path):
    db=connect(str(tmp_path/"empty.db"))
    try:
        report=read_project(db,"owner",{"operation":"indicator_coverage"})
        assert report["available"] is False
        assert report["venues"]=={}
        assert not db.execute("SELECT 1 FROM sqlite_master WHERE name='research_indicator_state'").fetchone()
    finally:db.close()
