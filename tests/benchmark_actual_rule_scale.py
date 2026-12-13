"""Synthetic engineering benchmark only: no historical prices, no production DB.

Run: pytest -q -s tests/benchmark_actual_rule_scale.py
Measures actual compiled stateless evaluations plus synthetic paper ledger closes
on a temporary SQLite database; does not establish distributed production capacity.
"""
import json
import time
import statistics
import pytest
from dynamic import compile_entries,compiled_direction
from research_routing import StrategyRoutingIndex
from universal import UniversalLedger

@pytest.mark.parametrize("n",[100,1000,10000])
def test_actual_rule_scale(tmp_path,n):
    catalog={}
    for i in range(n):
        frame=(60,300,900)[i%3]
        side="long" if i%2==0 else "short"
        spec={"direction":side,"entries":{side:[{"feature":"rsi","frame":frame,"op":"<","value":30+i%5},
                                                 {"feature":"volume_ratio","frame":frame,"op":">","value":1.0}]},
              "stop_pct":.02,"target_pct":.04}
        catalog[str(i)]=(spec,(frame,))
    t=time.perf_counter()
    index=StrategyRoutingIndex.from_catalog(catalog)
    compiled={sid:compile_entries(spec) for sid,(spec,_) in catalog.items()}
    build_s=time.perf_counter()-t
    evaluations=0
    matches=0
    latencies=[]
    begin=time.perf_counter()
    for i in range(120):
        frame=(60,300,900)[i%3]
        symbol=f"BINANCE:SYNTH{i%80}USDT"
        features={("rsi",frame):25. if i%2==0 else 80.,("volume_ratio",frame):1.5}
        t=time.perf_counter()
        routed=index.route(symbol,[frame],{})
        for sid in routed:
            matches+=compiled_direction(compiled[sid],features) is not None
            evaluations+=1
        latencies.append((time.perf_counter()-t)*1000)
    elapsed=time.perf_counter()-begin
    assert evaluations==40*n
    assert matches>0 and matches<evaluations
    ledger=UniversalLedger(tmp_path/"synthetic-ledger.sqlite")
    try:
        lat=[]
        for i in range(100):
            sid=f"synthetic-{i}"
            ledger.account(sid)
            assert ledger.open(sid,sid,"BINANCE:SYNTHUSDT","long",100,100,1,.06,95,110,200)
            t=time.perf_counter()
            assert ledger.close(sid,101,110,.06,0,"target")
            lat.append((time.perf_counter()-t)*1000)
        assert ledger.db.execute("SELECT count(*) FROM research_positions WHERE exit_ts IS NOT NULL").fetchone()[0]==100
    finally:ledger.db.close()
    def p95(values):return sorted(values)[max(0,int(.95*len(values)+.999999)-1)]
    print("ACTUAL_RULE_BENCH "+json.dumps({"catalog":n,"build_s":round(build_s,4),
       "evaluations":evaluations,"matches":matches,"eval_per_second":round(evaluations/elapsed,1),
       "route_and_evaluate_p95_ms":round(p95(latencies),3),
       "sqlite_close_p95_ms":round(p95(lat),3),"synthetic_closes":100,
       "scope":"single process stateless rules plus separate disposable SQLite closes; not production throughput"}))
