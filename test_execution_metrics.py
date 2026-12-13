from collections import deque

from execution_metrics import read_metrics, write_metrics
from event_worker import history_ready, readiness_snapshot, research_tick_active, research_universe
from features import Features


def test_write_and_read_metrics(tmp_path):
    from storage import connect

    db = connect(tmp_path / "m.sqlite")
    try:
        write_metrics(
            db,
            {"queue_depth": 10, "throughput_eps": 200.5, "indicator_readiness": {"BINANCE": {}}},
            now=1000,
        )
        out = read_metrics(db)
        assert out["queue_depth"] == 10
        assert out["collected_at"] == 1000
    finally:
        db.close()


def test_history_ready_requires_contiguous_tail():
    frame = 60
    history = deque([[i, 1, 1, 1, None, 1, 1] for i in range(26)])
    end = 26 * frame  # last completed bucket index is 25
    assert history_ready(history, frame, end)
    history[-1][0] = 50
    assert not history_ready(history, frame, end)


def test_research_universe_includes_open_positions():
    uni = research_universe({"BINANCE:AAA"}, {"BINANCE:BBB"}, "BINANCE")
    assert "BINANCE:AAA" in uni
    assert "BINANCE:BBB" in uni


def test_research_tick_active_respects_eligible_set():
    eligible = {"BINANCE:AAA"}
    research = research_universe(eligible, set(), "BINANCE")
    assert research_tick_active("BINANCE:AAA", "BINANCE", eligible, research)
    assert not research_tick_active("BINANCE:ZZZ", "BINANCE", eligible, research)


def test_readiness_snapshot_percent(tmp_path):
    features = Features()
    for i in range(26):
        features.history["BINANCE:BTCUSDT", 60].append([i, 1, 1, 1, None, 1, 1])
        features.calculate("BINANCE:BTCUSDT", 60, features.history["BINANCE:BTCUSDT", 60])
    snap = readiness_snapshot(features, 26 * 60 + 30)
    frame = snap["BINANCE"]["60"]
    assert frame["series"] == 1
    assert frame["ready"] == 1
    assert frame["pct"] == 100.0

def test_latency_window_bounded_percentiles_and_bad_clock():
    from execution_metrics import LatencyWindow
    window=LatencyWindow(limit=4)
    for sample in (1,2,3,4,5,-1,float("nan")):window.observe("process",sample)
    result=window.snapshot()["process"]
    assert result=={"count":5,"sampled":4,"invalid":2,"p50_ms":3,"p95_ms":5,"p99_ms":5,"max_ms":5}
    window.clear()
    assert window.snapshot()=={}

def test_group_lag_is_not_retained_length():
    from execution_metrics import group_backlog
    class Bus:
        def xinfo_groups(self,stream):return [{"name":"other","lag":999},{"name":"live","lag":2},{"name":"unknown","lag":None}]
    assert group_backlog(Bus(),"stream","live")==2
    assert group_backlog(Bus(),"stream","unknown") is None
    assert group_backlog(Bus(),"stream","missing") is None

def test_shard_metrics_preserve_individual_workers_and_reject_stale():
    from execution_metrics import write_shard_metrics,read_shard_metrics
    class Bus:
        def __init__(self):self.values={}
        def setex(self,k,ttl,v):self.values[k]=v;assert ttl==180
        def mget(self,keys):return [self.values.get(k) for k in keys]
    bus=Bus()
    for i in range(2):
        write_shard_metrics(bus,i,{"worker_shard":{"worker_id":i,"worker_count":2},"throughput_eps":100+i},now=1000)
    result=read_shard_metrics(bus,2,now=1010)
    assert result["complete"] and result["throughput_eps"]==201
    assert read_shard_metrics(bus,3,now=1010)["missing"]==[0,1,2]
    assert read_shard_metrics(bus,2,now=1181)["missing"]==[0,1]


def test_missing_metrics_read_does_not_create_schema(tmp_path):
    from storage import connect
    db=connect(tmp_path/"missing.sqlite")
    try:
        assert read_metrics(db) is None
        assert not db.execute("SELECT name FROM sqlite_master WHERE name='execution_runtime_metrics'").fetchone()
        from execution_metrics import ensure_schema
        ensure_schema(db)
        write_metrics(db,{"throughput_eps":123},now=1000,initialize=False)
        assert read_metrics(db)["throughput_eps"]==123
    finally:db.close()


def test_transport_timing_decomposes_clocks_and_excludes_recovered():
    from execution_metrics import LatencyWindow,transport_timings
    w=LatencyWindow()
    transport_timings(w,{"ts":100,"collector_received_ts":100.2},"100300-0",100.5)
    snap=w.snapshot()
    assert snap["exchange_to_collector"]["p95_ms"]==200
    assert snap["collector_to_redis"]["p95_ms"]==100
    assert snap["redis_to_reader"]["p95_ms"]==200
    transport_timings(w,{"ts":100,"collector_received_ts":100.2,"recovered":"1"},"100300-1",100.5)
    assert w.snapshot()["exchange_to_collector"]["count"]==1


def test_clock_calibration_handles_negative_raw_lag_without_fabricating_latency():
    from execution_metrics import LatencyWindow,redis_clock_calibration,observe_calibrated_reader
    w=LatencyWindow()
    # Local clock is 200ms behind Redis; round trip 20ms.
    c=redis_clock_calibration(99.79,100,99.81)
    import pytest
    assert c["offset_s"]==pytest.approx(-.2)
    observe_calibrated_reader(w,"100000-0",99.85,c)
    snap=w.snapshot()
    assert snap["redis_to_reader_calibrated_estimate"]["p95_ms"]==50
    assert snap["redis_to_reader_calibrated_upper"]["p95_ms"]==61
    observe_calibrated_reader(w,"100010-0",99.815,c)
    assert w.snapshot()["redis_to_reader_calibrated_estimate"]["invalid"]==1
    assert redis_clock_calibration(100,100,101) is None
