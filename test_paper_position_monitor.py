import pytest

from paper_position_monitor import (PositionObserver,trigger,stream_gap,enqueue_tick,
                                    STREAM,MIRROR_ERRORS,mirror_enabled)


def position(side="long",symbol="BITUNIX:BTCUSDT",**kw):
    return {"id":"p","symbol":symbol,"side":side,"entry":100.0,"entry_ts":100.0,
            "stop":95.0 if side=="long" else 105.0,
            "target":110.0 if side=="long" else 90.0,
            "expires":200.0,"risk_leverage":None,**kw}


def tick(ts,price,id="1",symbol="BITUNIX:BTCUSDT"):
    return {"ts":str(ts),"price":str(price),"id":id,"symbol":symbol}


@pytest.mark.parametrize("side,price,expected",[
    ("long",95,("stop",95)),("long",110,("target",110)),
    ("short",105,("stop",105)),("short",90,("target",90)),
    ("long",100,None),("short",100,None)])
def test_exact_trigger_side_and_level(side,price,expected):
    assert trigger(position(side),101,price)==expected


def test_exit_never_uses_pre_entry_or_nonfinite_prices():
    p=position()
    assert trigger(p,100,80) is None
    assert trigger(p,101,float("nan")) is None
    assert trigger(p,200,100)==("expiry",100)
    assert trigger(p,201,95)==("stop",95)


def test_shadow_keeps_first_observation_and_never_crosses_venues():
    obs=PositionObserver()
    obs.replace_positions([position()],101)
    assert not obs.observe(tick(100.5,94),102)
    assert not obs.observe(tick(102,94,symbol="BINANCE:BTCUSDT"),103)
    assert not obs.observe(tick(104,94),103)
    candidates=obs.observe(tick(103,94),103.01)
    assert len(candidates)==1 and candidates[0]["reason"]=="stop"
    assert not obs.observe(tick(104,112,"2"),104.01)
    gone=obs.replace_positions([],105)
    obs.defer_reconciliation([{"id":"p","exit_ts":103,"reason":"stop"}],gone,105)
    assert obs.drain_reconciliation(106)==[]
    assert obs.drain_reconciliation(107)[0]["status"]=="same_observation"
    assert not obs.positions and not obs.candidates


def test_shadow_drains_delayed_exit_tick_without_using_post_exit_prices():
    obs=PositionObserver()
    obs.replace_positions([position()],101)
    gone=obs.replace_positions([],103)
    obs.defer_reconciliation([{"id":"p","exit_ts":102,"reason":"stop"}],gone,103)
    assert obs.observe(tick(102,94),103.1)[0]["reason"]=="stop"
    assert not obs.observe(tick(103.2,112,"2"),103.3)
    assert obs.drain_reconciliation(105)[0]["status"]=="same_observation"


def test_shadow_never_fabricates_missing_trigger_or_coverage():
    obs=PositionObserver()
    obs.replace_positions([position()],101)
    gone=obs.replace_positions([],102)
    obs.defer_reconciliation([{"id":"p","exit_ts":101.5,"reason":"target"}],gone,102)
    assert obs.observe(tick(102.1,112),102.2)==[]
    assert obs.drain_reconciliation(104)[0]["status"]=="no_shadow_trigger"


def test_binance_gap_and_duplicate_visible():
    obs=PositionObserver()
    s="BINANCE:BTCUSDT"
    obs.replace_positions([position(symbol=s)],101)
    obs.observe(tick(102,100,"5",s),102.1)
    obs.observe(tick(102.1,100,"5",s),102.2)
    obs.observe(tick(103,100,"8",s),103.1)
    assert obs.counts["duplicate_or_old_id"]==1
    assert obs.counts["binance_sequence_gaps"]==1


def test_retention_gap_and_optional_mirror(monkeypatch):
    class Pipe:
        def xadd(self,*args):return ("primary",args)
        def eval(self,*args):return ("mirrored",args)
    monkeypatch.delenv("PAPER_POSITION_SHADOW_MIRROR",raising=False)
    assert not mirror_enabled()
    assert enqueue_tick(Pipe(),"live",tick(101,100))[0]=="primary"
    monkeypatch.setenv("PAPER_POSITION_SHADOW_MIRROR","true")
    assert mirror_enabled()
    mode,args=enqueue_tick(Pipe(),"live",tick(101,100),True)
    assert mode=="mirrored" and args[1:5]==(3,"live",STREAM,MIRROR_ERRORS)
    assert stream_gap("100-0","101-0")
    assert not stream_gap("101-0","100-0")
    assert not stream_gap("0-0","101-0")


def test_reconciliation_checks_actual_tick_identity_and_price():
    import json
    obs=PositionObserver()
    obs.replace_positions([position()],101)
    obs.observe(tick(102,94,"event-a"),102.1)
    gone=obs.replace_positions([],103)
    record={"id":"p","exit_ts":102,"reason":"stop","source_symbol":"BITUNIX:BTCUSDT",
            "observed_ts":102,"observed_price":94,"origin":json.dumps({"local_event_id":"event-a"})}
    obs.defer_reconciliation([record],gone,103)
    result=obs.drain_reconciliation(105)[0]
    assert result["status"]=="same_observation" and result["evidence_status"]=="exact_tick_match"
    obs=PositionObserver()
    obs.replace_positions([position()],101)
    obs.observe(tick(102,94,"event-a"),102.1)
    gone=obs.replace_positions([],103)
    obs.defer_reconciliation([{**record,"observed_price":93}],gone,103)
    assert obs.drain_reconciliation(105)[0]["evidence_status"]=="evidence_mismatch"


def test_matched_tick_comparison_only_times_exact_evidence():
    from paper_position_monitor import comparison_record
    result={"id":"p","evidence_status":"exact_tick_match",
            "candidate":{"ts":100.,"observed_at":100.2},"ledger_recorded_at":101.}
    record=comparison_record(result,102.)
    assert record["timings_ms"]=={"exchange_to_shadow":200.,"exchange_to_ledger_record":1000.,"shadow_lead":800.}
    assert "timings_ms" not in comparison_record({**result,"evidence_status":"evidence_mismatch"},102.)
    assert "timings_ms" not in comparison_record({**result,"ledger_recorded_at":99.},102.)

def test_retained_comparison_summary_preserves_distinct_evidence_classes():
    import json
    from paper_position_monitor import comparison_summary
    class Bus:
        def zrange(self,*args):return ["a","b","c"]
        def hmget(self,*args):return [json.dumps({"evidence_status":"exact_tick_match","timings_ms":
             {"exchange_to_shadow":200,"exchange_to_ledger_record":500,"shadow_lead":300}}),
             json.dumps({"evidence_status":"evidence_mismatch"}),None]
    result=comparison_summary(Bus())
    assert result["retained_comparisons"]==2 and result["missing_records"]==1
    assert result["timed_matches"]==1 and result["shadow_earlier"]==1
    assert result["evidence_counts"]=={"exact_tick_match":1,"evidence_mismatch":1}


def test_watermark_comparison_uses_primary_identity_not_shadow_cursor():
    from paper_position_monitor import record_linked_watermark,compare_watermark
    stream="shortedge:trades:live"
    marks={}
    assert not record_linked_watermark(marks,{"primary_stream":stream,"primary_event_id":"broken"})
    assert not record_linked_watermark(marks,{"id":"1"})
    assert record_linked_watermark(marks,{"primary_stream":stream,"primary_event_id":"100-10"})
    assert not record_linked_watermark(marks,{"primary_stream":stream,"primary_event_id":"100-9"})
    assert compare_watermark({"stream":stream,"event_id":"100-9","ts":101},marks,102)["status"]=="observed_ahead"
    assert compare_watermark({"stream":stream,"event_id":"100-10","ts":101},marks,102)["status"]=="same_event"
    assert compare_watermark({"stream":stream,"event_id":"101-0","ts":101},marks,102)["status"]=="observed_behind"
    assert compare_watermark({"stream":stream,"event_id":"101-0","ts":101},marks,200)["status"]=="stale_research"
    assert compare_watermark({"stream":stream+":p1","event_id":"100-10","ts":101},marks,102)["status"]=="unlinked_stream"


@pytest.mark.parametrize("native,fill,expected",[(False,94*.9995,"matched"),(False,93.,"mismatch"),(True,93.,"outside_base_tick_model")])
def test_shadow_base_fill_comparison_is_scoped_to_exact_tick(native,fill,expected):
    import json
    obs=PositionObserver()
    obs.replace_positions([position()],101)
    obs.observe(tick(102,94,"event-a"),102.1)
    gone=obs.replace_positions([],103)
    record={"id":"p","exit_ts":102,"reason":"stop","source_symbol":"BITUNIX:BTCUSDT",
            "observed_ts":102,"observed_price":94,"exit_price":fill,
            "origin":json.dumps({"local_event_id":"event-a","native_policy":native})}
    obs.defer_reconciliation([record],gone,103)
    result=obs.drain_reconciliation(105)[0]
    assert result["evidence_status"]=="exact_tick_match"
    assert result["base_fill_status"]==expected


def test_shadow_trailing_protection_does_not_inherit_later_ledger_stop():
    p=position(management={"trail_pct":.05},qty=1.,entry_fee=.06)
    obs=PositionObserver()
    obs.replace_positions([p],101)
    assert not obs.observe(tick(102,108),102.1)
    assert obs.protection["p"]["stop"]==pytest.approx(102.6)
    obs.replace_positions([{**p,"stop":104}],103)
    assert not obs.protection_snapshot["p"]["matches"]
    assert not obs.observe(tick(104,103,"2"),104.1)
    result=obs.observe(tick(105,102,"3"),105.1)[0]
    assert result["reason"]=="stop"
    assert result["trigger"]==pytest.approx(102.6)
    assert result["shadow_stop_updates"]==1

def test_shadow_refuses_comparison_after_management_definition_changes():
    p=position(management={"trail_pct":.05},qty=1.,entry_fee=.06)
    obs=PositionObserver()
    obs.replace_positions([p],101)
    obs.replace_positions([{**p,"management":{"trail_pct":.02}}],102)
    assert obs.protection_snapshot["p"]["state_changed"]
    assert not obs.observe(tick(103,90),103.1)

def test_recovered_latency_reported_separately_from_current_ticks():
    obs=PositionObserver()
    obs.replace_positions([position()],101)
    obs.observe({**tick(102,100),"recovered":"1"},110)
    obs.observe(tick(110,100,"2"),110.1)
    snap=obs.latency.snapshot()
    assert snap["recovered_exchange_to_shadow_ms"]["p95_ms"]==8000
    assert snap["fresh_exchange_to_shadow_ms"]["p95_ms"]==100
