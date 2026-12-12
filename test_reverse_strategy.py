import pytest

from factory import reverse_spec, canonical

def test_reverse_preserves_rules_and_swaps_exit_distances():
    rule={"feature":"body_pct","frame":60,"op":">","value":0.01}
    spec={"direction":"long","entries":{"long":[rule]},"stop_pct":0.03,"target_pct":0.06}
    reverse=reverse_spec(spec,"a"*64)
    assert reverse["direction"]=="short"
    assert reverse["entries"]=={"short":[rule]}
    assert reverse["stop_pct"]==spec["target_pct"]
    assert reverse["target_pct"]==spec["stop_pct"]
    assert spec["direction"]=="long"
    assert canonical(reverse)!=canonical(spec)


def setup_strategy(tmp_path, monkeypatch, database_url=None, **config):
    from app import app
    from dynamic import DynamicWorker
    from factory import Factory
    from fastapi.testclient import TestClient

    path = database_url or str(tmp_path / "reverse.db")
    if database_url:
        monkeypatch.setenv("DATABASE_URL", database_url)
    else:
        monkeypatch.delenv("DATABASE_URL", raising=False)
    monkeypatch.setenv("DASHBOARD_TOKEN", "reverse-test")
    monkeypatch.setenv("PAPER_DB", path)
    worker = DynamicWorker(path)
    factory = Factory(path)
    spec = {
        "direction": "long",
        "entries": {"long": [{"feature": "body_pct", "frame": 60, "op": ">", "value": 1}]},
        "stop_pct": .03, "target_pct": .06,
        "execution": config,
    }
    parent = factory.register(spec, "Forward paper experiment")
    factory.db.close()
    worker.activate(parent, spec)
    return TestClient(app, headers={"Authorization": "Bearer reverse-test"}), worker, parent, spec


@pytest.fixture(params=["sqlite", "postgres"])
def reverse_database(request):
    if request.param == "sqlite":
        yield None
        return

    import os
    from urllib.parse import parse_qsl, urlencode, urlsplit, urlunsplit
    from uuid import uuid4

    import psycopg
    from psycopg import sql

    url = os.getenv("RESEARCH_TEST_POSTGRES_URL")
    if not url:
        pytest.skip("Disposable PostgreSQL not configured")
    schema = "reverse_" + uuid4().hex
    parts = urlsplit(url)
    query = urlencode([*parse_qsl(parts.query), ("options", "-csearch_path=" + schema)])
    with psycopg.connect(url, autocommit=True) as db:
        db.execute(sql.SQL("CREATE SCHEMA {}").format(sql.Identifier(schema)))
        try:
            yield urlunsplit(parts._replace(query=query))
        finally:
            db.execute(sql.SQL("DROP SCHEMA {} CASCADE").format(sql.Identifier(schema)))


def test_reverse_http_creation_retry_and_forward_fill(tmp_path, monkeypatch, reverse_database):
    import asyncio
    import httpx
    from app import app
    import time
    from event_worker import should_run_dynamic

    monkeypatch.setenv("RESEARCH_ACTIVE_STRATEGY_LIMIT", "1")
    monkeypatch.setenv("RESEARCH_MAX_ACTIVE_FORWARD", "1")
    monkeypatch.setenv("RESEARCH_ACTIVE_LEADERBOARD_PIN", "5")
    monkeypatch.setenv("RESEARCH_AUTO_RESUME_TOP_LEADERBOARD", "5")
    client, worker, parent, spec = setup_strategy(tmp_path, monkeypatch, database_url=reverse_database, leverage=5)
    ts = time.time()
    assert worker.ledger.open("original", parent, "BITUNIX:ETHUSDT", "long",
                              ts-1, 100, 1, .06, 97, 106, ts+1000, execution=spec["execution"])
    original_position = dict(worker.db.execute("SELECT * FROM research_positions WHERE id='original'").fetchone())
    worker.refresh_catalog()
    assert set(worker.routing_index.specs) == {parent}
    reverse_url = f"/research/strategies/{parent}/reverse"
    async def send_reversals():
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app), base_url="http://test",
            headers={"Authorization": "Bearer reverse-test"},
        ) as api:
            return [r.raise_for_status().json() for r in await asyncio.gather(
                api.post(reverse_url), api.post(reverse_url),
            )]

    results = asyncio.run(send_reversals())
    assert {row["created"] for row in results} == {True, False}
    child = results[0]["id"]
    assert results[1]["id"] == child
    assert results[0]["scanner"]["included"] is None
    assert worker.db.execute("SELECT count(*) FROM research_accounts").fetchone()[0] == 2

    assert client.post(f"/research/strategies/{parent}/pause/resume").json()["paused"] is False
    repeated = client.post(reverse_url).json()
    assert repeated["original_paused"] and not repeated["created"]
    worker.refresh_at = 0
    worker.refresh_catalog()
    assert set(worker.routing_index.specs) == {child}
    assert worker.capacity.state_of(child)[0] == "active_forward_test"
    assert client.get(f"/research/strategies/{parent}/pause").json()["paused"] is True
    assert should_run_dynamic(False, False, True, True, worker.scanner_frames, (60,))

    status_url = f"/research/strategies/{child}/reverse-status"
    assert client.get(status_url).json()["scanner"]["included"] is True
    ts = time.time()
    symbol = "BITUNIX:BTCUSDT"
    worker.observe(symbol, ts, 100, {("_bar_end", 60): ts})
    assert worker.capacity.state_of(child)[0] == "active_forward_test"
    assert worker.evaluation_counts[child[:12]]["missing"] == 1
    worker.refresh_at = 0
    worker.refresh_catalog()
    assert client.get(status_url).json()["scanner"]["outcome"] == "missing_indicators"

    worker.observe(symbol, ts+60, 100, {("_bar_end", 60): ts+60, ("body_pct", 60): 0.5})
    assert not worker.pending(symbol)
    worker.observe(symbol, ts+120, 100, {("_bar_end", 60): ts+120, ("body_pct", 60): 2})
    pending = client.get(status_url).json()["pending"]
    assert [signal["side"] for signal in pending] == ["short"]
    worker.observe(symbol, ts+121, 100, {("_bar_end", 60): ts+120, ("body_pct", 60): 2})

    detail = client.get(f"/research/strategies/{child}").json()
    assert detail["definition"]["execution"] == spec["execution"]
    trade, = detail["open_positions"]
    assert trade["side"] == "short"
    assert trade["stop"] / trade["entry"] == pytest.approx(1.06)
    assert trade["target"] / trade["entry"] == pytest.approx(.97)
    status = client.get(status_url).json()
    assert status["trade_count"] == 1
    assert status["scanner"]["outcome"] == "entry_filled"
    assert status["last_signal"]["side"] == "short"
    assert not status["pending"]
    assert dict(worker.db.execute("SELECT * FROM research_positions WHERE id='original'").fetchone()) == original_position
    worker.db.close()


@pytest.mark.parametrize(("catalogue", "capacity", "reason"), [
    ("1", "10", "catalogue_limit"),
    ("0", "1", "awaiting_capacity"),
])
def test_reverse_waits_for_capacity_without_evicting_unrelated_scanner(tmp_path, monkeypatch, catalogue, capacity, reason):
    monkeypatch.setenv("RESEARCH_ACTIVE_STRATEGY_LIMIT", catalogue)
    monkeypatch.setenv("RESEARCH_MAX_ACTIVE_FORWARD", capacity)
    client, worker, parent, spec = setup_strategy(tmp_path, monkeypatch)
    worker.activate("unrelated", spec)
    worker.refresh_catalog()
    assert set(worker.routing_index.specs) == {"unrelated"}
    child = client.post(f"/research/strategies/{parent}/reverse").json()["id"]
    worker.refresh_at = 0
    worker.refresh_catalog()
    status_url = f"/research/strategies/{child}/reverse-status"
    status = client.get(status_url).json()
    assert status["registered"]
    assert status["capacity_state"] == "awaiting_capacity"
    assert status["scanner"]["reason"] == reason
    assert set(worker.routing_index.specs) == {"unrelated"}

    client.post("/research/strategies/unrelated/pause/pause").raise_for_status()
    worker.refresh_at = 0
    worker.refresh_catalog()
    assert client.get(status_url).json()["scanner"]["included"] is True
    assert set(worker.routing_index.specs) == {child}
    worker.db.close()


def test_reverse_swaps_atr_multipliers_and_preserves_sequence():
    rule = {"feature": "body_pct", "frame": 60, "op": ">", "value": 1}
    setup = {"feature": "rsi", "frame": 300, "op": "<", "value": 30}
    original = {
        "direction": "short", "entries": {"short": [rule]}, "sequence": {"short": [[setup]]},
        "sequence_timeout": 600, "stop_pct": .03, "target_pct": .06,
        "management": {"atr_frame": 900, "atr_stop_multiple": 2, "atr_target_multiple": 4},
    }
    reverse = reverse_spec(original, "b" * 64)
    assert reverse["entries"] == {"long": [rule]}
    assert reverse["sequence"] == {"long": [[setup]]}
    assert reverse["management"] == {"atr_frame":900,"atr_stop_multiple":4,"atr_target_multiple":2}


def test_reverse_borrows_blocked_slot_and_both_positions_remain_monitored(tmp_path, monkeypatch):
    import time

    monkeypatch.setenv("RESEARCH_ACTIVE_STRATEGY_LIMIT", "1")
    monkeypatch.setenv("RESEARCH_MAX_ACTIVE_FORWARD", "1")
    client, worker, parent, spec = setup_strategy(tmp_path, monkeypatch, max_positions=1)
    worker.activate("unrelated", spec)
    ts = time.time()
    assert worker.ledger.open(
        "incumbent", "unrelated", "BITUNIX:ETHUSDT", "long",
        ts-10, 100, 1, .06, 95, 105, ts+1000, execution=spec["execution"],
    )
    worker.refresh_catalog()
    assert worker.scan_sleeping == {"unrelated": "position_limit"}
    child = client.post(f"/research/strategies/{parent}/reverse").raise_for_status().json()["id"]
    worker.refresh_at = 0
    worker.refresh_catalog()
    assert set(worker.catalog) == set(worker.routing_index.specs) == {child}
    assert worker.capacity.state_of("unrelated")[0] == "awaiting_capacity"
    assert client.get(f"/research/strategies/{child}/reverse-status").json()["scanner"]["included"]

    ts = time.time()
    symbol = "BITUNIX:BTCUSDT"
    features = {("_bar_end", 60): ts, ("body_pct", 60): 2}
    worker.observe(symbol, ts, 100, features)
    worker.observe(symbol, ts+1, 100, features)
    trade, = worker.positions(symbol)
    assert trade["side"] == "short"

    worker.observe("BITUNIX:ETHUSDT", ts+2, 94, {}, allow_entries=False)
    assert worker.db.execute("SELECT reason FROM research_positions WHERE id='incumbent'").fetchone()[0] == "stop"
    worker.refresh_catalog()
    assert set(worker.catalog) == set(worker.routing_index.specs) == {"unrelated"}

    # The inverse target is the original 3% stop distance.
    worker.observe(symbol, ts+3, 98, {}, allow_entries=False)
    assert worker.db.execute("SELECT reason FROM research_positions WHERE id=?", (trade["id"],)).fetchone()[0] is None
    worker.observe(symbol, ts+4, 96, {}, allow_entries=False)
    assert worker.db.execute("SELECT reason FROM research_positions WHERE id=?", (trade["id"],)).fetchone()[0] == "target"
    worker.db.close()


def test_reverse_inherits_parent_slot_ahead_of_later_strategy(tmp_path, monkeypatch):
    from factory import Factory

    monkeypatch.setenv("RESEARCH_ACTIVE_STRATEGY_LIMIT", "1")
    client, worker, parent, spec = setup_strategy(tmp_path, monkeypatch)
    factory = Factory(str(tmp_path / "reverse.db"))
    newer = {**spec, "stop_pct": .02}
    unrelated = factory.register(newer, "Later paper experiment")
    factory.db.close()
    worker.activate(unrelated, newer)
    worker.refresh_catalog()
    assert set(worker.routing_index.specs) == {parent}

    child = client.post(f"/research/strategies/{parent}/reverse").raise_for_status().json()["id"]
    worker.refresh_at = 0
    worker.refresh_catalog()
    assert set(worker.catalog) == set(worker.routing_index.specs) == {child}
    worker.db.close()


def test_reverse_leaderboard_ranks_only_reversals_and_shows_scanner(tmp_path, monkeypatch):
    from telegram_bot import format_result

    client, worker, parent, _ = setup_strategy(tmp_path, monkeypatch)
    child = client.post(f"/research/strategies/{parent}/reverse").raise_for_status().json()["id"]
    worker.refresh_catalog()
    all_rows = client.get("/research/leaderboard").raise_for_status().json()["strategies"]
    assert {row["id"] for row in all_rows} == {parent, child}
    reverse = client.get("/research/leaderboard?reverse_only=true").raise_for_status().json()
    row, = reverse["strategies"]
    assert (row["id"], row["reverse_of"], row["rank"], row["scanner_reason"]) == (
        child, parent, 1, "scanning",
    )
    message = format_result("/reverseleaderboard", reverse)
    assert "#1 | Reverse" in message
    assert "Closed: 0 · Open: 0 · Scanning" in message
    worker.db.close()


def test_reverse_does_not_return_non_reverse_child(tmp_path, monkeypatch):
    from factory import Factory
    client, worker, parent, spec = setup_strategy(tmp_path, monkeypatch)
    factory = Factory(str(tmp_path / "reverse.db"))
    ordinary = factory.register({**spec, "stop_pct": .02}, "Ordinary child", parent_id=parent)
    factory.db.close()
    worker.ledger.account(ordinary)
    child = client.post(f"/research/strategies/{parent}/reverse").raise_for_status().json()
    assert child["created"] and child["id"] != ordinary
    worker.db.close()


def test_both_direction_signals_use_exact_same_indicator_values():
    from dynamic import direction,compiled_direction,compile_entries
    long=[{"feature":"ema_distance","frame":60,"op":">","value":0},{"feature":"fib_retracement","frame":60,"op":"<=","value":.382}]
    short=[{"feature":"rsi","frame":300,"op":">=","value":70}]
    original={"direction":"both","entries":{"long":long,"short":short},"stop_pct":.02,"target_pct":.05}
    rev=reverse_spec(original,"c"*64)
    assert rev["entries"]=={"short":long,"long":short}
    for values,wanted,opposite in [
        ({("ema_distance",60):1,("fib_retracement",60):.3,("rsi",300):50},"long","short"),
        ({("ema_distance",60):-1,("fib_retracement",60):.7,("rsi",300):75},"short","long"),
        ({("ema_distance",60):-1,("fib_retracement",60):.7,("rsi",300):50},None,None),
        ({("ema_distance",60):1,("fib_retracement",60):.3,("rsi",300):75},None,None),
    ]:
        assert direction(original,values)==wanted
        assert compiled_direction(compile_entries(rev),values)==opposite
    assert rev["stop_pct"]==.05 and rev["target_pct"]==.02

@pytest.mark.parametrize("management",[{"trail_pct":.01},{"breakeven_trigger_pct":.02}])
def test_reverse_rejects_unsupported_exact_dynamic_exit( management):
    spec={"direction":"long","entries":{"long":[{"feature":"rsi","frame":60,"op":"<","value":30}]},"stop_pct":.03,"target_pct":.06,"management":management}
    with pytest.raises(ValueError,match="Exact reversal"):
        reverse_spec(spec,"a"*64)


def test_legacy_reversal_is_detected_not_rewritten(tmp_path,monkeypatch):
    import json
    from factory import Factory
    from assistant_queries import read_project
    client,worker,parent,spec=setup_strategy(tmp_path,monkeypatch)
    legacy={**spec,"direction":"short","entries":{"short":spec["entries"]["long"]},"reverse_of":parent}
    f=Factory(str(tmp_path/"reverse.db"))
    child=f.register(legacy,"Legacy reversal",parent_id=parent)
    f.db.close()
    worker.activate(child,legacy)
    before=worker.db.execute("SELECT definition FROM strategy_registry WHERE id=?",(child,)).fetchone()[0]
    report=read_project(worker.db,"owner",{"operation":"reversals","strategy_id":child})
    assert report["rows"][0]["contract"]["status"]=="legacy_mismatch"
    assert report["rows"][0]["contract"]["different_fields"]==["stop_pct","target_pct"]
    response=client.post(f"/research/strategies/{parent}/reverse")
    assert response.status_code==409
    assert worker.db.execute("SELECT definition FROM strategy_registry WHERE id=?",(child,)).fetchone()[0]==before
    assert worker.db.execute("SELECT count(*) FROM research_accounts").fetchone()[0]==2
    worker.db.close()


def test_owner_migration_archives_old_and_preserves_trades(tmp_path,monkeypatch,reverse_database):
    import json,time
    from factory import Factory,reverse_spec,canonical
    from reverse_migration import migrate,ARCHIVE_REASON
    client,worker,parent,spec=setup_strategy(tmp_path,monkeypatch,database_url=reverse_database)
    path=reverse_database or str(tmp_path/"reverse.db")
    legacy={**spec,"direction":"short","entries":{"short":spec["entries"]["long"]},"reverse_of":parent}
    f=Factory(path)
    child=f.register(legacy,"Legacy inverse",parent_id=parent)
    f.db.close()
    worker.activate(child,legacy)
    ts=time.time()
    assert worker.ledger.open("old-position",child,"BITUNIX:BTCUSDT","short",ts-1,100,1,.06,103,94,ts+1000,execution=spec["execution"])
    db=worker.db
    db.execute("INSERT INTO research_paused VALUES(?) ON CONFLICT DO NOTHING",(parent,))
    db.commit()
    old_account=dict(db.execute("SELECT * FROM research_accounts WHERE id=?",(child,)).fetchone())
    old_trade=dict(db.execute("SELECT * FROM research_positions WHERE id='old-position'").fetchone())
    report=migrate(db,ts)
    assert report["examined"]==1 and report["replaced"]==1 and report["replacement_active"]==1
    assert report==migrate(db,ts+1)
    item=db.execute("SELECT * FROM reverse_migration_items WHERE old_id=?",(child,)).fetchone()
    new=item["replacement_id"]
    assert new!=child
    assert db.execute("SELECT reason FROM research_retired WHERE id=?",(child,)).fetchone()[0]==ARCHIVE_REASON
    assert not db.execute("SELECT 1 FROM dynamic_active WHERE id=?",(child,)).fetchone()
    assert db.execute("SELECT definition FROM dynamic_active WHERE id=?",(new,)).fetchone()[0]==canonical(reverse_spec(spec,parent))
    assert dict(db.execute("SELECT * FROM research_accounts WHERE id=?",(child,)).fetchone())==old_account
    assert dict(db.execute("SELECT * FROM research_positions WHERE id='old-position'").fetchone())==old_trade
    assert db.execute("SELECT balance FROM research_accounts WHERE id=?",(new,)).fetchone()[0]==1000
    assert client.post(f"/research/strategies/{parent}/reverse").raise_for_status().json()["id"]==new
    assert db.execute("SELECT count(*) FROM research_accounts").fetchone()[0]==3
    worker.db.close()
