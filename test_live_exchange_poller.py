import httpx
import pytest
from cryptography.fernet import Fernet

from live_accounts import LiveAccounts
from live_exchange_poller import (
    ensure_schema,
    is_fresh,
    load_snapshot,
    normalize_reads,
    poll_all,
    poll_user,
    preflight_state,
)
from live_exchange_readonly import fetch_state
from live_execution_guard import preflight


def _transport(responses):
    paths={
        "/api/v1/futures/account":responses.get("account",{"code":0,"data":{"available":"250","marginCoin":"USDT"}}),
        "/api/v1/futures/position/get_pending_positions":responses.get("positions",{"code":0,"data":[]}),
        "/api/v1/futures/trade/get_pending_orders":responses.get("orders",{"code":0,"data":[]}),
        "/api/v1/futures/tpsl/get_pending_orders":responses.get("tpsl",{"code":0,"data":[]}),
    }
    def handler(request):
        assert request.method=="GET"
        payload=paths.get(request.url.path)
        if payload is None and request.url.path.endswith("/tpsl/get_pending_orders"):
            payload=paths["/api/v1/futures/tpsl/get_pending_orders"]
        assert payload is not None, request.url.path
        return httpx.Response(200,json=payload)
    return httpx.MockTransport(handler)


@pytest.fixture
def store(tmp_path,monkeypatch):
    key=Fernet.generate_key().decode()
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY",key)
    monkeypatch.setattr("live_exchange_readonly.time.time",lambda:100.0)
    s=LiveAccounts(tmp_path/"live.db")
    s.db.execute("INSERT INTO live_users VALUES(?,?)",("user1",1.0))
    token=s.issue("user1","connect")
    s.save(token,"api-key-01","api-secret-01")
    ensure_schema(s.db)
    yield s
    s.close()


def test_fetch_state_and_normalize(store):
    transport=_transport({"positions":{"code":0,"data":[{"holdVol":"1","symbol":"BTCUSDT"}]}})
    reads=fetch_state("api-key-01","api-secret-01",transport=transport)
    state,raw=normalize_reads(reads,pending_unknown=False)
    assert state["available"]=="250"
    assert state["positions"]==1
    assert state["pending_unknown"] is False
    assert raw["orders"]==[]


def test_poll_user_persists_snapshot(store):
    state=poll_user(store,"user1",transport=_transport({"orders":{"code":0,"data":[]}}),now=100.0)
    row=load_snapshot(store.db,"user1")
    assert row["state"]["available"]=="250"
    assert row["polled_at"]==100.0
    assert row["state"]["reconciled"] is True
    assert row["state"]["pending_unknown"] is False
    assert is_fresh(state,100.5)
    assert not is_fresh(state,104)


def test_preflight_rejects_stale_persisted_state(store):
    poll_user(store,"user1",transport=_transport({}),now=50.0,pending_unknown=False)
    state=preflight_state(store.db,"user1",200,global_enabled=True)
    settings=dict(execution_enabled=True,capital=1000,risk_pct=1,daily_loss_pct=3,max_positions=3)
    preview=dict(estimated_loss=5,margin=50)
    state.update(reconciled=True,protection_verified=True,pending_unknown=False)
    with pytest.raises(ValueError,match="Stale"):
        preflight(settings,state,preview,200)


def test_preflight_with_fresh_snapshot(store):
    poll_user(store,"user1",transport=_transport({"orders":{"code":0,"data":[]}}),now=100.0,
              pending_unknown=False,reconciled=True,protection_verified=True)
    state=preflight_state(store.db,"user1",101,global_enabled=True)
    state["reconciled"]=True
    state["protection_verified"]=True
    state["pending_unknown"]=False
    settings=dict(execution_enabled=True,capital=1000,risk_pct=1,daily_loss_pct=3,max_positions=3)
    preview=dict(estimated_loss=5,margin=50)
    assert preflight(settings,state,preview,101) is True


def test_pending_unknown_when_orders_present(store):
    reads=fetch_state("api-key1","api-secre1",transport=_transport({"orders":{"code":0,"data":[{"clientId":"x"}]}}))
    state,_=normalize_reads(reads)
    assert state["pending_unknown"] is True


def test_poll_all_skips_without_credentials(tmp_path,monkeypatch):
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY",Fernet.generate_key().decode())
    s=LiveAccounts(tmp_path/"empty.db")
    ensure_schema(s.db)
    result=poll_all(s,now=1.0)
    assert result=={"polled":0,"owners":0}
    s.close()


def test_poll_flags_orphan_exchange_order(store):
    transport = _transport(
        {
            "orders": {
                "code": 0,
                "data": [{"clientId": "orphan", "orderId": "55", "qty": "1"}],
            }
        }
    )
    state = poll_user(store, "user1", transport=transport, now=100.0)
    assert state["pending_unknown"] is True
    assert state["reconciled"] is False


def test_main_exits_when_disabled(monkeypatch):
    monkeypatch.delenv("LIVE_EXCHANGE_POLLER_ENABLED",raising=False)
    from live_exchange_poller import main

    with pytest.raises(SystemExit):
        main()

@pytest.mark.parametrize("responses",[
    {"positions":{"code":0,"data":{}}},
    {"orders":{"code":0,"data":{"orderList":[],"total":1}}},
    {"orders":{"code":0,"data":{}}},
    {"positions":{"code":0,"data":[{"symbol":"BTCUSDT","qty":"unknown"}]}},
])
def test_incomplete_exchange_snapshot_rejected(store,responses):
    with pytest.raises(ValueError):
        poll_user(store,"user1",transport=_transport(responses),now=100.0)
    assert load_snapshot(store.db,"user1") is None


def test_successful_private_poll_renews_expired_auth(store,monkeypatch):
    poll_user(store,"user1",transport=_transport({}),now=100)
    assert store.status("user1")["exchange_verified"]
    monkeypatch.setattr("live_exchange_readonly.time.time",lambda:1101.0)
    assert not store.status("user1")["exchange_verified"]
    poll_user(store,"user1",transport=_transport({}),now=1101)
    assert store.status("user1")["exchange_verified"]
    assert store.status("user1")["verification_checked_at"]==1101


def test_poller_detects_actual_protection_with_documented_position_fields(store):
    p={"positionId":"123","symbol":"BTCUSDT","qty":"0.5","side":"LONG","avgOpenPrice":"60000"}
    t={"id":"abc","positionId":"123","symbol":"BTCUSDT","tpPrice":"65000","slPrice":"55000",
       "tpQty":"0.5","slQty":"0.5","tpStopType":"LAST_PRICE","slStopType":"MARK_PRICE","slOrderType":"MARKET"}
    responses={"positions":{"code":0,"data":[p]},"tpsl":{"code":0,"data":[t]}}
    assert poll_user(store,"user1",transport=_transport(responses),now=100)["protection_verified"]
    t["slQty"]="0.1"
    assert not poll_user(store,"user1",transport=_transport(responses),now=100)["protection_verified"]
