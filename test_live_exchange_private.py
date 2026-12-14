import hashlib
import json

import httpx
import pytest

from live_exchange_private import BitunixPrivateWrite, headers_for_test, sign_for_test
from live_exchange_sign import body_string, sign


def _sha(x):
    return hashlib.sha256(x.encode()).hexdigest()


@pytest.fixture
def client(transport):
    return BitunixPrivateWrite("api-key", "api-secret", transport=transport)


@pytest.fixture
def transport():
    return httpx.MockTransport(lambda r: httpx.Response(404))


def test_official_post_signature_example():
    nonce, ts = "123456", "20241120123045"
    key, secret = "yourApiKey", "yourSecretKey"
    body = {"uid": "2899", "arr": [{"id": 1, "name": "maple"}, {"id": 2, "name": "lily"}]}
    expected_body = '{"uid":"2899","arr":[{"id":1,"name":"maple"},{"id":2,"name":"lily"}]}'
    assert body_string(body) == expected_body
    digest = _sha(nonce + ts + key + expected_body)
    assert sign_for_test(key, secret, body=body, nonce=nonce, timestamp=ts) == _sha(digest + secret)


def test_place_order_signing_and_response():
    captured = {}

    def handler(request):
        captured["method"] = request.method
        captured["url"] = str(request.url)
        captured["body"] = request.content.decode()
        captured["headers"] = dict(request.headers)
        h = captured["headers"]
        body = json.loads(captured["body"])
        expected = sign_for_test("k", "s", body=body, nonce=h["nonce"], timestamp=h["timestamp"])
        assert h["sign"] == expected
        assert h["api-key"] == "k"
        return httpx.Response(200, json={"code": 0, "data": {"orderId": "9", "clientId": "c1"}, "msg": "Success"})

    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(handler))
    result = c.place_order(
        {
            "symbol": "BTCUSDT",
            "side": "BUY",
            "tradeSide": "OPEN",
            "orderType": "LIMIT",
            "qty": "0.01",
            "price": "60000",
            "clientId": "c1",
            "effect": "GTC",
        }
    )
    assert captured["method"] == "POST"
    assert captured["url"].endswith("/api/v1/futures/trade/place_order")
    assert '"clientId":"c1"' in captured["body"]
    assert result["outcome"] == "confirmed"
    assert result["data"]["orderId"] == "9"


def test_get_order_get_signature():
    captured = {}

    def handler(request):
        captured["params"] = dict(request.url.params)
        h = request.headers
        expected = sign_for_test(
            "k", "s", params=captured["params"], nonce=h["nonce"], timestamp=h["timestamp"]
        )
        assert h["sign"] == expected
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {"orderId": "1", "clientId": "c1", "status": "NEW", "symbol": "BTCUSDT"},
            },
        )

    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(handler))
    result = c.get_order(client_id="c1")
    assert captured["params"]["clientId"] == "c1"
    assert result["outcome"] == "confirmed"
    assert result["data"]["status"] == "NEW"


def test_cancel_order_ambiguous_on_partial_failure():
    def handler(request):
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {
                    "successList": [{"orderId": "1", "clientId": "a"}],
                    "failureList": [{"orderId": "2", "clientId": "b", "errorCode": "10013"}],
                },
            },
        )

    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(handler))
    result = c.cancel_orders("BTCUSDT", [{"orderId": "1"}, {"orderId": "2"}])
    assert result["outcome"] == "ambiguous"
    assert "cancel_http_success_may_not_reflect_final_state" in result["notes"]


def test_cancel_all_failed_is_rejected():
    def handler(request):
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": {"successList": [], "failureList": [{"orderId": "2", "errorCode": "10013"}]},
            },
        )

    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(handler))
    result = c.cancel_order("BTCUSDT", order_id="2")
    assert result["outcome"] == "rejected"


@pytest.mark.parametrize("status", [429, 503])
def test_read_retries_retryable_http(monkeypatch, status):
    calls = {"n": 0}

    def handler(request):
        calls["n"] += 1
        if calls["n"] < 2:
            return httpx.Response(status, json={"code": status})
        return httpx.Response(200, json={"code": 0, "data": {"orderId": "1", "clientId": "x"}})

    slept = []

    def fake_sleep(sec):
        slept.append(sec)

    monkeypatch.setattr("live_exchange_private.time.sleep", fake_sleep)
    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(handler))
    result = c.get_order(client_id="x")
    assert calls["n"] == 2
    assert slept
    assert result["outcome"] == "confirmed"


def test_exchange_error_code_rejected():
    def handler(request):
        return httpx.Response(200, json={"code": 10007, "msg": "fail", "data": None})

    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(handler))
    assert c.place_order(
        {"symbol": "BTCUSDT", "side": "BUY", "orderType": "MARKET", "qty": "1", "tradeSide": "OPEN"}
    )["outcome"] == "rejected"


def test_place_tpsl_and_position_tpsl():
    paths = []

    def handler(request):
        paths.append(request.url.path)
        return httpx.Response(200, json={"code": 0, "data": {"orderId": "t1"}})

    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(handler))
    assert c.place_tpsl(
        {
            "symbol": "BTCUSDT",
            "positionId": "p1",
            "tpPrice": "61000",
            "slPrice": "59000",
            "tpQty": "0.1",
            "slQty": "0.1",
        }
    )["outcome"] == "confirmed"
    assert c.place_position_tpsl({"symbol": "BTCUSDT", "positionId": "p1", "slPrice": "59000"})["outcome"] == "confirmed"
    assert paths == [
        "/api/v1/futures/tpsl/place_order",
        "/api/v1/futures/tpsl/position/place_order",
    ]


def test_verify_pending_tpsl():
    def handler(request):
        return httpx.Response(
            200,
            json={
                "code": 0,
                "data": [
                    {
                        "id": "tpsl-1",
                        "positionId": "99",
                        "symbol": "BTCUSDT",
                        "tpPrice": "61000",
                        "slPrice": "59000",
                        "tpQty": "0.2",
                        "slQty": "0.2",
                    }
                ],
            },
        )

    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(handler))
    v = c.verify_pending_tpsl(
        symbol="BTCUSDT",
        position_id="99",
        tp_price="61000",
        sl_price="59000",
        tp_qty="0.2",
        sl_qty="0.2",
    )
    assert v["verified"] is True
    assert v["matched"]["tp"] == "tpsl-1"
    assert "rest_pending_only_not_ws_final" in v["notes"]


def test_place_order_validation():
    c = BitunixPrivateWrite("k", "s", transport=httpx.MockTransport(lambda r: httpx.Response(200)))
    with pytest.raises(ValueError):
        c.place_order({"symbol": "X", "side": "BUY", "orderType": "LIMIT", "qty": "1"})
    with pytest.raises(ValueError):
        c.place_order({"symbol": "X", "side": "BUY", "orderType": "MARKET", "qty": "1", "tradeSide": "NOPE"})


def test_headers_for_test_matches_auth():
    body = {"symbol": "BTCUSDT", "qty": "1", "side": "BUY", "orderType": "MARKET"}
    h = headers_for_test("k", "s", body=body, nonce="n", timestamp="t")
    assert h["sign"] == sign("k", "s", body=body, nonce="n", timestamp="t")

@pytest.mark.parametrize("failure", [429,503,"timeout"])
def test_ambiguous_write_is_never_retried(failure):
    calls=[]
    def handler(request):
        calls.append(request)
        if failure=="timeout":
            raise httpx.ReadTimeout("response lost",request=request)
        return httpx.Response(failure,json={"code":failure})
    c=BitunixPrivateWrite("k","s",transport=httpx.MockTransport(handler))
    result=c.place_order({"symbol":"BTCUSDT","side":"BUY","orderType":"MARKET",
                          "qty":"1","tradeSide":"OPEN","clientId":"intent-1"})
    assert len(calls)==1
    assert result["outcome"]=="ambiguous"
