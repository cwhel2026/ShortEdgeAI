from live_exchange_sign import auth_headers, query_string, sign


def test_get_query_signing_matches_readonly():
    params = {"marginCoin": "USDT"}
    assert query_string(params) == "marginCoinUSDT"
    nonce, ts, key, secret = "abc", "123", "key1", "sec1"
    assert sign(key, secret, query_params=params, nonce=nonce, timestamp=ts) == auth_headers(
        key, secret, query_params=params, nonce=nonce, timestamp=ts
    )["sign"]