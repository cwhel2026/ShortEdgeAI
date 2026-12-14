"""Read-only transport. No order placement, cancellation or account changes."""
import secrets
import time
import httpx

from live_exchange_sign import auth_headers

PATHS={"account":"/api/v1/futures/account",
       "positions":"/api/v1/futures/position/get_pending_positions",
       "orders":"/api/v1/futures/trade/get_pending_orders"}

DEFAULT_ACCOUNT_PARAMS={"marginCoin":"USDT"}
STALE_SECONDS=3

def headers(key,secret,params,nonce,ts):
    return auth_headers(key,secret,query_params=params,nonce=nonce,timestamp=ts)

def read(key,secret,resource,params=None,transport=None):
    if resource not in PATHS: raise ValueError("Unsupported read-only resource")
    params=dict(params or {})
    started=time.time()
    try:
        with httpx.Client(timeout=3,follow_redirects=False,trust_env=False,transport=transport) as client:
            response=client.get("https://fapi.bitunix.com"+PATHS[resource],params=params,
                headers=headers(key,secret,params,secrets.token_hex(8),str(int(started*1000))))
            response.raise_for_status()
            payload=response.json()
        if str(payload.get("code"))!="0" or "data" not in payload: raise ValueError()
        if time.time()-started>3: raise ValueError()
    except Exception:
        raise ValueError("Exchange read failed or stale") from None
    return {"data":payload["data"],"observed_ts":started}

def fetch_state(key,secret,*,account_params=None,transport=None):
    """Account, open positions, and pending orders in one observation cycle."""
    params=dict(account_params or DEFAULT_ACCOUNT_PARAMS)
    return {"account":read(key,secret,"account",params,transport=transport),
            "positions":read(key,secret,"positions",{},transport=transport),
            "orders":read(key,secret,"orders",{"limit":100},transport=transport)}
