"""Read-only transport. No order placement, cancellation or account changes."""
import hashlib
import secrets
import time
import httpx

PATHS={"account":"/api/v1/futures/account",
       "positions":"/api/v1/futures/position/get_pending_positions",
       "orders":"/api/v1/futures/trade/get_pending_orders"}

def headers(key,secret,params,nonce,ts):
    query="".join(k+str(params[k]) for k in sorted(params))
    digest=lambda x:hashlib.sha256(x.encode()).hexdigest()
    return {"api-key":key,"nonce":nonce,"timestamp":ts,
            "sign":digest(digest(nonce+ts+key+query)+secret),"Content-Type":"application/json"}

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
