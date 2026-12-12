"""Public historical settlement evidence. Not applied to historical paper balances."""
import math
import time
import httpx
URL="https://fapi.bitunix.com/api/v1/futures/market/get_funding_rate_history"

def estimate(position,rows,start,end):
    """Calculate signed cost from observed settlements strictly inside holding interval."""
    if not position["symbol"].startswith("BITUNIX:"):
        return {"status":"unsupported_venue","estimated_funding_usd":None}
    if not math.isfinite(start) or not math.isfinite(end) or end<start:
        raise ValueError("Invalid funding interval")
    sign=1 if position["side"]=="long" else -1
    qty=float(position["qty"])
    settlements={}
    for row in rows:
        ts=float(row["fundingTime"])/1000
        rate=float(row["fundingRate"])
        mark=float(row["markPrice"])
        if not all(math.isfinite(v) for v in (ts,rate,mark)) or mark<=0:
            raise ValueError("Invalid funding evidence")
        if start<ts<end:
            value={"ts":ts,"rate":rate,"mark":mark,"estimated_cost_usd":sign*qty*mark*rate}
            if ts in settlements and settlements[ts]!=value:
                raise ValueError("Conflicting settlement")
            settlements[ts]=value
    result=[settlements[k] for k in sorted(settlements)]
    return {"status":"observed_settlements_only","estimated_funding_usd":sum(r["estimated_cost_usd"] for r in result) if result else None,
            "settlements":result,"coverage_verified":False,"note":"Positive cost is paid; negative is received. Boundary settlements and missing records are not assumed. Estimate is not applied to ledger P&L."}

def fetch(position,now=None,client=None):
    if not position["symbol"].startswith("BITUNIX:"):
        return {"status":"unsupported_venue","estimated_funding_usd":None}
    start=float(position["entry_ts"]); end=float(position["exit_ts"] if position["exit_ts"] is not None else (now if now is not None else time.time()))
    if end<=start: return {"status":"invalid_interval","estimated_funding_usd":None}
    own=client is None
    client=client or httpx.Client(timeout=5)
    try:
        # Documented public endpoint, maximum 200 records. A capped response
        # cannot establish complete history, so report truncation explicitly.
        response=client.get(URL,params={"symbol":position["symbol"].split(":",1)[1],"startTime":int(start*1000),"endTime":int(end*1000),"limit":200})
        response.raise_for_status()
        body=response.json()
        if str(body.get("code"))!="0" or not isinstance(body.get("data"),list):
            raise ValueError("Invalid funding response")
        result=estimate(position,body["data"],start,end)
        result["possibly_truncated"]=len(body["data"])>=200
        result["observed_count"]=len(body["data"])
        return result
    except (httpx.HTTPError,ValueError,TypeError,KeyError,OverflowError):
        return {"status":"unavailable","estimated_funding_usd":None,"coverage_verified":False}
    finally:
        if own: client.close()
