"""Public futures feed adapters. Venue-qualified keys prevent cross-venue fills."""
import math
import httpx

def trade(venue,symbol,identifier,ts,price,size,side):
    ts,price,size=map(float,(ts,price,size))
    if not all(math.isfinite(x) and x>0 for x in (ts,price,size)) or side not in ("buy","sell"):
        raise ValueError("Invalid trade")
    return dict(symbol=venue+":"+symbol.replace("_",""),id=str(identifier),ts=ts,price=price,size=size,aggressor=side)

def binance_trade(message):
    x=message.get("data",message)
    if x.get("e")!="aggTrade": return None
    return trade("BINANCE",x["s"],x["a"],x["T"]/1000,x["p"],x["q"],"sell" if x["m"] else "buy")

def mexc_trades(message):
    if message.get("channel")!="push.deal": return []
    rows=message["data"]
    if isinstance(rows,dict): rows=[rows]
    return [trade("MEXC",message["symbol"],x.get("id",str(x["t"])+":"+str(x["p"])+":"+str(x["v"])),x["t"]/1000,x["p"],x["v"],{1:"buy",2:"sell"}[x["T"]]) for x in rows]

async def discover(venue):
    async with httpx.AsyncClient(timeout=15) as c:
        if venue=="BINANCE":
            r=await c.get("https://fapi.binance.com/fapi/v1/exchangeInfo")
            r.raise_for_status()
            return sorted(x["symbol"] for x in r.json()["symbols"] if x["contractType"]=="PERPETUAL" and x["quoteAsset"]=="USDT" and x["status"]=="TRADING")
        if venue=="MEXC":
            r=await c.get("https://contract.mexc.com/api/v1/contract/detail")
            r.raise_for_status()
            return sorted(x["symbol"] for x in r.json()["data"] if x["symbol"].endswith("_USDT") and x["state"]==0)
        raise ValueError("Unknown venue")
