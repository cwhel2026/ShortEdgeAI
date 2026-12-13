from market_feed import binance_trade,mexc_trades,valid_candles

def test_binance_side():
    x=binance_trade(dict(e="aggTrade",s="BTCUSDT",a=1,T=120000,p="10",q="2",m=True))
    assert x["symbol"]=="BINANCE:BTCUSDT"
    assert x["aggressor"]=="sell"
    assert x["ts"]==120

def test_mexc_side():
    x=mexc_trades(dict(channel="push.deal",symbol="BTC_USDT",data=[dict(t=120000,p=10,v=2,T=1)]))[0]
    assert x["symbol"]=="MEXC:BTCUSDT"
    assert x["aggressor"]=="buy"

def test_candles():
    assert valid_candles([(0,10,12,9,11,2),(60,13,12,9,11,2),(120,10,12,9,11,2)],60,120)==[(0,10,12,9,11,2)]


import pytest
from market_feed import bitunix_change_pct

@pytest.mark.parametrize("opened,last,expected", [
    ("100", "105", 5),
    ("100", "98", -2),
    ("0.001", "0.002", 100),
    ("100", "100", 0),
])
def test_bitunix_percentage_points(opened,last,expected):
    assert bitunix_change_pct({"open":opened,"lastPrice":last}) == pytest.approx(expected)

@pytest.mark.parametrize("row", [
    {"lastPrice":"100"},
    {"open":"0","lastPrice":"100"},
    {"open":"100","lastPrice":"NaN"},
    {"open":"100","lastPrice":"-1"},
    {"open":"inf","lastPrice":"100"},
])
def test_bitunix_invalid_prices_are_not_zero_gain(row):
    with pytest.raises((KeyError,ValueError)):
        bitunix_change_pct(row)


def test_full_bitunix_radar_tracks_both_directions_and_unknown_coverage():
    from market_feed import bitunix_radar_snapshot
    rows=[{"symbol":"UPUSDT","open":"10","lastPrice":"12"},
          {"symbol":"DOWNUSDT","open":"10","lastPrice":"7"},
          {"symbol":"FLATUSDT","open":"1","lastPrice":"1"},
          {"symbol":"BADUSDT","open":"0","lastPrice":"1"},
          {"symbol":"CLOSEDUSDT","open":"1","lastPrice":"9"},
          {"symbol":"CONFLICTUSDT","open":"1","lastPrice":"2"},
          {"symbol":"CONFLICTUSDT","open":"1","lastPrice":"3"}]
    result=bitunix_radar_snapshot(rows,{"UPUSDT","DOWNUSDT","FLATUSDT","BADUSDT","CONFLICTUSDT"},100)
    assert result["covered"]==3 and result["eligible"]==5
    assert result["missing"]==["BADUSDT","CONFLICTUSDT"]
    assert result["gainers"][0]["symbol"]=="UPUSDT"
    assert result["losers"][0]["symbol"]=="DOWNUSDT"
    assert result["flat"][0]["symbol"]=="FLATUSDT"


def test_radar_admission_is_bounded_balanced_and_fails_closed():
    from market_feed import bitunix_radar_snapshot,radar_admissions
    eligible={"AUSDT","BUSDT","CUSDT","DUSDT","EUSDT"}
    rows=[{"symbol":s,"open":"100","lastPrice":str(p)} for s,p in zip(sorted(eligible),[150,110,100,90,70])]
    radar=bitunix_radar_snapshot(rows,eligible,100)
    baseline={"AUSDT"}
    assert radar_admissions(radar,eligible,baseline,101,0)==baseline
    assert radar_admissions(radar,eligible,baseline,101,2)=={"AUSDT","EUSDT","BUSDT"}
    assert radar_admissions(radar,eligible,baseline,191,2)==baseline
    assert radar_admissions({**radar,"missing":["CUSDT"]},eligible,baseline,101,2)==baseline
    assert radar_admissions(radar,eligible,baseline,99,2)==baseline


def test_stable_exit_subscription_groups_preserve_unaffected_sockets():
    from market_feed import stable_subscription_groups
    old={("A","B"),("C","D")}
    assert stable_subscription_groups(old,{"A","B","C","D","E"})==old|{("E",)}
    assert stable_subscription_groups(old,{"A","C","D"})=={("A",),("C","D")}
    result=stable_subscription_groups({(str(i),) for i in range(12)},set(map(str,range(13))))
    assert len(result)<=4
    assert {s for g in result for s in g}==set(map(str,range(13)))
    assert stable_subscription_groups(old,set())==set()


def test_gap_recovery_is_bounded_and_rejects_partial_pages():
    import asyncio
    from market_feed import recover_binance_gap
    class Response:
        def __init__(self,rows):self.rows=rows
        def raise_for_status(self):pass
        def json(self):return self.rows
    class Client:
        def __init__(self,partial=False):self.calls=[];self.partial=partial
        async def get(self,url,params):
            self.calls.append(params)
            start=params["fromId"];count=params["limit"]
            rows=[{"a":i,"T":100000+i,"p":"10","q":"2","m":False} for i in range(start,start+count)]
            return Response(rows[:-1] if self.partial and len(self.calls)==2 else rows)
    c=Client()
    rows=asyncio.run(recover_binance_gap(c,"BTCUSDT",1,1502))
    assert len(rows)==1500 and [x["limit"] for x in c.calls]==[1000,500]
    assert rows[0]["id"]=="2" and rows[-1]["id"]=="1501"
    assert all(r["recovered"]=="1" for r in rows)
    assert asyncio.run(recover_binance_gap(Client(True),"BTCUSDT",1,1502))==[]
    c=Client()
    assert asyncio.run(recover_binance_gap(c,"BTCUSDT",1,2003))==[] and not c.calls


def test_primary_incremental_supervisor_preserves_unchanged_group(monkeypatch):
    import asyncio
    import market_feed
    async def check():
        universe=["A","B"]
        started=[];stopped=[];memberships=[]
        async def monitor(venue,group,bus,watchdog):
            started.append(tuple(group));memberships.append(group)
            try:await asyncio.Future()
            finally:stopped.append(tuple(group))
        monkeypatch.setattr(market_feed,"monitor_group",monitor)
        task=asyncio.create_task(market_feed.primary_subscription_loop("BINANCE",universe,None,None))
        try:
            await asyncio.sleep(.05)
            universe.append("C")
            await asyncio.sleep(.6)
            assert started==[("A","B")]
            assert memberships[0]==["A","B","C"] and not stopped
            universe[:]=["B","C"]
            await asyncio.sleep(.6)
            assert memberships[0]==["B","C"] and not stopped
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
        assert stopped==[("B","C")]
    asyncio.run(check())


def test_group_publisher_preserves_order_while_receiver_continues():
    import asyncio
    from market_feed import group_publish_loop
    async def check():
        queue=asyncio.Queue(maxsize=10)
        sent=[]
        busy=asyncio.Event()
        release=asyncio.Event()
        async def flush(batch):
            sent.extend(batch)
            if len(sent)==2:
                busy.set()
                await release.wait()
        task=asyncio.create_task(group_publish_loop(queue,flush,batch_size=2,flush_interval=.01))
        for item in (1,2):queue.put_nowait(item)
        await asyncio.wait_for(busy.wait(),1)
        # The independent reader can receive even while Redis publishing waits.
        for item in (3,4,5,None):queue.put_nowait(item)
        assert queue.qsize()==4
        release.set()
        await asyncio.wait_for(task,1)
        assert sent==[1,2,3,4,5]
    asyncio.run(check())

def test_group_publisher_propagates_uncertain_delivery_without_replay():
    import asyncio
    from market_feed import group_publish_loop
    async def check():
        queue=asyncio.Queue()
        queue.put_nowait(1)
        queue.put_nowait(2)
        calls=[]
        async def flush(batch):
            calls.append(batch)
            raise RuntimeError("uncertain delivery")
        with pytest.raises(RuntimeError,match="uncertain delivery"):
            await group_publish_loop(queue,flush,batch_size=2)
        assert calls==[[1,2]]
    asyncio.run(check())


def test_confirmed_cursor_hints_reduce_reads_without_bypassing_gap_checks():
    import asyncio
    from market_feed import PublishCursorCache
    class Bus:
        def __init__(self):self.calls=[];self.values={"A":"10","B":"20"}
        async def mget(self,keys):
            self.calls.append(keys)
            return [self.values[k.rsplit(":",1)[1]] for k in keys]
    async def check():
        bus=Bus();cache=PublishCursorCache(ttl=2.)
        row=lambda symbol,id:{"symbol":symbol,"id":str(id)}
        rows=[row("A",11),row("B",21)]
        assert await cache.cursors(bus,rows,100)=={"A":10,"B":20}
        cache.confirmed(rows,[1,1])
        assert await cache.cursors(bus,[row("A",12)],100.1)=={"A":11}
        assert len(bus.calls)==1
        # Other publisher may have already advanced authoritative Redis state.
        bus.values["A"]="14"
        assert await cache.cursors(bus,[row("A",15)],100.2)=={"A":14}
        assert len(bus.calls)==2
        cache.confirmed([row("A",15)],[0])
        bus.values["A"]="16"
        assert await cache.cursors(bus,[row("A",17)],100.3)=={"A":16}
        assert len(bus.calls)==3
        bus.values["B"]="21"
        assert await cache.cursors(bus,[row("B",22)],103)=={"B":21}
        assert len(bus.calls)==4
    asyncio.run(check())

def test_cursor_cache_never_advances_on_incomplete_acknowledgement():
    import pytest
    from market_feed import PublishCursorCache
    cache=PublishCursorCache()
    cache.values={"A":10}
    with pytest.raises(RuntimeError):
        cache.confirmed([{"symbol":"A","id":"11"}],[])
    assert not cache.values


def test_gap_recovery_budget_charges_pages_not_gap_count():
    import asyncio
    from market_feed import gap_page_cost,reserve_gap_pages,GAP_PAGE_BUDGET,GAP_BUDGET_KEY
    assert [gap_page_cost(100,n) for n in (101,102,1101,1102,2101,2102)]==[0,1,1,2,2,0]
    class Bus:
        def __init__(self):self.calls=[]
        async def eval(self,*args):
            self.calls.append(args)
            return int(len(self.calls)==1)
    async def check():
        bus=Bus()
        assert await reserve_gap_pages(bus,100,102)
        assert not await reserve_gap_pages(bus,100,1102)
        assert not await reserve_gap_pages(bus,100,2102)
        assert not await reserve_gap_pages(bus,100,102,exposed=True)
        assert bus.calls==[(GAP_PAGE_BUDGET,1,GAP_BUDGET_KEY,1,"0"),(GAP_PAGE_BUDGET,1,GAP_BUDGET_KEY,2,"0"),(GAP_PAGE_BUDGET,1,GAP_BUDGET_KEY,1,"1")]
    asyncio.run(check())


def test_binance_live_membership_subscribes_before_unsubscribe_and_checks_ack():
    import asyncio,json
    from market_feed import BinanceMembership
    class WS:
        def __init__(self):self.sent=[]
        async def send(self,data):self.sent.append(json.loads(data))
    async def check():
        ws=WS();m=BinanceMembership(["A","B"])
        await m.sync(ws,["B","C"],100)
        assert ws.sent==[{"method":"SUBSCRIBE","params":["c@aggTrade"],"id":1}]
        await m.sync(ws,["B","C"],101)
        assert len(ws.sent)==1
        assert not m.acknowledge({"id":999,"result":None})
        assert m.acknowledge({"id":1,"result":None})
        assert m.active=={"A","B","C"}
        await m.sync(ws,["B","C"],102)
        assert ws.sent[-1]=={"method":"UNSUBSCRIBE","params":["a@aggTrade"],"id":2}
        assert m.acknowledge({"id":2,"result":None})
        assert m.active=={"B","C"}
        await m.sync(ws,["B","C","D"],103)
        with pytest.raises(RuntimeError,match="rejected"):m.acknowledge({"id":3,"code":2})
        with pytest.raises(RuntimeError,match="timeout"):await m.sync(ws,["B","C","D"],114)
    asyncio.run(check())

def test_membership_slots_keep_existing_markets_in_place():
    from market_feed import membership_slots
    assert membership_slots([["A","B"],["C","D"]],{"B","C","D","E"},2)==[["B","E"],["C","D"]]
    assert membership_slots([["A","B"],["C","D"]],{"B","C","D"},2)==[["B"],["C","D"]]


def test_stale_exit_probe_distinguishes_quiet_market_and_missing_pipeline_events():
    from market_feed import classify_latest_trade
    assert classify_latest_trade(b"100",100,100,100,140)=="quiet_market"
    assert classify_latest_trade(b"100",102,130,100,140)=="exchange_ahead_of_publisher"
    assert classify_latest_trade(b"102",102,130,100,140)=="publisher_ahead_of_ledger"
    assert classify_latest_trade(b"103",102,130,100,140)=="rest_behind_publisher"
    assert classify_latest_trade(None,102,130,None,140)=="cursor_missing"
    assert classify_latest_trade(b"102",102,150,100,140)=="invalid_exchange_time"

def test_exit_only_memberships_update_without_restarting_retained_socket(monkeypatch):
    import asyncio
    import market_feed
    async def check():
        wanted=["A","B"]
        started=[];stopped=[]
        async def monitor(venue,group,bus,watchdog):
            started.append(group)
            try:await asyncio.Future()
            finally:stopped.append(tuple(group))
        monkeypatch.setattr(market_feed,"monitor_group",monitor)
        task=asyncio.create_task(market_feed.primary_subscription_loop("BINANCE",wanted,None,None))
        try:
            await asyncio.sleep(.05)
            wanted[:]=["B","C"]
            await asyncio.sleep(.6)
            assert len(started)==1 and started[0]==["B","C"] and not stopped
        finally:
            task.cancel()
            await asyncio.gather(task,return_exceptions=True)
        assert stopped==[("B","C")]
    asyncio.run(check())
