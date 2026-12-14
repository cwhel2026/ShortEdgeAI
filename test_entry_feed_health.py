import asyncio
from entry_feed_health import EntryWatchdog,cancel_tasks

def test_watchdog_entry_tick_is_required_and_cannot_extend_teardown():
    now=[0]
    w=EntryWatchdog(clock=lambda:now[0],exit_process=lambda code:None)
    w.arm("subscription_startup",180)
    assert w.published()
    assert w.last_tick==0
    now[0]=119
    assert not w.expired()
    now[0]=121
    assert w.expired()
    w.arm("subscription_teardown",45)
    now[0]=150
    assert not w.published()
    now[0]=167
    assert w.expired()

def test_bounded_cleanup_does_not_wait_forever_for_stubborn_task():
    async def scenario():
        started=asyncio.Event()
        release=asyncio.Event()
        async def stubborn():
            started.set()
            try: await asyncio.sleep(100)
            except asyncio.CancelledError: await release.wait()
        t=asyncio.create_task(stubborn())
        await started.wait()
        assert not await cancel_tasks([t],timeout=.01)
        release.set()
        await t
        assert await cancel_tasks([t],timeout=.01)
    asyncio.run(scenario())

def test_cancel_tasks_handles_completed_and_normal_cancellation():
    async def scenario():
        t=asyncio.create_task(asyncio.sleep(100))
        assert await cancel_tasks([t],timeout=1)
        assert t.cancelled()
    asyncio.run(scenario())


def test_replacement_prepares_before_claiming_entry_ownership():
    from entry_feed_health import claim_after_prepare
    async def scenario():
        order=[]
        class Bus:
            async def claim(self):order.append("claim")
        async def prepare():
            order.append("prepare")
            await asyncio.sleep(0)
            order.append("prepared")
            return {"open-position"}
        result=await claim_after_prepare(Bus(),prepare)
        assert result=={"open-position"}
        assert order==["prepare","prepared","claim"]
    asyncio.run(scenario())


def test_outgoing_collector_cannot_clear_or_overwrite_new_session():
    import pytest
    from entry_feed_health import (EntrySessionBus,EntryOwnershipLost,ENTRY_OWNER,
                                  CLAIM_ENTRY,CLEAR_ENTRY,GUARDED_SET,GUARDED_DELETE)
    class Bus:
        def __init__(self):self.values={}
        async def get(self,key):return self.values.get(key)
        async def set(self,key,value,*args,**kwargs):self.values[key]=value;return True
        async def delete(self,*keys):return sum(self.values.pop(k,None) is not None for k in keys)
        async def eval(self,script,n,*args):
            keys=args[:n];argv=args[n:]
            if script==CLAIM_ENTRY:
                self.values[keys[0]]=argv[0]
            elif self.values.get(keys[0])!=argv[0]:return 0
            if script in (CLAIM_ENTRY,CLEAR_ENTRY):
                await self.delete(*keys[1:4])
                self.values[keys[4]]="NONE"
                return 1
            if script==GUARDED_SET:
                self.values[keys[1]]=argv[1]
                return 1
            if script==GUARDED_DELETE:return await self.delete(*keys[1:])
            raise AssertionError("Unexpected script")
    async def check():
        bus=Bus()
        old=EntrySessionBus(bus,"old")
        new=EntrySessionBus(bus,"new")
        key="shortedge:eligible_symbols"
        await old.claim()
        await old.set(key,"old-market",ex=420)
        await new.claim()
        await new.set(key,"new-market",ex=420)
        await new.set("shortedge:active_venue","BINANCE")
        assert not await old.owns_entry() and await new.owns_entry()
        assert not await old.clear_entry()
        assert not await old.delete(key)
        with pytest.raises(EntryOwnershipLost):await old.set(key,"old-market",ex=420)
        assert await bus.get(key)=="new-market"
        assert await bus.get("shortedge:active_venue")=="BINANCE"
        # Independent stream/exit metadata remains unaffected by this guard.
        await old.set("unrelated","ok")
        assert await bus.get("unrelated")=="ok"
        assert await new.clear_entry()
        assert await bus.get(key) is None
    asyncio.run(check())


def test_superseded_teardown_exits_cleanly_without_restart():
    from entry_feed_health import teardown_exit_code
    class Bus:
        def __init__(self,owned):self.owned=owned
        async def owns_entry(self):return self.owned
    async def check():
        assert await teardown_exit_code(Bus(False))==0
        assert await teardown_exit_code(Bus(True))==1
        assert await teardown_exit_code(object())==1
    asyncio.run(check())


def test_teardown_ownership_failure_remains_restartable():
    from entry_feed_health import teardown_exit_code
    class Broken:
        async def owns_entry(self):raise ConnectionError("redis unavailable")
    class Stalled:
        async def owns_entry(self):await asyncio.sleep(60)
    async def check():
        assert await teardown_exit_code(Broken())==1
        assert await teardown_exit_code(Stalled(),timeout=.01)==1
    asyncio.run(check())
