"""Entry-feed liveness is distinct from exit monitoring and trade frequency."""
import asyncio
import logging
import os
import threading
import time

log=logging.getLogger(__name__)

class EntryWatchdog:
    def __init__(self,exit_process=os._exit,clock=time.monotonic):
        self.clock=clock
        self.exit_process=exit_process
        self.deadline=clock()+180
        self.phase="startup"
        self.last_tick=None
        self.stopped=threading.Event()

    def arm(self,phase,seconds):
        self.phase=phase
        self.deadline=self.clock()+seconds

    def published(self):
        if self.phase not in ("subscription_startup","entry_publication"): return False
        self.last_tick=self.clock()
        self.arm("entry_publication",120)
        return True

    def expired(self):
        return self.clock()>self.deadline

    def start(self):
        def run():
            while not self.stopped.wait(2):
                if self.expired():
                    log.critical("ENTRY WATCHDOG FATAL | phase=%s; collector restart required",self.phase)
                    # Collector only. Exit with failure so the service supervisor
                    # can restart even when an executor thread blocks the loop.
                    self.exit_process(1)
                    return
        threading.Thread(target=run,daemon=True,name="entry-feed-watchdog").start()

async def cancel_tasks(tasks,timeout=25):
    tasks=set(tasks)
    if not tasks: return True
    for task in tasks: task.cancel()
    done,pending=await asyncio.wait(tasks,timeout=timeout)
    for task in done:
        if not task.cancelled(): task.exception()
    return not pending


async def teardown_exit_code(bus,timeout=2):
    """A superseded collector must not restart and steal its successor's lease.

    The current owner still fails fast on a stuck teardown. An unknown owner
    status remains a failure so a genuinely dead feed is recoverable.
    """
    try:
        if hasattr(bus,"owns_entry"):
            async with asyncio.timeout(timeout):
                if not await bus.owns_entry():
                    log.warning("SUPERSEDED COLLECTOR RETIRING | teardown timed out; no failure restart")
                    return 0
    except Exception:
        log.warning("COLLECTOR OWNERSHIP UNKNOWN | teardown timed out",exc_info=True)
    return 1


async def claim_after_prepare(bus, prepare):
    """Claim entry ownership only after local startup work is complete.

    Railway may overlap the outgoing and incoming collectors. Claiming before
    database cleanup or exposure discovery needlessly stops the healthy
    incumbent while the replacement still cannot monitor open positions.
    ``prepare`` must be read-only with respect to guarded entry metadata.
    """
    prepared = await prepare()
    await bus.claim()
    return prepared

async def entry_health_loop(bus,venue,watchdog):
    while True:
        await asyncio.sleep(15)
        if hasattr(bus,"owns_entry") and not await bus.owns_entry():
            raise EntryOwnershipLost("Entry collector superseded")
        age=None if watchdog.last_tick is None else watchdog.clock()-watchdog.last_tick
        eligible=await bus.get("shortedge:eligible_symbols")
        ranks=await bus.get("shortedge:market_ranks")
        import json
        count=len(json.loads(eligible)) if eligible else 0
        log.info("ENTRY FEED HEALTH | venue=%s eligible=%d publication_age_s=%s ranks=%s",
                 venue,count,"unknown" if age is None else round(age,2),bool(ranks))
        if age is None or age>75:
            if watchdog.expired() or (age is not None and age>75):
                raise RuntimeError("Primary entry publications stale")
        if not count:
            raise RuntimeError("Primary entry eligibility absent")


# A Railway rolling deployment may temporarily overlap two collector processes.
# Only the latest claimed session may mutate shared entry metadata.
ENTRY_OWNER="shortedge:entry_feed_owner"
ENTRY_KEYS=frozenset(("shortedge:eligible_symbols","shortedge:market_ranks",
    "shortedge:entry_feed_health","shortedge:active_venue","shortedge:native_reference_symbols"))
CLAIM_ENTRY="""
redis.call('SET',KEYS[1],ARGV[1])
redis.call('DEL',KEYS[2],KEYS[3],KEYS[4])
redis.call('SET',KEYS[5],'NONE')
return 1
"""
GUARDED_SET="""
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
if tonumber(ARGV[3])>0 then
    redis.call('SET',KEYS[2],ARGV[2],'EX',ARGV[3])
else
    redis.call('SET',KEYS[2],ARGV[2])
end
return 1
"""
GUARDED_DELETE="""
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
return redis.call('DEL',unpack(KEYS,2))
"""
CLEAR_ENTRY="""
if redis.call('GET',KEYS[1])~=ARGV[1] then return 0 end
redis.call('DEL',KEYS[2],KEYS[3],KEYS[4])
redis.call('SET',KEYS[5],'NONE')
return 1
"""
ENTRY_STATE=(ENTRY_OWNER,"shortedge:eligible_symbols","shortedge:market_ranks",
             "shortedge:entry_feed_health","shortedge:active_venue")

class EntryOwnershipLost(RuntimeError):
    pass

class EntrySessionBus:
    """Guard only entry metadata. Trade streams and exit monitoring unchanged."""
    def __init__(self,bus,token):
        self.bus=bus
        self.token=token

    def __getattr__(self,name):
        return getattr(self.bus,name)

    async def claim(self):
        await self.bus.eval(CLAIM_ENTRY,len(ENTRY_STATE),*ENTRY_STATE,self.token)

    async def owns_entry(self):
        value=await self.bus.get(ENTRY_OWNER)
        if isinstance(value,bytes):value=value.decode()
        return value==self.token

    async def clear_entry(self):
        return await self.bus.eval(CLEAR_ENTRY,len(ENTRY_STATE),*ENTRY_STATE,self.token)

    async def set(self,key,value,*args,**kwargs):
        if key not in ENTRY_KEYS:return await self.bus.set(key,value,*args,**kwargs)
        if args or set(kwargs)-{"ex"}:raise ValueError("Unsupported entry metadata options")
        result=await self.bus.eval(GUARDED_SET,2,ENTRY_OWNER,key,self.token,value,int(kwargs.get("ex") or 0))
        if not result:raise EntryOwnershipLost("Entry metadata ownership superseded")
        return True

    async def delete(self,*keys):
        controlled=[k for k in keys if k in ENTRY_KEYS]
        other=[k for k in keys if k not in ENTRY_KEYS]
        deleted=await self.bus.delete(*other) if other else 0
        if controlled:
            deleted+=await self.bus.eval(GUARDED_DELETE,1+len(controlled),ENTRY_OWNER,*controlled,self.token)
        return deleted
