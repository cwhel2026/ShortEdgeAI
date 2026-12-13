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

async def entry_health_loop(bus,venue,watchdog):
    while True:
        await asyncio.sleep(15)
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
