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
