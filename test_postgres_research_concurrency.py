"""Integration tests against disposable CI PostgreSQL only."""
import os
import uuid
from concurrent.futures import ThreadPoolExecutor
import pytest
from universal import UniversalLedger

URL = os.getenv("RESEARCH_TEST_POSTGRES_URL")
pytestmark = pytest.mark.skipif(not URL, reason="Disposable PostgreSQL not configured")

@pytest.mark.parametrize("daily,positions,expected", [(2,10,2),(10,3,3)])
def test_parallel_account_limits(daily,positions,expected):
    account = "ci-"+uuid.uuid4().hex
    setup = UniversalLedger(URL)
    setup.account(account)
    setup.db.close()
    def attempt(i):
        ledger = UniversalLedger(URL)
        try:
            return ledger.open(account+str(i),account,"BITUNIX:CI"+str(i),"long",
                1700000000+i,100,1,.06,95,110,1700001000,
                {"daily_max":daily,"max_positions":positions})
        finally:
            ledger.db.close()
    with ThreadPoolExecutor(max_workers=8) as pool:
        results=list(pool.map(attempt,range(16)))
    verify=UniversalLedger(URL)
    try:
        assert sum(results)==expected
        rows=verify.db.execute("SELECT entry_fee FROM research_positions WHERE account_id=?",(account,)).fetchall()
        assert len(rows)==expected
        balance=verify.db.execute("SELECT balance FROM research_accounts WHERE id=?",(account,)).fetchone()[0]
        assert balance==pytest.approx(1000-sum(row[0] for row in rows))
    finally:
        verify.db.close()


def test_single_and_sharded_topologies_cannot_overlap():
    from storage import connect
    from research_partition import WorkerShardConfig,acquire_topology_lock
    single=WorkerShardConfig("single",0,1)
    shard0=WorkerShardConfig("shard",0,2)
    shard1=WorkerShardConfig("shard",1,2)
    a,b,c=connect(URL),connect(URL),connect(URL)
    try:
        assert acquire_topology_lock(a,single)
        assert not acquire_topology_lock(b,shard0)
        a.close()
        assert acquire_topology_lock(b,shard0)
        assert acquire_topology_lock(c,shard1)
        a=connect(URL)
        assert not acquire_topology_lock(a,single)
    finally:
        a.close();b.close();c.close()


def test_parallel_close_once_and_atomic_rollback(monkeypatch):
    import research_evolution
    account="ci-close-"+uuid.uuid4().hex
    ledger=UniversalLedger(URL)
    ledger.account(account)
    trade_id=account+"-p"
    assert ledger.open(trade_id,account,"BINANCE:CLOSEUSDT","long",100,100,1,.06,95,110,200)
    before=ledger.db.execute("SELECT balance FROM research_accounts WHERE id=?",(account,)).fetchone()[0]
    evidence={"symbol":"BINANCE:CLOSEUSDT","ts":150.,"price":110.,"exchange_trade_id":"123"}
    def fail(*args,**kwargs):raise RuntimeError("injected rollback")
    with monkeypatch.context() as m:
        m.setattr(research_evolution,"enqueue_profile",fail)
        with pytest.raises(RuntimeError,match="injected rollback"):
            ledger.close(trade_id,150,110,.06,0,"target",price_evidence=evidence)
    assert ledger.db.execute("SELECT exit_ts FROM research_positions WHERE id=?",(trade_id,)).fetchone()[0] is None
    assert ledger.db.execute("SELECT balance FROM research_accounts WHERE id=?",(account,)).fetchone()[0]==before
    assert ledger.db.execute("SELECT count(*) FROM research_forward_stats WHERE account_id=?",(account,)).fetchone()[0]==0
    assert ledger.db.execute("SELECT count(*) FROM research_fill_evidence WHERE trade_id=? AND leg='exit'",(trade_id,)).fetchone()[0]==0
    ledger.db.close()
    def attempt(i):
        l=UniversalLedger(URL)
        try:return l.close(trade_id,150,110,.06,0,"target",price_evidence=evidence)
        finally:l.db.close()
    with ThreadPoolExecutor(max_workers=4) as pool:results=list(pool.map(attempt,range(8)))
    assert sum(results)==1
    ledger=UniversalLedger(URL)
    try:
        assert ledger.db.execute("SELECT closed FROM research_forward_stats WHERE account_id=?",(account,)).fetchone()[0]==1
        assert ledger.db.execute("SELECT revision FROM research_evolution_pending WHERE strategy_id=?",(account,)).fetchone()[0]==1
    finally:ledger.db.close()


def test_independent_concurrent_same_tick_closes_exactly_once():
    from test_independent_paper_execution import seed,tick
    from independent_paper_execution import consume_tick
    account="ci-independent-"+uuid.uuid4().hex
    pid=account+"-p"
    l=UniversalLedger(URL)
    seed(l,account,pid)
    l.db.close()
    def attempt(i):
        ledger=UniversalLedger(URL)
        try:return consume_tick(ledger,pid,1,tick(101,94),102.1)
        finally:ledger.db.close()
    with ThreadPoolExecutor(max_workers=4) as pool:results=list(pool.map(attempt,range(8)))
    assert results.count("closed")==1 and results.count("not_open")==7
    l=UniversalLedger(URL)
    try:
        assert l.db.execute("SELECT closed FROM research_forward_stats WHERE account_id=?",(account,)).fetchone()[0]==1
        assert l.db.execute("SELECT aggregate_id FROM research_independent_progress WHERE position_id=?",(pid,)).fetchone()[0]==101
    finally:l.db.close()


def test_different_shard_counts_cannot_overlap_and_release_on_disconnect():
    from storage import connect
    from research_partition import WorkerShardConfig,acquire_topology_lock
    two=WorkerShardConfig("shard",0,2)
    two_other=WorkerShardConfig("shard",1,2)
    four=WorkerShardConfig("shard",0,4)
    a,b,c=connect(URL),connect(URL),connect(URL)
    try:
        assert acquire_topology_lock(a,two)
        assert not acquire_topology_lock(b,four)
        assert acquire_topology_lock(c,two_other)
        a.close()
        assert not acquire_topology_lock(b,four)
        c.close()
        # Closing the client socket may precede server-side session cleanup.
        # Wait a bounded interval for the disconnected advisory locks to clear.
        import time
        deadline=time.monotonic()+3
        acquired=acquire_topology_lock(b,four)
        while not acquired and time.monotonic()<deadline:
            time.sleep(.05)
            acquired=acquire_topology_lock(b,four)
        assert acquired
        a=connect(URL)
        assert not acquire_topology_lock(a,two)
    finally:
        a.close();b.close();c.close()

def test_native_public_evidence_queries_on_postgres():
    from native_paper import ensure as ensure_native
    from native_mark_evidence import open_symbols
    from native_funding_evidence import ensure_schema,symbols_for_poll,record_settlements,read_summary
    l=UniversalLedger(URL)
    account="ci-funding-"+uuid.uuid4().hex
    try:
        ensure_native(l.db)
        ensure_schema(l.db,now=120)
        l.account(account)
        assert l.open(account,account,"BITUNIX:SETTLEUSDT","long",100,100,1,.06,95,110,300)
        with l.db:
            l.db.execute("INSERT INTO native_paper_accounts VALUES(?,?,?)",(account,"parent-"+account,100))
        assert "SETTLEUSDT" in open_symbols(URL)
        assert "SETTLEUSDT" in symbols_for_poll(l.db,120)
        event={"fundingTime":"150000","markPrice":"110","fundingRate":"0.001"}
        assert record_settlements(l.db,"SETTLEUSDT",[event],120,160)["inserted"]==1
        assert record_settlements(l.db,"SETTLEUSDT",[event],120,160)["inserted"]==0
        assert read_summary(l.db)["sample_records"]>=1
    finally:l.db.close()


def test_combined_postgres_mark_checkpoint_atomic_and_monotonic():
    from test_research_checkpoint import exercise_marks
    ledger=UniversalLedger(URL)
    try:exercise_marks(ledger,"BINANCE:CI-"+uuid.uuid4().hex)
    finally:ledger.db.close()


def test_combined_price_continuity_checkpoint_rollback_postgres():
    from test_research_checkpoint import exercise_combined_checkpoint
    exercise_combined_checkpoint(URL,"BINANCE:COMBINED-"+uuid.uuid4().hex)
