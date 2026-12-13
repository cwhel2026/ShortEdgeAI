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
