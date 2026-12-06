from worker import Worker
from reversal import Trade

def test_lifecycle(tmp_path):
    path=tmp_path/"paper.db"
    w=Worker(path)
    with w.db:
        w.db.execute("INSERT INTO pending_signals VALUES(?,?,?,?)",("s","ABC","balanced",1))
    w.db.close()
    w=Worker(path)
    assert w.observe("ABC",Trade(2,100,1,"buy"))["opened"]==["s"]
    assert w.paper.account.summary()["open"]==1
    w.db.close()
    w=Worker(path)
    assert w.observe("ABC",Trade(3,110,1,"buy"))["closed"]==["s"]
    assert w.observe("ABC",Trade(3,110,1,"buy"))["closed"]==[]
    summary=w.paper.account.summary()
    assert summary["total"]==summary["closed"]==1
    assert summary["realized_pnl"]<0
    w.db.close()


def test_execution_entry_freshness():
    from event_worker import entry_is_fresh
    assert entry_is_fresh(100, 100)
    assert entry_is_fresh(95, 100)
    assert not entry_is_fresh(94.99, 100)
    assert not entry_is_fresh(101, 100)
    assert not entry_is_fresh(float('nan'), 100)
