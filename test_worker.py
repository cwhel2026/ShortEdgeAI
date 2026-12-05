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
