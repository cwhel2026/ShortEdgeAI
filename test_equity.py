from universal import UniversalLedger
from equity import snapshot

def test_equity(tmp_path):
    path=str(tmp_path/"paper.sqlite")
    l=UniversalLedger(path)
    l.account("a")
    assert l.open("p","a","BTCUSDT","long",100,100,1,.06,90,120,200)
    assert snapshot(path,110)[0]["equity_before_funding"] is None
    l.db.execute("CREATE TABLE IF NOT EXISTS research_prices(symbol TEXT PRIMARY KEY,ts REAL NOT NULL,price REAL NOT NULL)")
    with l.db:
        l.db.execute("INSERT INTO research_prices VALUES(?,?,?)",("BTCUSDT",110,110))
    assert 10009<snapshot(path,110)[0]["equity_before_funding"]<10010
    assert snapshot(path,150)[0]["equity_before_funding"] is None
    l.db.close()
