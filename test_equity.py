from universal import UniversalLedger
from equity import snapshot

def test_equity(tmp_path):
    path=str(tmp_path/"paper.sqlite")
    l=UniversalLedger(path)
    l.account("a")
    assert l.open("p","a","BTCUSDT","long",100,100,1,.06,95,120,200)
    assert snapshot(path,110)[0]["equity_before_funding"] is None
    l.db.execute("CREATE TABLE IF NOT EXISTS research_prices(symbol TEXT PRIMARY KEY,ts REAL NOT NULL,price REAL NOT NULL)")
    with l.db:
        l.db.execute("INSERT INTO research_prices VALUES(?,?,?)",("BTCUSDT",110,110))
    p=l.db.execute("SELECT * FROM research_positions WHERE id=?",("p",)).fetchone()
    fill=110*.9995
    expected=1000-p["entry_fee"]+(fill-100)*p["qty"]-fill*p["qty"]*.0006
    assert abs(snapshot(path,110)[0]["equity_before_funding"]-expected)<1e-8
    assert snapshot(path,150)[0]["equity_before_funding"] is None
    l.db.close()
