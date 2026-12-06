from universal import UniversalLedger
from research_entry_eligibility import entry_blocks

def test_daily_limit_and_market_cooldown(tmp_path):
    ledger=UniversalLedger(str(tmp_path/"eligibility.db"))
    ledger.account("a")
    assert ledger.open("p","a","BITUNIX:BTCUSDT","long",100,100,1,.06,95,110,200,execution={"daily_max":1})
    catalog={"a":({"execution":{"daily_max":1,"max_positions":1,"cooldown":60}},())}
    assert entry_blocks(ledger.db,["a"],catalog,"BINANCE:ETHUSDT",101)=={"a":"daily_limit"}
    catalog["a"][0]["execution"]["daily_max"]=6
    assert entry_blocks(ledger.db,["a"],catalog,"BINANCE:ETHUSDT",101)=={"a":"position_limit"}
    assert ledger.close("p",150,110,.06,0,"target")
    assert entry_blocks(ledger.db,["a"],catalog,"BINANCE:BTCUSDT",151)=={"a":"market_cooldown"}
    assert entry_blocks(ledger.db,["a"],catalog,"BINANCE:ETHUSDT",151)=={}
    assert entry_blocks(ledger.db,["a"],catalog,"BINANCE:BTCUSDT",210)=={}
    catalog["a"][0]["execution"]["daily_max"]=1
    assert entry_blocks(ledger.db,["a"],catalog,"BINANCE:ETHUSDT",86400)=={}
    ledger.db.close()
