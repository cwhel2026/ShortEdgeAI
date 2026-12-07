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


def test_postgres_dict_row_projection(tmp_path):
    from storage import Row
    ledger=UniversalLedger(str(tmp_path/"dict-eligibility.db"))
    ledger.account("a")
    class DictDB:
        def execute(self, sql, params):
            cursor=ledger.db.execute(sql,params)
            names=[column[0] for column in cursor.description]
            assert len(names)==len(set(names))==9
            return type("Result",(),{"fetchall":lambda self:[Row(dict(zip(names,tuple(row)))) for row in cursor.fetchall()]})()
    catalog={"a":({"execution":{"daily_max":6}},())}
    assert entry_blocks(DictDB(),["a"],catalog,"BINANCE:BTCUSDT",101)=={}
    ledger.db.close()
