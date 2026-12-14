from candles import Candles
from research_pump_swing import _candidate_candles, ensure_schema


def test_candidate_query_filters_unrelated_markets_before_loading(tmp_path):
    store=Candles(tmp_path/"pump.db")
    try:
        rows=[(0,1,2,.5,1.5,10),(3600,1.5,3,1,2.5,12)]
        store.ingest("BINANCE:KEEPUSDT",3600,rows,7200)
        store.ingest("BINANCE:DROPUSDT",3600,rows,7200)
        selected=_candidate_candles(store.db,0,3600,{"KEEPUSDT"})
        assert {row["symbol"] for row in selected}=={"BINANCE:KEEPUSDT"}
    finally:store.close()


def test_pump_schema_upgrade_is_idempotent(tmp_path):
    store=Candles(tmp_path/"schema.db")
    try:
        ensure_schema(store.db)
        ensure_schema(store.db)
        columns={row[1] for row in store.db.execute("PRAGMA table_info(pump_swing_candidates)")}
        assert {"phase","limit_entry","limit_stop","target2_price"}<=columns
    finally:store.close()
