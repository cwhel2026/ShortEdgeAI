from native_mark_evidence import parse_rows

def test_mark_evidence_rejects_missing_duplicate_stale_and_invalid_samples():
    ticker={"symbol":"BTCUSDT","markPrice":"100"}
    fund={"symbol":"BTCUSDT","indexPrice":"99","fundingRate":"-0.0001","nextFundingTime":200000}
    wanted={"BTCUSDT","ETHUSDT"}
    out=parse_rows([ticker],[fund],wanted,100,99)
    assert set(out)=={"BTCUSDT"}
    assert out["BTCUSDT"]["indicative_funding_rate"]==-0.0001
    assert out["BTCUSDT"]["next_funding_ts"]==200
    assert parse_rows([ticker,ticker],[fund],wanted,100,99)=={}
    assert parse_rows([ticker],[fund],wanted,140,99)=={}
    assert parse_rows([{**ticker,"markPrice":"nan"}],[fund],wanted,100,99)=={}
    assert parse_rows([ticker],[{**fund,"nextFundingTime":98000}],wanted,100,99)=={}
