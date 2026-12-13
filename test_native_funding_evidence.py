from decimal import Decimal
import pytest
from universal import UniversalLedger
from native_paper import ensure as ensure_native
from native_funding_evidence import ensure_schema,record_settlements,parse_settlements,read_summary

def event(ms=150000,rate="0.001",mark="110"):
    return {"fundingTime":str(ms),"fundingRate":rate,"markPrice":mark}

def test_forward_funding_evidence_signed_idempotent_and_not_applied(tmp_path):
    l=UniversalLedger(tmp_path/"funding.db")
    try:
        ensure_native(l.db)
        assert ensure_schema(l.db,now=120)==120
        assert ensure_schema(l.db,now=130)==120
        for account,side,entry in (("a","long",100),("b","short",100),("c","long",150),("d","long",151)):
            l.account(account)
            assert l.open(account,account,"BITUNIX:BTCUSDT",side,entry,100,1,.06,
                          95 if side=="long" else 105,110 if side=="long" else 90,300)
            with l.db:l.db.execute("INSERT INTO native_paper_accounts VALUES(?,?,?)",(account,"parent-"+account,100))
        before=l.db.execute("SELECT SUM(balance) FROM research_accounts").fetchone()[0]
        result=record_settlements(l.db,"BTCUSDT",[event(119000),event()],120,160)
        assert result=={"settlements":1,"inserted":2,"conflicts":0,"ambiguous_boundaries":1}
        assert record_settlements(l.db,"BTCUSDT",[event()],120,160)["inserted"]==0
        assert record_settlements(l.db,"BTCUSDT",[event(rate="0.002")],120,160)["conflicts"]==2
        costs={r[0]:Decimal(r[1]) for r in l.db.execute("SELECT position_id,modeled_cost FROM native_funding_evidence")}
        quantities={r[0]:Decimal(str(r[1])) for r in l.db.execute("SELECT id,qty FROM research_positions")}
        assert costs=={"a":quantities["a"]*Decimal(".11"),"b":-quantities["b"]*Decimal(".11")}
        assert l.db.execute("SELECT SUM(balance) FROM research_accounts").fetchone()[0]==before
        assert read_summary(l.db)["ledger_applied"] is False
        assert read_summary(l.db)["sample_records"]==2
        # A delayed closure with an earlier event timestamp invalidates attribution.
        assert l.close("a",149,105,.06,0,"expiry")
        assert read_summary(l.db)["sample_records"]==1
    finally:l.db.close()

def test_settlement_parse_rejects_conflicts_truncation_and_invalids():
    assert parse_settlements([event(),event()],120,160)==[(150000,Decimal("110"),Decimal(".001"))]
    assert parse_settlements([event(119000),event(170000)],120,160)==[]
    with pytest.raises(ValueError):parse_settlements([event(),event(rate=".002")],120,160)
    with pytest.raises(ValueError):parse_settlements([event(mark="NaN")],120,160)
    with pytest.raises(ValueError):parse_settlements([event()]*200,120,160)


def test_recent_history_full_page_is_safe_only_if_it_reaches_cutoff():
    rows=[event(1000+i*1000) for i in range(200)]
    assert len(parse_settlements(rows,120,160))==40
    with pytest.raises(ValueError):parse_settlements(rows,0,200)

def test_poll_failure_cannot_starve_later_symbols():
    from native_funding_evidence import due_symbols
    symbols=list("ABCDEFGHI")
    first=due_symbols(symbols,{},1000)
    assert first==list("ABCD")
    attempted={s:1000 for s in first}
    assert due_symbols(symbols,attempted,1015)==list("EFGH")
    attempted.update({s:1015 for s in "EFGH"})
    assert due_symbols(symbols,attempted,1030)==["I"]

def test_recent_history_request_uses_public_documented_shape():
    import asyncio
    from unittest.mock import AsyncMock,patch
    from native_funding_evidence import fetch_recent_settlements
    with patch("native_funding_evidence.get_rows",new_callable=AsyncMock) as call:
        call.return_value=[]
        assert asyncio.run(fetch_recent_settlements("client","BTCUSDT"))==[]
        call.assert_awaited_once_with("client","get_funding_rate_history",{"symbol":"BTCUSDT","limit":200})
