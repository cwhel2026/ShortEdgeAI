import pytest
from decimal import Decimal
from dry_run import preview

def test_preview():
    settings={"capital":100,"risk_pct":1,"leverage":3}
    contract={"symbolStatus":"OPEN","isApiSupported":True,"minLeverage":1,"maxLeverage":10,"basePrecision":3,"minTradeVolume":"0.001","maxMarketOrderVolume":"100"}
    result=preview(settings,contract,100,97,106,"long",100)
    assert Decimal(result["estimated_loss"])<=1
    assert result["execution_enabled"] is False
    with pytest.raises(ValueError):
        preview(settings,contract,100,103,106,"long",100)
    with pytest.raises(ValueError):
        preview(settings,dict(contract,isApiSupported=False),100,97,106,"long",100)


def test_execution_preview():
    from dry_run import execution_preview
    settings={"capital":100,"risk_pct":1,"leverage":3}
    contract={"symbolStatus":"OPEN","isApiSupported":True,"minLeverage":1,"maxLeverage":10,"basePrecision":3,"minTradeVolume":"0.001","maxMarketOrderVolume":"100"}
    quote={"bid":"99.95","ask":"100.1","ts":99}
    result=execution_preview(settings,contract,100,97,106,"long",100,quote,100)
    assert result["simulated_entry"]=="100.1"
    assert result["target"]=="106"
    assert result["execution_enabled"] is False
    assert Decimal(result["estimated_loss"])<=1
    for bad in (dict(quote,ask=101),dict(quote,ts=90),dict(quote,bid=102),dict(quote,ts=101)):
        with pytest.raises(ValueError):
            execution_preview(settings,contract,100,97,106,"long",100,bad,100)
    short=execution_preview(settings,contract,100,103,94,"short",100,quote,100)
    assert short["simulated_entry"]=="99.95"
