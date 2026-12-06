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
