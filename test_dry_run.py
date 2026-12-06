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


def test_independent_exit():
    from dry_run import exit_preview
    s={"side":"long","stop":97,"target":106}
    assert exit_preview(s,{"bid":105.9,"ask":106.1,"ts":100},100) is None
    assert exit_preview(s,{"bid":96,"ask":97,"ts":100},100)["shadow_exit_reason"]=="stop"
    assert exit_preview(dict(s,side="short",stop=103,target=94),{"bid":93,"ask":94,"ts":100},100)["shadow_exit_reason"]=="target"
    with pytest.raises(ValueError): exit_preview(s,{"bid":96,"ask":97,"ts":90},100)


def test_depth_fill():
    from dry_run import depth_fill
    assert depth_fill([[100,1],[101,2]],2,"long")==Decimal("100.5")
    assert depth_fill([[100,1],[99,2]],2,"short")==Decimal("99.5")
    with pytest.raises(ValueError): depth_fill([[100,1]],2,"long")
    with pytest.raises(ValueError): depth_fill([[100,1],[99,2]],2,"long")
