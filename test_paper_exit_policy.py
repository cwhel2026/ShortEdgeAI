import pytest
from paper_exit_policy import evaluate_exit

def position(side="long",**overrides):
    return {"side":side,"entry":100.,"entry_ts":100.,"stop":95. if side=="long" else 105.,
            "target":110. if side=="long" else 90.,"expires":200.,"risk_leverage":None,**overrides}

@pytest.mark.parametrize("side,price,reason,level,fill",[
    ("long",94,"stop",95,94*.9995),("long",112,"target",110,110*.9995),
    ("short",106,"stop",105,106*1.0005),("short",88,"target",90,90*1.0005)])
def test_shared_policy_preserves_adverse_gaps_and_caps_favorable_gaps(side,price,reason,level,fill):
    d=evaluate_exit(position(side),101,price)
    assert (d.reason,d.trigger)==(reason,level)
    assert d.fill==pytest.approx(fill)

def test_range_priority_expiry_and_liquidation():
    assert evaluate_exit(position(),101,100,111,94).reason=="stop"
    assert evaluate_exit(position(),200,100).reason=="expiry"
    assert evaluate_exit(position(risk_leverage=10),101,80).reason=="simulated_liquidation"
    assert evaluate_exit(position(),100,80) is None
    assert evaluate_exit(position(),101,float("nan")) is None
    assert evaluate_exit(position(),101,100) is None
