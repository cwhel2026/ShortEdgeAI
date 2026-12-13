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


def test_protection_policy_preserves_long_short_monotonicity_and_breakeven():
    from paper_exit_policy import proposed_stop
    p=position(qty=1.,entry_fee=.06)
    assert proposed_stop(p,108,{"trail_pct":.05})==pytest.approx(102.6)
    assert proposed_stop({**p,"stop":103},108,{"trail_pct":.05}) is None
    p=position("short",qty=1.,entry_fee=.06)
    assert proposed_stop(p,92,{"trail_pct":.05})==pytest.approx(96.6)
    assert proposed_stop({**p,"stop":96},92,{"trail_pct":.05}) is None
    assert proposed_stop(p,98,{"breakeven_trigger_pct":.01})==pytest.approx((100-.06)/(1.0006*1.0005))
