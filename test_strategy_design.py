import pytest
from factory import FEATURES
from strategy_design import family_catalogue,family_menu,family_request,validate_design,validate_family

def rule(feature,value,op=">",frame=300):
    return dict(feature=feature,value=value,op=op,frame=frame)

def spec(entries,stages=None):
    result={"direction":"long","entries":{"long":entries},"stop_pct":.01,"target_pct":.02}
    if stages is not None:result.update(sequence={"long":stages},sequence_timeout=1800)
    return result

def test_catalogue_uses_implemented_features_and_never_directly_creates():
    families=family_catalogue()
    assert len(families)==10
    for key,f in families.items():
        assert all(set(g)<=FEATURES-{"book_imbalance","funding_rate"} for g in f["required_groups"])
        assert "Set generation_config.family to "+key+"." in family_request(key)
    message,rows=family_menu()
    assert "Nothing is created until you confirm" in message
    assert ["Design: compression"] in rows
    with pytest.raises(ValueError):validate_family("invented")

def test_selected_family_requires_meaningful_groups_per_side():
    good=spec([rule("ema_distance",0),rule("rsi",40),rule("return_pct",0)])
    assert validate_design(good,"trend_pullback")==good
    with pytest.raises(ValueError,match="Missing required"):
        validate_design(spec([rule("rsi",30)]),"trend_pullback")

def test_compression_requires_setup_stage_then_breakout():
    good=spec([rule("breakout_pct",.1)],[[rule("bollinger_width",1,"<")]])
    assert validate_design(good,"compression")==good
    with pytest.raises(ValueError,match="ordered"):
        validate_design(spec([rule("bollinger_width",1,"<"),rule("breakout_pct",0)]),"compression")
    with pytest.raises(ValueError,match="before final"):
        validate_design(spec([rule("bollinger_width",1,"<")],[[rule("breakout_pct",0)]]),"compression")

@pytest.mark.parametrize("rules",[
    [rule("rsi",110)],
    [rule("rsi",30,"<"),rule("rsi",70,">")],
    [rule("rsi",50,">"),rule("rsi",50,"<=")],
    [rule("bos_bull",1,">")],
    [rule("bos_bull",0,">=")],
])
def test_impossible_or_nonselective_rules_rejected(rules):
    with pytest.raises(ValueError):validate_design(spec(rules))

def test_sequence_stages_are_not_concurrent_constraints():
    candidate=spec([rule("rsi",50)],[[rule("rsi",30,"<")]])
    assert validate_design(candidate)==candidate
