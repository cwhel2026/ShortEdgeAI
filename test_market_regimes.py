from dynamic import market_regimes

def values(ret=0,rsi=50,atr=.1,ema=0):
    return {("_bar_end",60):120,("return_pct",60):ret,("rsi",60):rsi,("atr_pct",60):atr,("ema_distance",60):ema}

def test_warmup_and_stale():
    assert market_regimes({},121)=={"warming"}
    assert market_regimes(values(),180)=={"warming"}

def test_inactive():
    assert market_regimes(values(),121)==set()

def test_bullish_and_pumped():
    assert {"bullish","pumped"}<=market_regimes(values(ret=2,rsi=80),121)

def test_bearish_and_oversold():
    assert {"bearish","oversold"}<=market_regimes(values(ret=-2,rsi=20),121)

from dynamic import eligible_sides, opportunity_score

def test_routing():
    assert eligible_sides({"bullish"})=={"long"}
    assert eligible_sides({"bearish"})=={"short"}
    assert eligible_sides({"pumped"})=={"long","short"}
    assert eligible_sides({"warming"})=={"long","short"}
    assert eligible_sides(set())==set()

def test_score():
    assert opportunity_score(values(ret=2,rsi=80),121)>opportunity_score(values(),121)
    assert opportunity_score(values(ret=2),180)==0
