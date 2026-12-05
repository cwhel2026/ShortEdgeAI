from feedback import metrics

def test_forward_metrics():
    rows=[dict(id="a",exit_ts=1,realized=10,side="long"),dict(id="b",exit_ts=2,realized=-4,side="short"),dict(id="c",exit_ts=None,realized=None,side="long")]
    m=metrics(rows)
    assert m["closed"]==2 and m["open"]==1
    assert m["net_pnl_before_funding"]==6
    assert m["expectancy_usd"]==3
    assert m["profit_factor"]==2.5
    assert m["closed_pnl_drawdown"]==4
    assert m["sides"]["short"]["net_pnl"]==-4
