from performance import leaderboard

def test_leaderboard():
    rows=[dict(id=str(i),strategy="balanced",exit_ts=i,realized=p,entry=100,qty=1) for i,p in enumerate([10,-5,-2,4])]
    rows.append(dict(id="open",strategy="balanced",exit_ts=None,realized=None))
    r=leaderboard(rows)[0]
    assert r["closed"]==4
    assert r["net_pnl_before_funding"]==7
    assert r["closed_pnl_drawdown"]==7
    assert r["win_rate_pct"]==50
    assert r["profit_factor"]==2
    assert r["sample_status"]=="limited"
