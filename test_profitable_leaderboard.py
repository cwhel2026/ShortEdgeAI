import pytest
from leaderboard_sort import rank_rows
from telegram_bot import format_result,COMMANDS

def row(id,ret,closed=51,retired=False,initial=1000):
    return {"id":id,"name":id,"rank":99,"account_return_pct":ret,
        "account":{"balance":initial*(1+ret/100),"initial_balance":initial},
        "metrics":{"closed":closed,"open":0},"retirement":{"reason":"retired"} if retired else None}

def test_profitable_rank_never_backfills_with_losses():
    rows=[row("mature loser",-21.37),row("mature winner",36.16),
          row("smaller positive sample",40.36,14),row("break even",0),
          row("untested",10,0),row("retired",100,retired=True),row("legacy",99,initial=100)]
    winners=rank_rows(rows,outcome="profitable")
    assert [r["id"] for r in winners]==["smaller positive sample","mature winner"]
    assert [r["display_rank"] for r in winners]==[1,2]
    assert [r["id"] for r in rank_rows(rows,outcome="losing")]==["mature loser"]
    assert len(rank_rows(rows,outcome="all"))==5
    assert len(rank_rows(rows,outcome="profitable",minimum=50))==1
    assert len(rows)==7 and rows[0]["account_return_pct"]==-21.37

def test_telegram_normal_leaderboard_defensive_filter_and_empty_state():
    rows=[row("loser",-49.62),row("winner",36.16),row("higher return",40.36,14)]
    out=format_result("/leaderboard",{"strategies":rows})
    assert "loser" not in out and "#1 | higher return" in out and "#2 | winner" in out
    assert "No profitable" in format_result("/leaderboard",{"strategies":[rows[0]]})
    assert "outcome=profitable" in COMMANDS["/leaderboard"]
    assert COMMANDS["/strategies"]=="/research/leaderboard"

def test_invalid_outcome_rejected():
    with pytest.raises(ValueError):
        rank_rows([],outcome="unexpected")
