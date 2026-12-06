import pytest
from live_execution_workflow import SimulatedExecution
from live_order_lifecycle import OrderJournal

def test_unknown_order_blocks_next_signal(tmp_path):
    journal=OrderJournal(tmp_path/"orders.db")
    workflow=SimulatedExecution(journal)
    settings=dict(execution_enabled=True,capital=1000,risk_pct=1,daily_loss_pct=3,max_positions=2)
    state=dict(global_enabled=True,paused=False,reconciled=True,protection_verified=True,
               account_ts=100,position_ts=100,quote_ts=100,pending_unknown=False,
               available=1000,daily_loss=0,reserved_loss=0,positions=0)
    preview=dict(estimated_loss=5,margin=50)
    args=("owner","signal",{},settings,state,preview,None,None,[],101)
    assert workflow.run(*args)["block_entries"]
    with pytest.raises(ValueError): workflow.run(*args)
    journal.close()
