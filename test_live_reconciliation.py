import pytest
from live_reconciliation import reconcile

def test_reconcile():
    intent={"client_id":"a","symbol":"BTCUSDT","side":"long","quantity":"2"}
    obs=dict(intent,exchange_id="e",status="partial",filled_quantity="1",average_fill_price="100")
    assert reconcile(intent,None)["block_entries"]
    r=reconcile(intent,obs)
    assert r["requires_protection"] and r["block_entries"]
    assert reconcile(intent,dict(obs,status="cancelled"))["requires_protection"]
    with pytest.raises(ValueError): reconcile(intent,dict(obs,status="filled"))
    with pytest.raises(ValueError): reconcile(intent,dict(obs,client_id="b"))
    assert reconcile(intent,dict(obs,status="filled",filled_quantity="2"))["state"]=="filled"
