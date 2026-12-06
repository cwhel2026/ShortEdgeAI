from live_protection import verify_protection

def test_protection():
    p=dict(position_id="p",symbol="BTCUSDT",side="long",quantity="2",entry="100",stop="95",target="110",trigger_source="mark")
    base=dict(position_id="p",symbol="BTCUSDT",side="sell",quantity="2",status="open",reduce_only=True,observed_ts=100,trigger_source="mark")
    sl=dict(base,leg="stop",trigger_price="95",exchange_id="s")
    tp=dict(base,leg="target",trigger_price="110",exchange_id="t")
    assert verify_protection(p,[sl,tp],101)["protected"]
    for bad in (dict(sl,quantity="1"),dict(sl,reduce_only=False),dict(sl,observed_ts=90),dict(sl,trigger_source="last")):
        assert verify_protection(p,[bad,tp],101)["block_entries"]
    assert not verify_protection(p,[sl],101)["protected"]
