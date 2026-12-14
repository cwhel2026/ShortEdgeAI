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


def test_documented_bitunix_combined_tpsl_separate_from_position():
    from live_protection import protection_verified_for_open_positions
    p={"positionId":"123","symbol":"BTCUSDT","qty":"0.5","side":"LONG","avgOpenPrice":"60000"}
    t={"id":"abc","positionId":"123","symbol":"BTCUSDT","tpPrice":"65000","slPrice":"55000",
       "tpQty":"0.50","slQty":"0.5","tpStopType":"LAST_PRICE","slStopType":"MARK_PRICE","slOrderType":"MARKET"}
    assert protection_verified_for_open_positions([p],[t],100)
    for bad in (dict(t,slQty="0.1"),dict(t,slQty=None),dict(t,symbol="ETHUSDT"),
                dict(t,slPrice="0"),dict(t,slPrice="62000"),dict(t,slStopType=None),
                dict(t,slOrderType="LIMIT")):
        assert not protection_verified_for_open_positions([p],[bad],100)
    assert not protection_verified_for_open_positions([p],[],100)
    assert not protection_verified_for_open_positions([p],[t,t],100)
    assert not protection_verified_for_open_positions([p],{},100)
