from architect import near_duplicate

def test_similarity():
    a={"direction":"long","entries":{"long":[{"feature":"rsi","frame":60,"op":"<","value":30}]},"stop_pct":.03,"target_pct":.06,"hold_seconds":3600}
    assert near_duplicate(a,dict(a))
    assert near_duplicate(a,{**a,"stop_pct":.0301})
    assert not near_duplicate(a,{**a,"stop_pct":.02})
    assert not near_duplicate(a,{**a,"management":{"trail_pct":.01}})
