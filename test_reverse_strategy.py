from factory import reverse_spec, canonical

def test_reverse_preserves_rules_and_swaps_distances():
    rule={"feature":"body_pct","frame":60,"op":">","value":0.01}
    spec={"direction":"long","entries":{"long":[rule]},"stop_pct":0.03,"target_pct":0.06}
    reverse=reverse_spec(spec,"a"*64)
    assert reverse["direction"]=="short"
    assert reverse["entries"]=={"short":[rule]}
    assert reverse["stop_pct"]==spec["target_pct"]
    assert reverse["target_pct"]==spec["stop_pct"]
    assert spec["direction"]=="long"
    assert canonical(reverse)!=canonical(spec)
