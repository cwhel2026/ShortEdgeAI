from live_readiness import readiness,REQUIRED

def test_readiness():
    assert not readiness({},100)["preflight_ready"]
    evidence={k:{"passed":True,"checked_at":99} for k in REQUIRED}
    assert readiness(evidence,100)["preflight_ready"]
    assert not readiness(evidence,100)["execution_enabled"]
    evidence["position_reconciliation"]["checked_at"]=90
    assert "position_reconciliation" in readiness(evidence,100)["missing"]
    evidence["private_auth"]["checked_at"]=101
    assert "private_auth" in readiness(evidence,100)["missing"]
