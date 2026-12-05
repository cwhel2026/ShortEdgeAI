from research import ResearchEngine
from reversal import Trade

def test_watch_and_qualification():
    engine = ResearchEngine()
    assert engine.observe("ABC", Trade(0,100,1,"buy"))["state"] == "normal"
    assert engine.observe("ABC", Trade(1,110,1,"buy"))["state"] == "watch"
    result = engine.observe("ABC", Trade(1,115,1,"buy"))
    assert result["state"] == "qualified"
    assert not result["execution_enabled"]
    assert not result["data_ready"]
