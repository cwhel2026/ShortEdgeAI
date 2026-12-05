import pytest
from paper_view import PaperAccount

def test_marks(tmp_path):
    path=tmp_path/"paper.db"
    a=PaperAccount(path)
    a.open("a","balanced","ABC",10,100,2,.12,103,94)
    assert a.snapshot(11)["unrealized_before_funding"] is None
    a.mark("ABC",12,98)
    a.mark("ABC",11,99)
    assert a.snapshot(13)["unrealized_before_funding"]==pytest.approx(3.7624)
    a.db.close()
    a=PaperAccount(path)
    assert a.snapshot(13)["valuation_complete"]
    assert not a.snapshot(50)["valuation_complete"]
    assert a.snapshot(50)["unrealized_before_funding"] is None
    a.db.close()
