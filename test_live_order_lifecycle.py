import pytest
from live_order_lifecycle import OrderJournal

def test_unknown_blocks_after_restart(tmp_path):
    path=tmp_path/"orders.db"
    j=OrderJournal(path)
    cid=j.reserve("owner","signal","entry")
    j.transition(cid,"reserved","unknown")
    j.close()
    j=OrderJournal(path)
    with pytest.raises(ValueError): j.reserve("owner","another","entry")
    with pytest.raises(ValueError): j.transition(cid,"unknown","filled")
    j.transition(cid,"unknown","filled","exchange-id")
    with pytest.raises(ValueError): j.reserve("owner","signal","entry")
    assert j.reserve("owner","another","entry")!=cid
    j.close()


def test_two_connections_share_reservations(tmp_path):
    path=tmp_path/"shared.db"
    a,b=OrderJournal(path),OrderJournal(path)
    cid=a.reserve("owner","one","entry")
    with pytest.raises(ValueError): b.reserve("owner","two","entry")
    a.transition(cid,"reserved","submitted","exchange-one")
    b.transition(cid,"submitted","filled","exchange-one")
    assert a.reserve("owner","two","entry")
    a.close()
    b.close()
