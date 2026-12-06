from storage import connect
from research_leases import PartitionLeaseManager

def test_release_handover(tmp_path):
    db=connect(str(tmp_path/"leases.sqlite"))
    a=PartitionLeaseManager(db,0,"a",45)
    b=PartitionLeaseManager(db,0,"b",45)
    assert a.acquire(100)==(True,1)
    assert b.acquire(101)==(False,1)
    assert a.release(102)
    assert b.acquire(103)==(True,2)
    assert not a.release(104)
    assert b.still_holds(105)
    db.close()
