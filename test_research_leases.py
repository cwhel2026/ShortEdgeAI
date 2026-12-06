import time

from research_leases import (
    PartitionLeaseManager,
    entry_claim_key,
    open_claim_key,
    try_claim,
)
from research_partition import WorkerShardConfig


def test_lease_acquire_renew_and_failover(tmp_path):
    from storage import connect

    db = connect(str(tmp_path / "paper.sqlite"))
    cfg = WorkerShardConfig("shard", 0, 2)
    a = PartitionLeaseManager(db, cfg.worker_id, "holder-a", ttl=5)
    b = PartitionLeaseManager(db, cfg.worker_id, "holder-b", ttl=5)
    ok, fence_a = a.acquire()
    assert ok and fence_a == 1
    assert a.renew()
    assert not b.acquire()[0]
    db.execute(
        "UPDATE research_partition_leases SET expires_at=? WHERE partition_id=?",
        (time.time() - 1, cfg.worker_id),
    )
    db.commit()
    ok, fence_b = b.acquire()
    assert ok and fence_b == 2
    db.close()


def test_idempotency_prevents_duplicate_claims(tmp_path):
    from storage import connect

    db = connect(str(tmp_path / "paper.sqlite"))
    key = entry_claim_key("acct", "BINANCE:BTCUSDT", 120, "long")
    assert try_claim(db, key, "holder", 3)
    assert try_claim(db, key, "holder", 3)
    assert not try_claim(db, key, "other", 3)
    assert not try_claim(db, key, "holder", 4)
    assert try_claim(db, open_claim_key("pos"), "holder", 3)
    assert not try_claim(db, open_claim_key("pos"), "other", 3)
    db.close()