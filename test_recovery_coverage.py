import json
from features import Features
from event_worker import restore_symbol_from_redis, readiness_snapshot

class Bus:
    def get(self,key):
        return json.dumps([[60,[[10,1,1,1,0,1,1]]]])
    def hget(self,key,symbol):
        raise AssertionError("new snapshots must not use the legacy hash")

def test_future_snapshot_is_not_recovery():
    f=Features()
    assert not restore_symbol_from_redis(f,Bus(),"state:", "BINANCE:A",300)


class LegacyBus:
    def get(self,key):return None
    def hget(self,key,symbol):
        assert key=="legacy"
        return json.dumps([[60,[[1,1,1,1,0,1,1]]]])


def test_legacy_feature_hash_is_read_only_fallback():
    f=Features()
    assert restore_symbol_from_redis(f,LegacyBus(),"state:","BINANCE:A",120,"legacy")

def test_gap_not_ready():
    f=Features()
    f.history["BINANCE:A",60].extend([[i,1,1,1,0,1,1] for i in range(27) if i!=10])
    assert readiness_snapshot(f,27*60)["BINANCE"]["60"]["ready"]==0
