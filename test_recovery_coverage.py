import json
from features import Features
from event_worker import restore_symbol_from_redis, readiness_snapshot

class Bus:
    def hget(self,key,symbol):
        return json.dumps([[60,[[10,1,1,1,0,1,1]]]])

def test_future_snapshot_is_not_recovery():
    f=Features()
    assert not restore_symbol_from_redis(f,Bus(),"BINANCE:A", "BINANCE:A",300)

def test_gap_not_ready():
    f=Features()
    f.history["BINANCE:A",60].extend([[i,1,1,1,0,1,1] for i in range(27) if i!=10])
    assert readiness_snapshot(f,27*60)["BINANCE"]["60"]["ready"]==0
