from candles import Candles
import pytest

def test_candles(tmp_path):
    s=Candles(str(tmp_path/"history.sqlite"))
    rows=[(0,10,12,9,11,100),(60,11,13,10,12,100)]
    assert s.ingest("BTCUSDT",60,rows,90)==1
    assert s.ingest("BTCUSDT",60,rows,120)==1
    assert s.ingest("BTCUSDT",60,rows,120)==0
    assert len(s.series("BTCUSDT",60,0,90).fetchall())==1
    assert s.coverage()[0]["bars"]==2
    with pytest.raises(ValueError):
        s.ingest("BTCUSDT",60,[(120,10,9,8,11,100)],180)
    s.close()

def test_recent_series_uses_newest_closed_window(tmp_path):
    s=Candles(str(tmp_path/"recent.sqlite"))
    rows=[(i*60,10+i,11+i,9+i,10.5+i,100) for i in range(40)]
    assert s.ingest("BTCUSDT",60,rows,2400)==40
    recent=s.recent_series("BTCUSDT",60,2400,26)
    assert len(recent)==26
    assert recent[0]["ts"]==14*60
    assert recent[-1]["ts"]==39*60
    s.close()
