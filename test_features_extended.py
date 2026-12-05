from collections import deque
import pytest
from features import Features
from reversal import Trade
from feature_catalog import catalog
from factory import FEATURES

def test_units_and_availability_complete():
    assert set(FEATURES)<=set(catalog())
    assert catalog()['book_imbalance']['availability']=='unavailable'
    assert catalog()['bull_ob_active']['proxy']

def test_completed_bars_and_known_flat_indicators():
    f=Features()
    for i in range(31):
        v=f.observe('BTC',Trade(i*5,100,2,'buy'))
        assert v.get(('_bar_end',5),0)<=i*5
    for name,value in [('sma',100),('ema',100),('rsi',50),('macd',0),('atr',0),('stochastic',50),('vwap',100)]:
        assert v[name,5]==pytest.approx(value)
    assert ('funding_rate',5) not in v and ('book_imbalance',5) not in v
    assert ('sma',5) not in f.observe('BTC',Trade(500,100,1,'buy'))

def test_prefix_causality():
    a=Features();b=Features()
    prefix=[Trade(i*5,100+i%5,2,'sell') for i in range(30)]
    for tick in prefix:
        expected=a.observe('A',tick)
        assert b.observe('A',tick)==expected
    captured=dict(expected)
    a.observe('A',Trade(151,1000,1000,'buy'))
    assert expected==captured
