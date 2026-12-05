from market_feed import binance_trade,mexc_trades,valid_candles

def test_binance_side():
    x=binance_trade(dict(e="aggTrade",s="BTCUSDT",a=1,T=120000,p="10",q="2",m=True))
    assert x["symbol"]=="BINANCE:BTCUSDT"
    assert x["aggressor"]=="sell"
    assert x["ts"]==120

def test_mexc_side():
    x=mexc_trades(dict(channel="push.deal",symbol="BTC_USDT",data=[dict(t=120000,p=10,v=2,T=1)]))[0]
    assert x["symbol"]=="MEXC:BTCUSDT"
    assert x["aggressor"]=="buy"

def test_candles():
    assert valid_candles([(0,10,12,9,11,2),(60,13,12,9,11,2),(120,10,12,9,11,2)],60,120)==[(0,10,12,9,11,2)]
