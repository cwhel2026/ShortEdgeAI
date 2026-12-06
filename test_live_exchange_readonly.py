import httpx
import pytest
from live_exchange_readonly import read,headers

def test_read_only():
    def handler(request):
        assert request.method=="GET"
        assert request.url.host=="fapi.bitunix.com"
        assert request.headers["api-key"]=="key"
        assert request.headers["sign"]==headers("key","secret",{"marginCoin":"USDT"},request.headers["nonce"],request.headers["timestamp"])["sign"]
        return httpx.Response(200,json={"code":0,"data":{"available":"100"}})
    transport=httpx.MockTransport(handler)
    assert read("key","secret","account",{"marginCoin":"USDT"},transport)["data"]["available"]=="100"
    with pytest.raises(ValueError): read("key","secret","place_order",transport=transport)
    with pytest.raises(ValueError): read("key","secret","account",transport=httpx.MockTransport(lambda r:httpx.Response(200,json={"code":1})))
