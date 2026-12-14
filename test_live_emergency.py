"""Mock exchange contract rehearsals. No production credentials or network."""
import json
import httpx
import pytest

from live_emergency import runbook
from live_exchange_private import BitunixPrivateWrite
from live_exchange_readonly import read
from live_exchange_sign import sign

def fake_exchange(*,cancel_fails=False,close_fails=False,close_unobserved=False):
    orders={"order-1":{"orderId":"order-1","symbol":"BTCUSDT","qty":"1"}}
    positions={"pos-1":{"positionId":"pos-1","symbol":"BTCUSDT","qty":"1"}}
    posts=[]
    def handler(request):
        path=request.url.path
        if request.method=="GET":
            if path.endswith("/position/get_pending_positions"):
                data=list(positions.values())
            elif path.endswith("/trade/get_pending_orders"):
                assert request.url.params["limit"]=="100"
                data={"orderList":list(orders.values()),"total":len(orders)}
            elif path.endswith("/tpsl/get_pending_orders"):
                data=[{"id":"protect-1","positionId":"pos-1"}] if positions else []
            else:raise AssertionError(path)
            return httpx.Response(200,json={"code":0,"data":data})
        body=json.loads(request.content)
        assert request.headers["sign"]==sign("mock-key","mock-secret",body=body,nonce=request.headers["nonce"],timestamp=request.headers["timestamp"])
        posts.append((path,body))
        if path.endswith("/cancel_orders"):
            if cancel_fails:raise httpx.ReadTimeout("mock ambiguous write",request=request)
            assert body=={"symbol":"BTCUSDT","orderList":[{"orderId":"order-1"}]}
            orders.pop("order-1")
            data={"successList":[{"orderId":"order-1"}],"failureList":[]}
        elif path.endswith("/flash_close_position"):
            if close_fails:return httpx.Response(503,json={"code":503})
            assert body=={"positionId":"pos-1"}
            if not close_unobserved:positions.pop("pos-1")
            data={"positionId":"pos-1"}
        else:raise AssertionError(path)
        return httpx.Response(200,json={"code":0,"data":data})
    transport=httpx.MockTransport(handler)
    client=BitunixPrivateWrite("mock-key","mock-secret",transport=transport)
    def reader(resource,params):
        return read("mock-key","mock-secret",resource,params,transport=transport)["data"]
    return client,reader,posts,positions

def test_emergency_cancel_flatten_rehearsal():
    client,reader,posts,_=fake_exchange()
    preview=runbook("owner",client,reader)
    assert preview["mode"]=="preview" and not posts
    disarmed=[]
    def disarm():disarmed.append(True);return True
    result=runbook("owner",client,reader,confirm=preview["confirmation"],disarm=disarm)
    assert disarmed==[True]
    assert result=={"mode":"complete","flat":True,"reason":None,"mutations":2}
    assert len(posts)==2

@pytest.mark.parametrize("fault,reason,count",[
    ("cancel_fails","cancel_unconfirmed",1),
    ("close_fails","close_unconfirmed",2),
    ("close_unobserved","close_not_observed",2),
])
def test_uncertain_emergency_actions_never_repeat_or_claim_flat(fault,reason,count):
    client,reader,posts,_=fake_exchange(**{fault:True})
    preview=runbook("owner",client,reader)
    result=runbook("owner",client,reader,confirm=preview["confirmation"],disarm=lambda:True)
    assert result["mode"]=="stopped" and result["reason"]==reason
    assert len(posts)==count

def test_changed_state_or_unconfirmed_disarm_blocks_all_writes():
    client,reader,posts,positions=fake_exchange()
    preview=runbook("owner",client,reader)
    with pytest.raises(ValueError,match="disarm"):
        runbook("owner",client,reader,confirm=preview["confirmation"],disarm=lambda:False)
    positions["pos-1"]["qty"]="2"
    with pytest.raises(ValueError,match="state changed"):
        runbook("owner",client,reader,confirm=preview["confirmation"],disarm=lambda:True)
    assert not posts
