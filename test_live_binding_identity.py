import json
import pytest
from factory import Factory
from universal import UniversalLedger
from live_accounts import LiveAccounts
from live_binding_identity import strategy_identity, equivalent_groups
from telegram_bot import live_picker_rows, risk_dialog

SPEC={"direction":"long","entries":{"long":[{"feature":"rsi","frame":60,"op":"<","value":30}]},"stop_pct":.03,"target_pct":.06}
A="a"*64
B="b"*64
C="c"*64

@pytest.fixture
def store(tmp_path):
    path=str(tmp_path/"binding.db")
    factory=Factory(path)
    try:
        for sid,spec in [(A,SPEC),(B,dict(SPEC,reverse_of=C)),(C,dict(SPEC,target_pct=.08))]:
            factory.db.execute("INSERT INTO strategy_registry(id,parent_id,definition,hypothesis,created_ts) VALUES(?,?,?,?,?)",(sid,None,json.dumps(spec),"fixture",1))
        factory.db.commit()
    finally:
        factory.db.close()
    ledger=UniversalLedger(path)
    try:
        for sid in (A,B,C):
            ledger.account(sid)
    finally:
        ledger.db.close()
    accounts=LiveAccounts(path)
    accounts.enroll("alice",accounts.issue("admin","invite"))
    accounts.enroll("bob",accounts.issue("admin","invite"))
    yield accounts
    accounts.close()

def test_equivalent_bindings_are_rejected_and_batch_is_atomic(store):
    with pytest.raises(ValueError,match="equivalent"):
        store.configure_many("alice",[A,B],100,1,3,2,5)
    assert store.strategy_preferences("alice")==[]
    store.configure("alice",A,100,1,3,2,5)
    with pytest.raises(ValueError,match="equivalent"):
        store.configure_many("alice",[C,B],100,1,3,2,5)
    assert store.preferences("alice")["strategy_ids"]==[A]
    store.configure("alice",C,100,1,3,2,5)
    store.configure("bob",B,100,1,3,2,5)
    assert set(store.preferences("alice")["strategy_ids"])=={A,C}
    assert equivalent_groups(store.db,[A,B,C])==[[A,B]]

def test_picker_filters_equivalent_but_not_distinct_rules():
    rows=[{"id":sid,"rank":i,"account":{"initial_balance":1000}} for i,sid in enumerate([A,B,C],1)]
    keys={A:strategy_identity(SPEC),B:strategy_identity(dict(SPEC,reverse_of=C)),C:strategy_identity(dict(SPEC,target_pct=.08))}
    assert [r["id"] for r in live_picker_rows(rows,{A},keys)]==[C]
    assert [r["id"] for r in live_picker_rows(rows,(),keys)]==[A,C]

def test_edit_is_owner_scoped_and_only_saves_on_confirmation(store):
    store.configure("alice",A,100,1,3,2,5)
    assert "no longer available" in risk_dialog(store,"bob","Edit live: "+A[:12])[0]
    assert "Current: 3" in risk_dialog(store,"alice","Edit live: "+A[:12])[0]
    for raw in ["5","Keep current"]:
        reply=risk_dialog(store,"alice",raw)
    assert "Review" in reply[0]
    assert store.preferences("alice")["settings"]["leverage"]==3
    store.balance=lambda owner: {'available_usdt':'500'}
    risk_dialog(store,"alice","✅ Save strategy settings")
    assert store.preferences("alice")["settings"]["leverage"]==5
    assert not store.status("alice")["execution_enabled"]

def test_missing_strategy_in_batch_does_not_save_first_binding(store):
    with pytest.raises(ValueError,match="Unknown strategy"):
        store.configure_many("alice",[A,"unknown"],100,1,3,2,5)
    assert store.strategy_preferences("alice")==[]


def test_add_confirmation_cannot_overwrite_an_existing_binding(store):
    store.configure("alice",A,100,1,3,2,5)
    with pytest.raises(ValueError,match="already assigned"):
        store.configure_many("alice",[A],100,1,5,2,5,new_only=True)
    assert store.preferences("alice")["settings"]["leverage"]==3
