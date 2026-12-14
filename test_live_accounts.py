import pytest
from cryptography.fernet import Fernet
from live_accounts import LiveAccounts

def test_onboarding(tmp_path,monkeypatch):
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY",Fernet.generate_key().decode())
    s=LiveAccounts(str(tmp_path/"accounts.db"))
    try:
        invite=s.issue("admin","invite")
        s.enroll("alice",invite)
        with pytest.raises(ValueError): s.enroll("bob",invite)
        assert not s.member("bob")
        with pytest.raises(ValueError): s.issue("bob","connect")
        token=s.issue("alice","connect")
        s.save(token,"fake-key-123","fake-secret-123")
        with pytest.raises(ValueError): s.save(token,"fake-key-456","fake-secret-456")
        assert s.status("alice")["credentials_saved"]
        assert not s.status("bob")["credentials_saved"]
        cipher=s.db.execute("SELECT ciphertext FROM live_credentials").fetchone()["ciphertext"]
        assert "fake-secret" not in cipher
        s.pause("alice")
        assert s.preferences("alice")["paused"]
        assert not s.preferences("bob")["paused"]
        s.disconnect("alice")
        assert not s.status("alice")["credentials_saved"]
    finally: s.close()


def test_remove_live_bindings_requires_confirmation_and_keeps_history(tmp_path,monkeypatch):
    import json,time
    from telegram_bot import risk_dialog
    from live_exchange_poller import ensure_schema,persist_snapshot
    from live_activation import activate_user,set_platform_global
    from live_order_lifecycle import OrderJournal
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY",Fernet.generate_key().decode())
    monkeypatch.setenv("LIVE_EXECUTION_GLOBAL_ENABLED","true")
    path=str(tmp_path/"remove.db")
    s=LiveAccounts(path)
    try:
        s.enroll("alice",s.issue("admin","invite"))
        s.enroll("bob",s.issue("admin","invite"))
        s.save(s.issue("alice","connect"),"fake-key-123","fake-secret-123")
        now=time.time()
        settings=json.dumps({"capital":1000})
        a,b="a"*64,"b"*64
        for owner,sid,stamp in (("alice",a,1),("alice",b,2),("bob",a,1)):
            s.db.execute("INSERT INTO live_strategy_preferences VALUES(?,?,?,?,?)",(owner,sid,settings,stamp,stamp))
        s.db.execute("INSERT INTO live_preferences VALUES(?,?,?)",("alice",b,settings))
        s.db.commit()
        set_platform_global(s.db,True)
        activate_user(s.db,"alice")
        ensure_schema(s.db)
        state={"account_ts":now,"position_ts":now,"quote_ts":now,"positions":0,
               "reconciled":True,"pending_unknown":False}
        persist_snapshot(s.db,"alice",now,state,{"positions":[],"orders":[]})
        j=OrderJournal(path)
        try:
            cid=j.reserve("alice","historic","entry")
            j.transition(cid,"reserved","unknown")
            j.transition(cid,"unknown","rejected","historic-order")
        finally:j.close()
        reply,_=risk_dialog(s,"alice","/removelive "+b[:12])
        assert "Remove 1" in reply and len(s.strategy_preferences("alice"))==2
        reply,_=risk_dialog(s,"alice","/confirmremovelive")
        assert "Removed 1" in reply
        assert not s.status("alice")["user_execution_enabled"]
        assert s.preferences("alice")["paused"]
        assert s.preferences("alice")["strategy_ids"]==[a]
        assert s.status("alice")["credentials_saved"]
        assert s.db.execute("SELECT count(*) FROM order_intents").fetchone()[0]==1
        assert s.preferences("bob")["strategy_ids"]==[a]
        risk_dialog(s,"alice","/clearlive")
        assert "Removed 1" in risk_dialog(s,"alice","/confirmremovelive")[0]
        s.close();s=LiveAccounts(path)
        assert s.strategy_preferences("alice")==[]
        assert s.strategy_preferences("bob")[0]["strategy_id"]==a
    finally:s.close()


def test_remove_live_bindings_rejects_changed_or_unsafe_state(tmp_path,monkeypatch):
    import json,time
    from live_exchange_poller import ensure_schema,persist_snapshot
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY",Fernet.generate_key().decode())
    s=LiveAccounts(str(tmp_path/"unsafe.db"))
    try:
        s.enroll("alice",s.issue("admin","invite"))
        s.save(s.issue("alice","connect"),"fake-key-123","fake-secret-123")
        sid="a"*64
        s.db.execute("INSERT INTO live_strategy_preferences VALUES(?,?,?,?,?)",("alice",sid,json.dumps({}),1,2))
        s.db.commit()
        with pytest.raises(ValueError,match="changed"):s.remove_bindings("alice",{sid:1})
        with pytest.raises(ValueError,match="snapshot"):s.remove_bindings("alice",{sid:2})
        ensure_schema(s.db);now=time.time()
        state={"account_ts":now,"position_ts":now,"quote_ts":now,"positions":1,"reconciled":True,"pending_unknown":False}
        persist_snapshot(s.db,"alice",now,state,{"positions":[{"symbol":"BTCUSDT","qty":"1"}],"orders":[]})
        with pytest.raises(ValueError,match="flat"):s.remove_bindings("alice",{sid:2})
        assert len(s.strategy_preferences("alice"))==1
    finally:s.close()


def test_emergency_disarm_preserves_credentials_bindings_and_history(tmp_path,monkeypatch):
    import json
    from live_activation import set_platform_global,activate_user
    from live_order_lifecycle import OrderJournal
    monkeypatch.setenv("LIVE_CREDENTIAL_KEY",Fernet.generate_key().decode())
    monkeypatch.setenv("LIVE_EXECUTION_GLOBAL_ENABLED","true")
    path=str(tmp_path/"emergency.db")
    s=LiveAccounts(path)
    try:
        s.enroll("alice",s.issue("admin","invite"))
        s.enroll("bob",s.issue("admin","invite"))
        s.save(s.issue("alice","connect"),"fake-key-123","fake-secret-123")
        sid="a"*64
        s.db.execute("INSERT INTO live_strategy_preferences VALUES(?,?,?,?,?)",("alice",sid,json.dumps({}),1,1))
        s.db.commit()
        set_platform_global(s.db,True)
        activate_user(s.db,"alice")
        activate_user(s.db,"bob")
        j=OrderJournal(path)
        try:
            cid=j.reserve("alice","unresolved","entry")
            j.transition(cid,"reserved","unknown")
        finally:j.close()
        assert s.emergency_disarm("alice")=={"new_entries_disarmed":True,"exchange_orders_changed":False}
        assert not s.status("alice")["execution_enabled"]
        assert s.status("bob")["execution_enabled"]
        assert s.status("alice")["credentials_saved"]
        assert s.preferences("alice")["paused"]
        assert s.preferences("alice")["strategy_ids"]==[sid]
        assert s.db.execute("SELECT state FROM order_intents WHERE client_id=?",(cid,)).fetchone()["state"]=="unknown"
        s.pause("alice",False)
        assert not s.status("alice")["execution_enabled"]
        assert s.emergency_disarm("alice")["new_entries_disarmed"]
    finally:s.close()
