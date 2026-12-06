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
