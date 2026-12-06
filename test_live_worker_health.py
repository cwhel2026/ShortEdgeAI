import time

from live_worker_health import LIVE_EXECUTION_WORKER_ID, ensure_schema, read_health, touch_health


def test_touch_disabled_heartbeat(tmp_path):
    from storage import connect

    db = connect(str(tmp_path / "h.db"))
    ensure_schema(db)
    touch_health(db, LIVE_EXECUTION_WORKER_ID, now=100.0, mode="disabled")
    health = read_health(db, LIVE_EXECUTION_WORKER_ID, now=100.5)
    assert health["passed"] is True
    assert health["detail"]["mode"] == "disabled"
    db.close()