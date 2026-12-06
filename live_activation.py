"""Platform and per-user live execution flags. Never set on credential save or configure."""
import os
import time

ACTIVATION_PHRASE_ENV = "LIVE_ACTIVATION_PHRASE"
GLOBAL_ENV = "LIVE_EXECUTION_GLOBAL_ENABLED"
INTEGRATION_TEST_ENV = "LIVE_EXECUTION_INTEGRATION_TEST_PASSED"
EMERGENCY_READY_ENV = "LIVE_EMERGENCY_MANAGEMENT_READY"


def _truthy(name, default=False):
    raw = os.environ.get(name)
    if raw is None:
        return default
    return raw.strip().lower() in ("1", "true", "yes", "on")


def ensure_schema(db):
    db.execute(
        """CREATE TABLE IF NOT EXISTS live_platform_config(
        id INTEGER PRIMARY KEY CHECK (id=1),
        global_enabled INTEGER NOT NULL DEFAULT 0,
        global_enabled_at REAL)"""
    )
    db.execute(
        """CREATE TABLE IF NOT EXISTS live_activation(
        telegram_id TEXT PRIMARY KEY,
        execution_enabled INTEGER NOT NULL DEFAULT 0,
        live_activation_at REAL)"""
    )
    db.execute("INSERT INTO live_platform_config(id,global_enabled) VALUES(1,0) ON CONFLICT DO NOTHING")
    db.commit()


def env_global_armed():
    return _truthy(GLOBAL_ENV, False)


def platform_global_enabled(db):
    ensure_schema(db)
    if not env_global_armed():
        return False
    row = db.execute("SELECT global_enabled FROM live_platform_config WHERE id=1").fetchone()
    return bool(row and row["global_enabled"])


def set_platform_global(db, enabled, now=None):
    ensure_schema(db)
    if enabled and not env_global_armed():
        raise ValueError("LIVE_EXECUTION_GLOBAL_ENABLED must be set in the environment")
    now = time.time() if now is None else now
    with db:
        db.execute(
            "UPDATE live_platform_config SET global_enabled=?,global_enabled_at=? WHERE id=1",
            (1 if enabled else 0, now if enabled else None),
        )
    return platform_global_enabled(db)


def user_activation_row(db, owner):
    ensure_schema(db)
    return db.execute(
        "SELECT execution_enabled,live_activation_at FROM live_activation WHERE telegram_id=?",
        (str(owner),),
    ).fetchone()


def user_execution_enabled(db, owner):
    row = user_activation_row(db, owner)
    return bool(row and row["execution_enabled"])


def live_trading_enabled(db, owner):
    return platform_global_enabled(db) and user_execution_enabled(db, owner)


def activation_phrase():
    return os.environ.get(ACTIVATION_PHRASE_ENV, "ENABLE LIVE TRADING")


def verify_phrase(supplied):
    expected = activation_phrase()
    if not isinstance(supplied, str) or not supplied.strip():
        return False
    return supplied.strip() == expected


def activate_user(db, owner, *, now=None):
    if not platform_global_enabled(db):
        raise ValueError("Platform live execution is not enabled")
    now = time.time() if now is None else now
    with db:
        db.execute(
            """INSERT INTO live_activation(telegram_id,execution_enabled,live_activation_at)
            VALUES(?,?,?) ON CONFLICT(telegram_id) DO UPDATE SET
            execution_enabled=excluded.execution_enabled,live_activation_at=excluded.live_activation_at""",
            (str(owner), 1, now),
        )


def revoke_user(db, owner):
    ensure_schema(db)
    with db:
        db.execute(
            "UPDATE live_activation SET execution_enabled=0,live_activation_at=NULL WHERE telegram_id=?",
            (str(owner),),
        )


def clear_user(db, owner):
    ensure_schema(db)
    with db:
        db.execute("DELETE FROM live_activation WHERE telegram_id=?", (str(owner),))


def activation_status(db, owner):
    row = user_activation_row(db, owner)
    return {
        "global_enabled": platform_global_enabled(db),
        "env_global_armed": env_global_armed(),
        "execution_enabled": live_trading_enabled(db, owner),
        "user_execution_enabled": user_execution_enabled(db, owner),
        "live_activation_at": row["live_activation_at"] if row else None,
    }