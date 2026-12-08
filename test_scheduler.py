import pytest

import scheduler


def test_disabled_strategy_creation_skips_initial_and_recovery_generation(monkeypatch):
    monkeypatch.setenv("STRATEGY_AUTO_CREATION_ENABLED", "false")
    monkeypatch.setenv("OPENAI_API_KEY", "unused")
    monkeypatch.setenv("STRATEGY_MODEL", "unused")
    calls = []
    monkeypatch.setattr(scheduler, "generate", lambda *args: calls.append(args))
    monkeypatch.setattr(scheduler, "repair_reversals", lambda *args: calls.append(args))
    monkeypatch.setattr(scheduler, "retire_overexposed", lambda path: [])
    monkeypatch.setattr(scheduler, "admit_forward", lambda path: [])
    monkeypatch.setattr("feedback.snapshot", lambda path: None)
    monkeypatch.setattr("equity.record_history", lambda path, ts: 0)

    def stop_after_first_cycle(delay):
        raise SystemExit

    monkeypatch.setattr(scheduler.time, "sleep", stop_after_first_cycle)
    with pytest.raises(SystemExit):
        scheduler.main()
    assert not calls
