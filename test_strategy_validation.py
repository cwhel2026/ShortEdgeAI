import pytest

from strategy_validation import rule_units, summarize_architect_batch, validate_candidate_spec


def test_validate_rejects_unknown_feature():
    with pytest.raises(ValueError):
        validate_candidate_spec(
            {
                "direction": "long",
                "entries": {"long": [{"feature": "not_real", "frame": 60, "op": "<", "value": 1}]},
                "stop_pct": 0.03,
                "target_pct": 0.06,
            }
        )


def test_validate_rejects_invalid_frame():
    with pytest.raises(ValueError):
        validate_candidate_spec(
            {
                "direction": "long",
                "entries": {"long": [{"feature": "rsi", "frame": 7, "op": "<", "value": 30}]},
                "stop_pct": 0.03,
                "target_pct": 0.06,
            }
        )


def test_rule_units_collects_sequence_frames():
    spec = {
        "direction": "long",
        "entries": {"long": [{"feature": "rsi", "frame": 60, "op": "<", "value": 30}]},
        "sequence": {"long": [[{"feature": "volume_ratio", "frame": 300, "op": ">", "value": 1.2}]]},
        "sequence_timeout": 600,
        "stop_pct": 0.03,
        "target_pct": 0.06,
    }
    validate_candidate_spec(spec)
    assert ("rsi", 60) in rule_units(spec)
    assert ("volume_ratio", 300) in rule_units(spec)


def test_summarize_architect_batch():
    summary = summarize_architect_batch(
        {
            "status": "partial",
            "requested": 20,
            "accepted_ids": ["a"],
            "rejected": 3,
            "shortfall": 19,
            "rejection_reasons": {"Duplicate strategy": 2},
            "allocation": {"new": 1},
        }
    )
    assert summary["accepted"] == 1
    assert summary["rejection_reasons"]["Duplicate strategy"] == 2
    assert 60 in summary["frames_available"]