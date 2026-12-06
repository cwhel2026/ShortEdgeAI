"""Explicit validation helpers for AI strategy discovery and batch reporting."""
from factory import FRAMES, FEATURES, validate


def validate_candidate_spec(spec):
    """Validate a strategy spec; raises ValueError on contract violations."""
    return validate(spec)


def rule_units(spec):
    """Collect feature@frame keys required by a spec."""
    units = set()
    groups = list(spec["entries"].values())
    for stages in spec.get("sequence", {}).values():
        groups.extend(stages)
    for rules in groups:
        for rule in rules:
            units.add((rule["feature"], rule["frame"]))
    return units


def summarize_architect_batch(result):
    """Normalize architect.generate result for dashboards and tests."""
    if not isinstance(result, dict):
        raise ValueError("Invalid architect result")
    reasons = result.get("rejection_reasons") or {}
    if not isinstance(reasons, dict):
        reasons = {}
    return {
        "status": result.get("status", "unknown"),
        "requested": int(result.get("requested") or 0),
        "accepted": len(result.get("accepted_ids") or []),
        "rejected": int(result.get("rejected") or 0),
        "shortfall": int(result.get("shortfall") or 0),
        "allocation": result.get("allocation") or {},
        "rejection_reasons": {str(k): int(v) for k, v in reasons.items()},
        "frames_available": sorted(FRAMES),
        "feature_count": len(FEATURES),
    }