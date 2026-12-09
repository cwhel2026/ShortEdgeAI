"""Strategy registry routing index for forward paper evaluation."""
import json
from collections import defaultdict


def rule_features(spec):
    """All (feature, frame) keys required by entries and sequence stages."""
    groups = list(spec["entries"].values())
    for stages in spec.get("sequence", {}).values():
        groups.extend(stages)
    return {(r["feature"], r["frame"]) for group in groups for r in group}


def spec_frames(spec):
    frames = {r["frame"] for group in spec["entries"].values() for r in group}
    for stages in spec.get("sequence", {}).values():
        for group in stages:
            frames.update(r["frame"] for r in group)
    return frames


def entry_sides(spec):
    direction = spec["direction"]
    if direction == "both":
        return frozenset(("long", "short"))
    return frozenset((direction,))


def market_allowed(spec, symbol, market_ranks):
    mode = spec.get("execution", {}).get("market", "all")
    if mode == "all":
        return True
    if mode == "pump_swings":
        return symbol in (market_ranks or {}).get("pump_swings", [])
    for key in ("gainers", "losers", "volume"):
        if mode.startswith(key):
            limit = int(mode[len(key) :])
            return symbol in (market_ranks or {}).get(key, [])[:limit]
    return False


class StrategyRoutingIndex:
    """In-memory index over active forward strategies."""

    def __init__(self):
        self.specs = {}
        self.frames = {}
        self.features = {}
        self.sides = {}
        self.by_frame = defaultdict(set)
        self.by_feature = defaultdict(set)

    @classmethod
    def from_rows(cls, rows):
        """rows: iterable of (id, spec dict) or (id, definition json str)."""
        index = cls()
        for row in rows:
            if len(row) == 2:
                strategy_id, payload = row
                spec = json.loads(payload) if isinstance(payload, str) else payload
            else:
                strategy_id, spec = row[0], json.loads(row[1])
            index.add(strategy_id, spec)
        return index

    @classmethod
    def from_catalog(cls, catalog):
        """catalog: id -> (spec, frames_tuple) as built by DynamicWorker."""
        index = cls()
        for strategy_id, (spec, _) in catalog.items():
            index.add(strategy_id, spec)
        return index

    def add(self, strategy_id, spec):
        self.specs[strategy_id] = spec
        frames = spec_frames(spec)
        features = rule_features(spec)
        self.frames[strategy_id] = frames
        self.features[strategy_id] = features
        self.sides[strategy_id] = entry_sides(spec)
        for frame in frames:
            self.by_frame[frame].add(strategy_id)
        for key in features:
            self.by_feature[key].add(strategy_id)

    def candidate_ids(self, changed_frames):
        if not changed_frames:
            return set()
        out = set()
        for frame in changed_frames:
            out |= self.by_frame.get(frame, set())
        return out

    def required_features(self, strategy_ids):
        needed = set()
        for strategy_id in strategy_ids:
            needed |= self.features.get(strategy_id, set())
        return needed

    def route(self, symbol, changed_frames, market_ranks):
        """Eligible strategy ids for a symbol after frame change and market filter."""
        routed = set()
        for strategy_id in self.candidate_ids(changed_frames):
            spec = self.specs[strategy_id]
            if market_allowed(spec, symbol, market_ranks):
                routed.add(strategy_id)
        return routed