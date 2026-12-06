"""Shared feature dependency helpers for forward strategy evaluation."""


class FeatureDependencyGraph:
    """Compute indicator dependencies once per routed candidate batch."""

    @staticmethod
    def union(required_sets):
        out = set()
        for item in required_sets:
            out |= item
        return out

    @staticmethod
    def missing(required, features):
        return {key for key in required if key not in features}

    @staticmethod
    def missing_labels(required, features):
        return {f"{feature}@{frame}s" for feature, frame in FeatureDependencyGraph.missing(required, features)}

    @staticmethod
    def frames_ready(required, features, ts):
        """True when every required frame has a fresh completed bar for ts."""
        for _feature, frame in required:
            end = features.get(("_bar_end", frame), -1)
            if end < 0 or ts < end or ts - end >= frame:
                return False
        return True