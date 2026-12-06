"""Reject stale or drifted research signals on the live execution path only."""
import os


def live_entry_limits():
    return {
        "max_signal_age": float(os.environ.get("LIVE_ENTRY_MAX_SIGNAL_AGE", "30")),
        "max_price_drift_pct": float(os.environ.get("LIVE_ENTRY_MAX_PRICE_DRIFT_PCT", "0.01")),
    }


def quote_price(quote):
    if not isinstance(quote, dict):
        return None
    for key in ("price", "last", "mark", "bid"):
        value = quote.get(key)
        if value is not None:
            try:
                price = float(value)
            except (TypeError, ValueError):
                continue
            if price > 0:
                return price
    return None


def reject_live_entry(signal_row, quote, now):
    """Return a rejection reason string, or None if the signal may proceed."""
    limits = live_entry_limits()
    age = float(now) - float(signal_row["entry_ts"])
    if age < 0:
        return "future_signal"
    if age > limits["max_signal_age"]:
        return "stale_signal"
    entry = float(signal_row["entry"])
    if entry <= 0:
        return "invalid_entry_reference"
    price = quote_price(quote)
    if price is None:
        return "invalid_quote"
    drift = abs(price - entry) / entry
    if drift > limits["max_price_drift_pct"]:
        return "price_drift"
    return None