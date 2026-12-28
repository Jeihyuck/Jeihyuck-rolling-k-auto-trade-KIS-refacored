"""Keep PB1 entry outcome distinct from the whole tick's order activity."""
from collections.abc import Mapping


def classify_run_trade_activity(status, buy_summary, sell_summary, *, eligible):
    def count(summary, key):
        value = summary.get(key) if isinstance(summary, Mapping) else None
        return value if type(value) is int and value >= 0 else None

    counts = {
        "buy_orders_requested": count(buy_summary, "buy_orders_requested"),
        "buy_orders_ack": count(buy_summary, "buy_orders_ack"),
        "buy_fills_confirmed": count(buy_summary, "buy_fills_confirmed"),
        "sell_orders_requested": count(sell_summary, "sell_orders_requested"),
        "sell_orders_ack": count(sell_summary, "sell_orders_ack"),
        "sell_fills_confirmed": count(sell_summary, "sell_fills_confirmed"),
    }
    observed = [counts[k] for k in counts if k.endswith("_ack") or k.endswith("_confirmed")]
    if not eligible:
        activity = "NOT_ELIGIBLE"
    elif any(v is not None and v > 0 for v in observed):
        activity = "CONFIRMED_ORDER_ACTIVITY"
    elif any(v is not None and v > 0 for v in counts.values()):
        activity = "ATTEMPT_ONLY"
    elif all(v == 0 for v in counts.values()):
        activity = "NO_ORDER_ACTIVITY"
    else:
        activity = "UNKNOWN"
    if activity == "CONFIRMED_ORDER_ACTIVITY" and status in {
        "OK_NO_TRADE", "NO_TRADE", "OK_NO_CANDIDATES",
    }:
        status = "OK"
    return status, activity, counts
