"""Daily evidence model; observability does not imply queue execution."""

import math


def execution_status(bar, invalidation=None):
    if not bar:
        return "INSUFFICIENT_EXECUTION_DATA", "MISSING_RAW_PRICE"
    if bar.get("volume") is not None and float(bar["volume"]) == 0:
        return "NOT_TRADABLE", "NO_TRADE"
    keys = ("raw_open", "raw_high", "raw_low", "raw_close")
    if any(
        bar.get(k) is None or not math.isfinite(float(bar[k])) or float(bar[k]) <= 0 for k in keys
    ):
        return "INSUFFICIENT_EXECUTION_DATA", "MISSING_RAW_PRICE"
    if invalidation is not None and float(bar["raw_open"]) < invalidation:
        return "NOT_TRADABLE", "GAP_BEYOND_INVALIDATION"
    if not bar.get("limit_rule_version"):
        return "INSUFFICIENT_EXECUTION_DATA", "UNKNOWN_PRICE_LIMIT"
    if bar.get("limit_up_price") is not None and all(
        abs(float(bar[k]) - float(bar["limit_up_price"])) < 1e-8 for k in keys
    ):
        return "NOT_TRADABLE", "ONE_PRICE_LIMIT_UP_CONSERVATIVE"
    if invalidation is not None and float(bar["raw_low"]) <= invalidation:
        return "INSUFFICIENT_EXECUTION_DATA", "INTRADAY_ORDER_UNKNOWN"
    return "OBSERVABLE", None
