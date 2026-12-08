"""Observation-only market dimensions; never changes candidate predicates."""

from .contracts import data


def build_market_state(agg):
    sent = data(agg.get("sentiment"))
    cycle = sent.get("cycle") or {}
    return {
        "breadth": agg.get("coverage") or {},
        "relay": data(agg.get("money_effect")),
        "trend": data(agg.get("volume_price")),
        "rule_is_fallback": cycle.get("position") == "回暖/震荡",
        "rule_state": cycle.get("position"),
        "observation_only": True,
    }
