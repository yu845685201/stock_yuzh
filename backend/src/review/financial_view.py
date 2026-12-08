"""Calculation identity controls labels and zero-sample explanations."""

from collections import Counter

CALCULATION_DISPLAY_SPEC = {
    "pe_deducted_annualized": "单季扣非年化 PE（最新单季扣非净利×4）",
    "pe_deducted_missing": "单季扣非年化 PE（最新单季扣非净利×4）",
}


def missing_reason(row):
    getter = row.get if isinstance(row, dict) else lambda k, d=None: getattr(row, k, d)
    value = getter("annualized_pe")
    if value is not None and value > 0:
        return "CALCULABLE_POSITIVE"
    reason = str(getter("annualized_reason") or getter("reason") or getter("calculation_id") or "")
    if any(x in reason for x in ("非正", "亏损", "为零")):
        return "NEGATIVE_OR_ZERO_PROFIT"
    if "市值" in reason:
        return "NO_MARKET_VALUE"
    if "相邻" in reason or "期不足" in reason:
        return "MISSING_ADJACENT_QUARTER"
    if "重述" in reason:
        return "RESTATEMENT_CONFLICT"
    if "扣非" in reason or "deducted_missing" in reason:
        return "MISSING_DEDUCTED_FIELD"
    if value is not None and value <= 0:
        return "NEGATIVE_OR_ZERO_PROFIT"
    return "INSUFFICIENT_FINANCIAL_DATA"


def summarize_reasons(valuation_map):
    return dict(Counter(missing_reason(x) for x in valuation_map.values()))


def format_years(value):
    return ">100年（按当前历史增速难以消化）" if value is not None and value > 100 else value
