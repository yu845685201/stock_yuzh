"""A-H 汇率读取需遵守锚定日及严格模式可知时刻。"""
from datetime import datetime, timezone
from decimal import Decimal

from src.analysis.data_domain import OverseasDomain, FX_HKDCNY_KEY
from src.review.aggregator import ReviewAggregator


class Reader:
    def __init__(self, cutoff=None):
        self.input_cutoff_at = cutoff
        self.rows = [
            ('20261201', Decimal('0.8000'), datetime(2026, 12, 1, tzinfo=timezone.utc)),
            ('20261202', Decimal('0.8100'), None),
            ('20261203', Decimal('0.8200'), datetime(2026, 12, 10, tzinfo=timezone.utc)),
            ('20261204', Decimal('0.8300'), datetime(2026, 12, 4, tzinfo=timezone.utc)),
        ]

    def _query(self, sql, params=None):
        if "market_code = 'fx_shkdcny'" not in sql:
            return []
        rows = list(self.rows)
        if 'trade_date <= %s' in sql:
            rows = [r for r in rows if r[0] <= params[0]]
        if 'observed_at IS NOT NULL' in sql and 'observed_at <= %s' in sql:
            rows = [r for r in rows if r[2] is not None and r[2] <= params[1]]
        rows.sort(reverse=True)
        if not rows:
            return []
        return [(rows[0][1],)] if sql.lstrip().startswith('SELECT close ') else [rows[0][:2]]


def get_fx(reader, day):
    chain_fx = OverseasDomain()._env_extras(reader, day)[FX_HKDCNY_KEY]
    agg = ReviewAggregator(reader, {'review_sync': {'overseas_kline_stocks': [
        {'code': 'hk00700', 'name': 'test', 'a_code': 'sz.000001'}]}})
    report = agg._ah_mapping(day)
    return chain_fx, report['fx'], report['fx_date']


def test_research_mode_uses_latest_quote_at_or_before_anchor():
    assert get_fx(Reader(), '20261203') == (0.82, 0.82, '20261203')


def test_cutoff_excludes_future_backfill_and_unknown_observation():
    cutoff = datetime(2026, 12, 3, 10, tzinfo=timezone.utc)
    assert get_fx(Reader(cutoff), '20261203') == (0.8, 0.8, '20261201')


def test_cutoff_without_proven_eligible_quote_returns_missing():
    cutoff = datetime(2026, 11, 30, 10, tzinfo=timezone.utc)
    assert get_fx(Reader(cutoff), '20261203') == (None, None, None)
