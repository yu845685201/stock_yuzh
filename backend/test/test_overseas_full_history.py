"""外围指数/A50 历史获取分页与数据可信度测试。"""
import sys
from decimal import Decimal
from pathlib import Path

import pytest

sys.path.insert(0, str(Path(__file__).resolve().parents[1]))
from src.data_sources.overseas_full_history import OverseasFullHistorySource


def row(day, close):
    return {'trade_date': day, 'close': close}


def source_with_pages(pages):
    src = object.__new__(OverseasFullHistorySource)
    class FakeIfzq:
        def fetch_daily(self, code, start=None, end=None, count=0):
            assert start is None and count == 800
            return pages[end]
    src.ifzq = FakeIfzq()
    return src


def test_pagination_and_boundary_previous_close():
    src = source_with_pages({
        '2026-12-09': {'rows': [row('20261208', 100), row('20261209', 110)], 'skipped_rows': 0},
        '2026-12-07': {'rows': [row('20261204', 90), row('20261207', 95)], 'skipped_rows': 0},
    })
    result = src.fetch_daily('usIXIC', '20261207', '20261209')
    assert [x['trade_date'] for x in result] == ['20261207', '20261208', '20261209']
    assert result[0]['change_pct'] == Decimal('5.5556')
    assert result[-1]['change_pct'] == Decimal('10.0000')


def test_full_history_until_explicit_empty():
    src = source_with_pages({
        '2026-12-09': {'rows': [row('20261208', 100)], 'skipped_rows': 0},
        '2026-12-07': {'rows': [row('20261207', 90)], 'skipped_rows': 0},
        '2026-12-06': {'rows': [], 'skipped_rows': 0},
    })
    result = src.fetch_daily('hkHSI', end_date='20261209')
    assert [x['trade_date'] for x in result] == ['20261207', '20261208']
    assert result[0]['change_pct'] is None
    assert result[1]['change_pct'] == Decimal('11.1111')


@pytest.mark.parametrize('bad', [
    {'rows': [row('20261209', 100), row('20261208', 101)], 'skipped_rows': 0},
    {'rows': [row('20261208', 100), row('20261208', 101)], 'skipped_rows': 0},
    {'rows': [row('20261210', 100)], 'skipped_rows': 0},
    {'rows': [row('20261208', 0)], 'skipped_rows': 0},
    {'rows': [row('20261208', 100)], 'skipped_rows': 1},
])
def test_bad_pages_fail_closed(bad):
    src = source_with_pages({'2026-12-09': bad})
    with pytest.raises(ValueError):
        src.fetch_daily('usDJI', '20261201', '20261209')


def test_a50_full_history_and_validation():
    src = object.__new__(OverseasFullHistorySource)
    class FakeSina:
        def get_text(self, url, params):
            assert params == {'symbol': 'CHA50CFD'}
            return 'var t=([{"date":"2026-12-07","close":"100"},{"date":"2026-12-08","close":"105"}])'
        @staticmethod
        def parse_global_futures_daily(text):
            return [row('20261207', 100), row('20261208', 105)]
    src.sina = FakeSina()
    out = src.fetch_daily('CHA50CFD', '20261208', '20261209')
    assert out == [{'trade_date': '20261208', 'close': Decimal('105'), 'change_pct': Decimal('5.0000'), 'source': 'sina_futures'}]


def test_a50_rejects_silently_skipped_rows():
    src = object.__new__(OverseasFullHistorySource)
    class FakeSina:
        def get_text(self, url, params):
            return 'var t=([{"date":"2026-12-07","close":"bad"}])'
        def parse_global_futures_daily(self, text):
            return []
    src.sina = FakeSina()
    with pytest.raises(ValueError):
        src.fetch_daily('CHA50CFD', end_date='20261209')
