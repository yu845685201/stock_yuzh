"""新浪外汇历史日线解析、日期和前收口径。"""
import json
from decimal import Decimal
import pytest

from src.data_sources.sina_forex_history_source import SinaForexHistorySource


def source(text):
    src = SinaForexHistorySource({'review_sync': {'sina_interval': 0}})
    src.get_text = lambda *a, **kw: text
    return src


def payload(value):
    return '/*<script>location.href="//sina.com";</script>*/\nvar a=(' + json.dumps(value) + ');'


def test_parses_ohlc_and_computes_change_before_window_filter():
    src = source(payload('2026-12-03,6.6,6.5,6.7,6.6,|2026-12-04,6.6,6.5,6.8,6.666,|2026-12-07,6.6,6.5,6.8,6.7'))
    assert src.fetch_daily('fx_susdcny', '20261204', '20261204') == [
        {'trade_date': '20261204', 'close': Decimal('6.666'), 'change_pct': Decimal('1.0000')}]


def test_empty_payload_differs_from_bad_responses():
    assert source(payload('')).fetch_daily('fx_shkdcny') == []
    for bad in ('', '<html>bad gateway</html>', 'var a=(null);', payload('2026-02-30,1,1,1,1')):
        with pytest.raises(ValueError):
            source(bad).fetch_daily('fx_shkdcny')


def test_invalid_prices_and_duplicate_dates_are_rejected():
    for raw in ('2026-12-01,1,1,2,NaN', '2026-12-01,1,1,2,0',
                '2026-12-01,1,1,2,1|2026-12-01,1,1,2,1'):
        with pytest.raises(ValueError):
            source(payload(raw)).fetch_daily('fx_susdcnh')


def test_arguments_and_no_historical_previous_close():
    src = source(payload('2026-12-01,1,0.9,1.1,1.05'))
    assert src.fetch_daily('fx_susdcny')[0]['change_pct'] is None
    for args in [('bad', None, None), ('fx_susdcny', '20261209', '20261201'),
                 ('fx_susdcny', '20261301', None)]:
        with pytest.raises(ValueError):
            src.fetch_daily(*args)


def test_request_failure_propagates_and_is_not_treated_as_no_data():
    src = source('')
    def fail(*args, **kwargs):
        raise TimeoutError('request timed out')
    src.get_text = fail
    with pytest.raises(TimeoutError):
        src.fetch_daily('fx_susdcny')
