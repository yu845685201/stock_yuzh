"""外围历史补缺：来源日期、禁止覆盖、数据质量和失败上报。"""
from contextlib import contextmanager
from decimal import Decimal
from datetime import datetime, timezone
from zoneinfo import ZoneInfo

from src.sync.overseas_market_backfill import OverseasMarketBackfill


class DB:
    def __init__(self, source=(), existing=()):
        self.source = list(source)
        self.existing = set(existing)
        self.inserts = []
        self.commits = 0
        self.rollbacks = 0

    def execute_query(self, sql, params):
        return self.source

    @contextmanager
    def get_connection(self):
        yield self

    def cursor(self):
        return Cursor(self)

    def commit(self):
        self.commits += 1

    def rollback(self):
        self.rollbacks += 1


class Cursor:
    def __init__(self, db):
        self.db = db
        self.rowcount = 0

    def __enter__(self):
        return self

    def __exit__(self, *args):
        return False

    def execute(self, sql, params):
        if sql.lstrip().startswith('SELECT'):
            self.values = [(day,) for day in self.db.existing]
        else:
            assert 'ON CONFLICT (trade_date, market_code) DO NOTHING' in sql
            self.db.inserts.append(params)
            self.rowcount = 1

    def fetchall(self):
        return self.values


def test_existing_rows_are_preserved_and_new_rows_carry_provenance():
    db = DB([
        {'trade_date': '20261201', 'close': Decimal('10'), 'source': 'ifzq'},
        {'trade_date': '20261202', 'close': Decimal('11'), 'source': 'ifzq'},
    ], existing={'20261201'})
    class Index:
        def fetch_daily(self, code, start, end):
            return [dict(trade_date='20261202', close=Decimal('11'), source='ifzq')]
    result = OverseasMarketBackfill(db, index_source=Index()).run('20261201', '20261202', ['gb_dji'])
    assert result['success']
    assert result['markets']['gb_dji']['existing'] == 1
    assert result['markets']['gb_dji']['inserted'] == 1
    assert len(db.inserts) == 1
    day, code, _, close, pct, observed, source, kind = db.inserts[0]
    assert (day, code, close, pct, source, kind) == ('20261202', 'gb_dji', Decimal('11'), None, 'ifzq', 'historical_close')
    assert observed.tzinfo is not None


def test_forex_missing_source_or_data_is_not_reported_as_success():
    db = DB()
    result = OverseasMarketBackfill(db).run('20261201', '20261202', ['fx_shkdcny'])
    assert not result['success']
    assert result['markets']['fx_shkdcny']['status'] == 'error'
    assert '未配置' in result['markets']['fx_shkdcny']['error']
    assert not db.inserts


def test_conflicting_source_values_are_rejected_before_write():
    db = DB([
        {'trade_date': '20261201', 'close': 10, 'source': 'ifzq'},
        {'trade_date': '20261201', 'close': 11, 'source': 'ifzq'},
    ])
    result = OverseasMarketBackfill(db).run('20261201', '20261202', ['gb_ixic'])
    assert not result['success']
    assert '不同收盘价' in result['markets']['gb_ixic']['error']
    assert not db.inserts


def test_fx_source_and_dry_run_never_write():
    db = DB()
    class Fx:
        def fetch_daily(self, code, start, end):
            return [{'trade_date': '20261201', 'close': Decimal('0.92'), 'change_pct': Decimal('0.1')}]
    result = OverseasMarketBackfill(db, Fx()).run('20261201', '20261201', ['fx_shkdcny'], dry_run=True)
    assert result['success'] and result['markets']['fx_shkdcny']['missing'] == 1
    assert not db.inserts and db.commits == 0


def test_ongoing_market_day_is_never_treated_as_history():
    today_us = datetime.now(timezone.utc).astimezone(ZoneInfo('America/New_York')).strftime('%Y%m%d')
    db = DB([{'trade_date': today_us, 'close': 10, 'source': 'ifzq'}])
    result = OverseasMarketBackfill(db).run(today_us, today_us, ['gb_dji'])
    assert result['markets']['gb_dji']['status'] == 'not_due'
    assert not db.inserts


def test_failed_history_source_is_partial_even_when_local_rows_exist():
    class Index:
        def fetch_daily(self, code, start, end):
            raise RuntimeError('不可用')
    db = DB([{'trade_date': '20261201', 'close': 10, 'source': 'ifzq'}])
    result = OverseasMarketBackfill(db, index_source=Index()).run('20261201', '20261201', ['gb_dji'])
    assert not result['success']
    assert result['markets']['gb_dji']['status'] == 'partial'
    assert '不可用' in result['markets']['gb_dji']['error']
    assert len(db.inserts) == 1


def test_history_start_before_provider_first_row_is_not_a_false_failure():
    class Index:
        def fetch_daily(self, code, start, end):
            return [{'trade_date': '20261202', 'close': 11, 'change_pct': Decimal('1.25'), 'source': 'ifzq'}]
    db = DB([{'trade_date': '20261202', 'close': 12, 'source': 'ifzq'}])
    result = OverseasMarketBackfill(db, index_source=Index()).run('19000101', '20261202', ['gb_dji'])
    assert result['success']
    assert result['markets']['gb_dji']['source_first_date'] == '20261202'
    assert db.inserts[0][3] == Decimal('11')  # 实际历史源优先于本地旧行
    assert db.inserts[0][4] == Decimal('1.25')
