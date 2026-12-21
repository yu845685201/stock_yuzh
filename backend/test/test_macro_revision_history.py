"""宏观指标修订历史回归：仅使用连接私有的 PostgreSQL 临时表。"""
import os
import sys
from contextlib import contextmanager
from decimal import Decimal
from pathlib import Path

import pytest

BACKEND = Path(__file__).resolve().parent.parent
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from src.database.dao_review_sync import ReviewDaoMixin


@pytest.fixture
def macro_dao():
    dsn = os.environ.get('MACRO_REVISION_TEST_DSN')
    if not dsn:
        pytest.skip('需要显式设置 MACRO_REVISION_TEST_DSN 以运行 PostgreSQL 临时表回归测试')
    import psycopg2

    conn = psycopg2.connect(dsn)
    with conn.cursor() as cursor:
        cursor.execute('''CREATE TEMP TABLE macro_indicator_daily (
            trade_date varchar(8) NOT NULL, indicator_code varchar(30) NOT NULL,
            value numeric(24,6), unit varchar(20), period varchar(20), source varchar(30),
            stat_period varchar(8), published_at timestamptz, first_observed_at timestamptz,
            last_revised_at timestamptz, availability_basis varchar(32),
            update_time timestamptz DEFAULT now(), PRIMARY KEY (trade_date, indicator_code)
        ) ON COMMIT PRESERVE ROWS''')
        cursor.execute('''CREATE TEMP TABLE macro_indicator_revision (
            revision_id bigserial PRIMARY KEY, indicator_code varchar(30) NOT NULL,
            trade_date varchar(8) NOT NULL, stat_period varchar(8), old_value numeric(24,6),
            new_value numeric(24,6), old_observed_at timestamptz,
            revised_at timestamptz NOT NULL, source varchar(30)
        ) ON COMMIT PRESERVE ROWS''')
    conn.commit()

    class TestDao(ReviewDaoMixin):
        @contextmanager
        def get_connection(self):
            yield conn

    yield TestDao(), conn
    conn.close()


def row(value, **changes):
    data = dict(trade_date='20261101', indicator_code='CPI_YOY', value=value,
                unit='%', period='month', source='test', stat_period='202610',
                published_at=None, first_observed_at='2026-11-09T01:00:00+00:00',
                availability_basis='system_observed')
    data.update(changes)
    return data


def test_macro_revision_insert_unchanged_and_change(macro_dao):
    dao, conn = macro_dao
    dao.upsert_macro_indicators([row(Decimal('1.2'))])
    dao.upsert_macro_indicators([row(Decimal('1.2'), first_observed_at='2026-11-10T01:00:00+00:00')])
    with conn.cursor() as c:
        c.execute('SELECT count(*) FROM macro_indicator_revision')
        assert c.fetchone()[0] == 0
        c.execute('SELECT first_observed_at, last_revised_at FROM macro_indicator_daily')
        first_seen, revised = c.fetchone()
        assert revised is None

    dao.upsert_macro_indicators([row(Decimal('1.4'), first_observed_at='2026-11-11T01:00:00+00:00')])
    with conn.cursor() as c:
        c.execute('SELECT value, first_observed_at, last_revised_at FROM macro_indicator_daily')
        latest, observed_after, revised = c.fetchone()
        assert (latest, observed_after) == (Decimal('1.4'), first_seen)
        assert revised is not None
        c.execute('SELECT indicator_code, trade_date, stat_period, old_value, new_value, old_observed_at, source FROM macro_indicator_revision')
        assert c.fetchall() == [('CPI_YOY', '20261101', '202610', Decimal('1.2'), Decimal('1.4'), first_seen, 'test')]


def test_macro_revision_rolls_back_with_batch_failure(macro_dao):
    dao, conn = macro_dao
    dao.upsert_macro_indicators([row(Decimal('1.2'))])
    with pytest.raises(Exception):
        dao.upsert_macro_indicators([row(Decimal('1.4')), row('not-a-number', indicator_code='PPI_YOY')])
    with conn.cursor() as c:
        c.execute('SELECT value FROM macro_indicator_daily WHERE indicator_code = %s', ('CPI_YOY',))
        assert c.fetchone()[0] == Decimal('1.2')
        c.execute('SELECT count(*) FROM macro_indicator_revision')
        assert c.fetchone()[0] == 0


def test_macro_revision_uses_stored_numeric_precision(macro_dao):
    """数据库舍入后值未变化时，不应凭输入小数位产生伪修订。"""
    dao, conn = macro_dao
    dao.upsert_macro_indicators([row(Decimal('1.000000'))])
    dao.upsert_macro_indicators([row(Decimal('1.0000004'))])
    with conn.cursor() as c:
        c.execute('SELECT value, last_revised_at FROM macro_indicator_daily')
        assert c.fetchone() == (Decimal('1.000000'), None)
        c.execute('SELECT count(*) FROM macro_indicator_revision')
        assert c.fetchone()[0] == 0


def test_macro_revision_records_multiple_changes_and_null_values(macro_dao):
    dao, conn = macro_dao
    dao.upsert_macro_indicators([row(None)])
    dao.upsert_macro_indicators([row(Decimal('1.1')), row(Decimal('1.3')), row(None)])
    with conn.cursor() as c:
        c.execute('SELECT old_value, new_value FROM macro_indicator_revision ORDER BY revision_id')
        assert c.fetchall() == [(None, Decimal('1.1')), (Decimal('1.1'), Decimal('1.3')), (Decimal('1.3'), None)]
        c.execute('SELECT value FROM macro_indicator_daily')
        assert c.fetchone() == (None,)
