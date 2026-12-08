"""盘后日频对账与下游联动补齐（ReviewReconcileManager）单测"""

import pytest

from src.sync.review_reconcile_manager import ReviewReconcileManager


class FakeReconcileDB:
    """可变的内存库桩：模拟日K补修、资金流补采、估值重算、情绪表重算前后状态变化"""

    def __init__(self, kline_by_day, mf_missing_by_day, val_missing_by_day, sentiment_days):
        self.kline_by_day = {d: list(rows) for d, rows in kline_by_day.items()}
        self.mf_missing_by_day = {d: list(codes) for d, codes in mf_missing_by_day.items()}
        self.val_missing_by_day = {d: list(codes) for d, codes in val_missing_by_day.items()}
        self.sentiment_days = set(sentiment_days)

    def fetch_all(self, sql, params=None):
        if 'FROM his_kline_day' in sql:
            return list(self.kline_by_day.get(params[0], []))
        return []

    def fetch_missing_money_flow_codes(self, trade_date):
        return list(self.mf_missing_by_day.get(trade_date, []))

    def fetch_missing_valuation_codes(self, trade_date):
        return list(self.val_missing_by_day.get(trade_date, []))

    def fetch_sentiment_row(self, trade_date):
        return {'trade_date': trade_date} if trade_date in self.sentiment_days else None

    def execute_query(self, sql, params=None):
        if 'MAX(trade_date)' in sql:
            latest = max(self.kline_by_day.keys()) if self.kline_by_day else None
            return [{'d': latest}]
        return []


class FakeOfficialSource:
    def __init__(self, packages):
        self.packages = packages

    def fetch_daily_package(self, ymd):
        pkg = self.packages.get(ymd)
        if pkg is None:
            raise ValueError(f'{ymd} 未发布')
        return pkg


def _make_manager(db, packages):
    m = ReviewReconcileManager.__new__(ReviewReconcileManager)
    m.config_manager = None
    m.config = {}
    m.db = db
    m.official_source = FakeOfficialSource(packages)
    return m


def _pkg_20261126():
    return [
        # 正常股
        {'market': 'sh', 'code': '600519', 'name': '贵州茅台',
         'close': 1500.0, 'volume': 1000000, 'amount': 1.5e9},
        # 成交量低报股
        {'market': 'sz', 'code': '000510', 'name': '新金路',
         'close': 7.10, 'volume': 46209651, 'amount': 327449120.0},
        # 创业板漏采股（有成交）
        {'market': 'sz', 'code': '300750', 'name': '宁德时代',
         'close': 200.0, 'volume': 5000000, 'amount': 1.0e9},
        # 停牌无成交股（不计入必补缺口）
        {'market': 'sz', 'code': '300001', 'name': '停牌股',
         'close': 10.0, 'volume': 0, 'amount': 0.0},
    ]


def test_audit_only_reports_all_gaps_without_mutating(monkeypatch):
    monkeypatch.setattr('src.sync.review_reconcile_manager.write_review_report',
                        lambda *a, **k: None)
    db = FakeReconcileDB(
        kline_by_day={
            '20261126': [
                {'ts_code': 'sh.600519', 'stock_code': '600519', 'raw_close': 1500.0,
                 'volume': 1000000.0, 'amount': 1.5e9},
                {'ts_code': 'sz.000510', 'stock_code': '000510', 'raw_close': 7.10,
                 'volume': 231300.0, 'amount': 327449120.0},
            ],
        },
        mf_missing_by_day={'20261126': ['sz.000510']},
        val_missing_by_day={'20261126': ['sz.000510']},
        sentiment_days={'20261126'},
    )
    mgr = _make_manager(db, {'20261126': _pkg_20261126()})
    res = mgr.execute(trade_date='20261126', apply=False)

    assert res['success'] is True
    assert res['clean'] is False
    before = res['days']['20261126']['before']
    assert before['missing_traded_sh_sz'] == ['sz.300750']
    assert before['missing_untraded'] == ['sz.300001']
    assert before['volume_diff_codes'] == ['sz.000510']
    assert before['missing_money_flow'] == ['sz.000510']
    assert before['missing_valuation'] == ['sz.000510']
    assert res['days']['20261126']['actions'] == {}


def test_apply_repairs_kline_then_money_flow_valuation_sentiment(monkeypatch):
    monkeypatch.setattr('src.sync.review_reconcile_manager.write_review_report',
                        lambda *a, **k: None)
    db = FakeReconcileDB(
        kline_by_day={
            '20261125': [
                {'ts_code': 'sh.600519', 'stock_code': '600519', 'raw_close': 1490.0,
                 'volume': 900000.0, 'amount': 1.34e9},
            ],
            '20261126': [
                {'ts_code': 'sh.600519', 'stock_code': '600519', 'raw_close': 1500.0,
                 'volume': 1000000.0, 'amount': 1.5e9},
                {'ts_code': 'sz.000510', 'stock_code': '000510', 'raw_close': 7.10,
                 'volume': 231300.0, 'amount': 327449120.0},
            ],
        },
        mf_missing_by_day={'20261125': ['sh.600519'], '20261126': ['sz.000510']},
        val_missing_by_day={'20261125': ['sh.600519'], '20261126': ['sz.000510']},
        sentiment_days={'20261125', '20261126'},
    )
    pkgs = {
        '20261125': [
            {'market': 'sh', 'code': '600519', 'name': '贵州茅台',
             'close': 1490.0, 'volume': 900000, 'amount': 1.34e9},
        ],
        '20261126': _pkg_20261126(),
    }
    mgr = _make_manager(db, pkgs)
    called = {'kline': [], 'mf': [], 'val': [], 'sent': []}

    def fake_kline(ymd, ts_codes, save_to_csv=False):
        called['kline'].append((ymd, list(ts_codes)))
        # 模拟修复 sz.000510 成交量并补齐 sz.300750，同时新增 sz.300750 的资金流/估值缺口
        db.kline_by_day[ymd] = [
            {'ts_code': 'sh.600519', 'stock_code': '600519', 'raw_close': 1500.0,
             'volume': 1000000.0, 'amount': 1.5e9},
            {'ts_code': 'sz.000510', 'stock_code': '000510', 'raw_close': 7.10,
             'volume': 46209600.0, 'amount': 327449120.0},
            {'ts_code': 'sz.300750', 'stock_code': '300750', 'raw_close': 200.0,
             'volume': 5000000.0, 'amount': 1.0e9},
        ]
        db.mf_missing_by_day[ymd] = ['sz.000510', 'sz.300750']
        db.val_missing_by_day[ymd] = ['sz.000510', 'sz.300750']
        return {'success': True, 'db_rows': 2, 'failed_stocks': 0}

    def fake_mf(ymd, codes):
        called['mf'].append((ymd, list(codes)))
        db.mf_missing_by_day[ymd] = []
        return {'success': True, 'stats': {'stocks_ok': len(codes), 'stocks_failed': 0, 'rows': len(codes)}}

    def fake_val(ymd):
        called['val'].append(ymd)
        db.val_missing_by_day[ymd] = []
        return {'success': True, 'stats': {'rows': len(db.kline_by_day[ymd])}}

    def fake_sent(start_date, end_date):
        called['sent'].append((start_date, end_date))
        db.sentiment_days.add(start_date)
        db.sentiment_days.add(end_date)
        return {'success': True, 'stats': {'days_done': 1, 'rows': 1}}

    mgr._repair_sh_sz_kline = fake_kline
    mgr._repair_money_flow = fake_mf
    mgr._recompute_valuation = fake_val
    mgr._recompute_sentiment = fake_sent

    res = mgr.execute(trade_date='20261125,20261126', apply=True)

    assert res['success'] is True
    assert res['clean'] is True
    # 11-25 无需修日K，仅补资金流与估值
    assert called['kline'] == [('20261126', ['sz.000510', 'sz.300750'])]
    # 11-26 资金流是在日K补完后重新扫描的，因此同时覆盖原缺口 sz.000510 与新补齐的 sz.300750
    assert called['mf'] == [
        ('20261125', ['sh.600519']),
        ('20261126', ['sz.000510', 'sz.300750']),
    ]
    assert called['val'] == ['20261125', '20261126']
    # 仅 11-26 日K有变动，情绪级联从 20261126 算至最新日
    assert called['sent'] == [('20261126', '20261126')]
    assert res['days']['20261125']['after']['clean'] is True
    assert res['days']['20261126']['after']['clean'] is True


def test_unpublished_package_degrades_gracefully(monkeypatch):
    monkeypatch.setattr('src.sync.review_reconcile_manager.write_review_report',
                        lambda *a, **k: None)
    db = FakeReconcileDB(
        kline_by_day={
            '20261127': [
                {'ts_code': 'sh.600519', 'stock_code': '600519', 'raw_close': 1510.0,
                 'volume': 1000000.0, 'amount': 1.5e9},
            ],
        },
        mf_missing_by_day={'20261127': []},
        val_missing_by_day={'20261127': []},
        sentiment_days={'20261127'},
    )
    mgr = _make_manager(db, {})  # 20261127 包未发布 (404)
    res = mgr.execute(trade_date='20261127', apply=False)
    assert res['success'] is True
    assert res['days']['20261127']['before']['package_status'] == 'unpublished'
    assert res['days']['20261127']['before']['clean'] is True


def test_stale_sentiment_stock_count_triggers_recompute(monkeypatch):
    """情绪表虽有行但 stock_count 与日K行数不一致时，自动识别滞后并触发级联重算"""
    monkeypatch.setattr('src.sync.review_reconcile_manager.write_review_report',
                        lambda *a, **k: None)
    db = FakeReconcileDB(
        kline_by_day={
            '20261125': [
                {'ts_code': 'sh.600519', 'stock_code': '600519', 'raw_close': 1490.0,
                 'volume': 900000.0, 'amount': 1.34e9},
                {'ts_code': 'sz.000001', 'stock_code': '000001', 'raw_close': 12.0,
                 'volume': 800000.0, 'amount': 9.6e6},
            ],
        },
        mf_missing_by_day={'20261125': []},
        val_missing_by_day={'20261125': []},
        sentiment_days={'20261125'},
    )
    stale_state = {'count': 1}
    db.fetch_sentiment_row = lambda td: {'trade_date': td, 'stock_count': stale_state['count']}
    mgr = _make_manager(db, {})
    sent_calls = []

    def fake_sent(s, e):
        sent_calls.append((s, e))
        stale_state['count'] = 2
        return {'success': True, 'stats': {'days_done': 1, 'rows': 1}}

    mgr._recompute_sentiment = fake_sent
    res = mgr.execute(trade_date='20261125', apply=True, skip_package=True)
    assert res['days']['20261125']['before']['sentiment_stale'] is True
    assert sent_calls == [('20261125', '20261125')]
    assert res['days']['20261125']['after']['sentiment_stale'] is False
    assert res['clean'] is True
    assert res['success'] is True
