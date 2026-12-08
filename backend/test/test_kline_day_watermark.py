"""日K线逐股高水位（Watermark）增量采集专项单测

覆盖：
- _build_watermark_stock_plans 分档规划（退市跳过 / 已最新跳过 / --force 强刷 /
  常规 1 日 / 多日追补 / 超窗退化全量 / 新股首次建档 / --codes 不跳过退市）
- 端到端 sync_kline_day 混合股票池（0 请求跳过、自动追补漏采日、新股截断盘中 bar、
  跨季报披露日多日股本与换手率匹配、CSV 与 DB 写入范围一致、报告水位线统计）
- 重叠日除权检测命中触发 refresh=True 整股替换
- 显式区间 (--start-date/--end-date) 不受水位线跳过影响
"""

import sys
from pathlib import Path
from typing import Any, Dict, List, Optional

import pytest

BACKEND = Path(__file__).resolve().parent.parent
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from src.config.config_manager import ConfigManager
from src.sync.sync_manager import SyncManager


@pytest.fixture()
def manager():
    return SyncManager(ConfigManager())


def _bar(date_str: str, close_li: int, last_li: int, vol: int = 1000, amt_li: int = 100000000):
    iso = f"{date_str[:4]}-{date_str[4:6]}-{date_str[6:8]}T15:00:00+08:00"
    return {
        'Time': iso,
        'Open': close_li,
        'High': close_li,
        'Low': close_li,
        'Close': close_li,
        'Last': last_li,
        'Volume': vol,
        'Amount': amt_li,
    }


CAL_DAYS = [
    '2026-11-20', '2026-11-23', '2026-11-24', '2026-11-25', '2026-11-26', '2026-11-27'
]


class TestBuildWatermarkStockPlans:
    def _patch_calendar(self, manager, monkeypatch, cal_days=None):
        days = cal_days if cal_days is not None else CAL_DAYS

        def _fetch_cal(start_s, end_s):
            return [{'calendar_date': d} for d in days if start_s <= d <= end_s]

        monkeypatch.setattr(manager.db_conn, 'fetch_trade_calendar', _fetch_cal)

    def test_buckets_and_skip_rules(self, manager, monkeypatch):
        self._patch_calendar(manager, monkeypatch)
        monkeypatch.setattr(manager.db_conn, 'fetch_kline_day_last_dates', lambda codes: {
            'sh.600001': '20261127',  # 已最新
            'sh.600519': '20261126',  # 常规差 1 日
            'sz.300246': '20261125',  # 漏采昨日，差 2 日
            'sz.301999': None,        # 新上市新股
        })
        stocks = [
            {'ts_code': 'sh.600002', 'stock_code': '600002', 'stock_name': '退市股', 'list_status': 'D'},
            {'ts_code': 'sh.600001', 'stock_code': '600001', 'stock_name': '已最新', 'list_status': 'L'},
            {'ts_code': 'sh.600519', 'stock_code': '600519', 'stock_name': '贵州茅台', 'list_status': 'L'},
            {'ts_code': 'sz.300246', 'stock_code': '300246', 'stock_name': '宝莱特', 'list_status': 'L'},
            {'ts_code': 'sz.301999', 'stock_code': '301999', 'stock_name': '新股测试', 'list_status': 'L'},
        ]

        active, plans, stats, fgroups = manager._build_watermark_stock_plans(
            stocks, target_date='20261127', force=False, allow_skip_delisted=True
        )

        # 退市股从 active 中剔除
        assert [s['ts_code'] for s in active] == ['sh.600001', 'sh.600519', 'sz.300246', 'sz.301999']
        assert stats == {
            'skipped_delisted': 1,
            'skipped_bj_legacy': 0,
            'skipped_up_to_date': 1,
            'single_day': 1,
            'multi_day': 1,
            'initial_stock': 1,
            'full_fallback': 0,
        }

        assert plans['sh.600001'].skip is True
        assert plans['sh.600001'].skip_reason == 'up_to_date'

        # 差 1 日：tail_limit = 1 + 3 = 4，仅写 20261127
        assert plans['sh.600519'].skip is False
        assert plans['sh.600519'].fetch_full is False
        assert plans['sh.600519'].tail_limit == 4
        assert plans['sh.600519'].trade_dates == ['20261127']

        # 差 2 日：tail_limit = 2 + 3 = 5，写 20261126 & 20261127
        assert plans['sz.300246'].fetch_full is False
        assert plans['sz.300246'].tail_limit == 5
        assert plans['sz.300246'].trade_dates == ['20261126', '20261127']

        # 新股：全量建档，截断 <= 20261127
        assert plans['sz.301999'].fetch_full is True
        assert plans['sz.301999'].is_initial_stock is True
        assert plans['sz.301999'].trade_dates is None
        assert plans['sz.301999'].max_trade_date == '20261127'

        assert fgroups['single_day_codes'] == ['sh.600519']
        assert fgroups['multi_day_codes'] == ['sz.300246']
        assert fgroups['min_multi_start'] == '20261126'
        assert fgroups['initial_codes'] == ['sz.301999']

    def test_force_overrides_up_to_date_skip(self, manager, monkeypatch):
        self._patch_calendar(manager, monkeypatch)
        monkeypatch.setattr(manager.db_conn, 'fetch_kline_day_last_dates',
                            lambda codes: {'sh.600519': '20261127'})
        stocks = [{'ts_code': 'sh.600519', 'stock_code': '600519', 'stock_name': '茅台', 'list_status': 'L'}]
        _, plans, stats, _ = manager._build_watermark_stock_plans(
            stocks, target_date='20261127', force=True, allow_skip_delisted=True
        )
        assert stats['skipped_up_to_date'] == 0
        assert stats['single_day'] == 1
        assert plans['sh.600519'].skip is False
        assert plans['sh.600519'].tail_limit == 4
        assert plans['sh.600519'].trade_dates == ['20261127']

    def test_explicit_codes_does_not_skip_delisted(self, manager, monkeypatch):
        self._patch_calendar(manager, monkeypatch)
        monkeypatch.setattr(manager.db_conn, 'fetch_kline_day_last_dates',
                            lambda codes: {'sh.601059': '20261125'})
        stocks = [{'ts_code': 'sh.601059', 'stock_code': '601059', 'stock_name': '信达证券', 'list_status': 'D'}]
        active, plans, stats, _ = manager._build_watermark_stock_plans(
            stocks, target_date='20261127', force=False, allow_skip_delisted=False
        )
        assert len(active) == 1
        assert stats['skipped_delisted'] == 0
        assert plans['sh.601059'].trade_dates == ['20261126', '20261127']

    def test_exceeds_max_gap_falls_back_to_full(self, manager, monkeypatch):
        self._patch_calendar(manager, monkeypatch)
        orig_get = manager.config_manager.get
        monkeypatch.setattr(
            manager.config_manager, 'get',
            lambda k, d=None: 10 if k == 'sync.kline_day_incremental_max_gap' else orig_get(k, d)
        )
        # 造 15 个交易日缺口（> max_gap=10）
        many_days = [f'2026-11-{i:02d}' for i in range(1, 20)]
        self._patch_calendar(manager, monkeypatch, cal_days=many_days)
        monkeypatch.setattr(manager.db_conn, 'fetch_kline_day_last_dates',
                            lambda codes: {'sh.600000': '20261103'})
        stocks = [{'ts_code': 'sh.600000', 'stock_code': '600000', 'stock_name': '浦发', 'list_status': 'L'}]
        _, plans, stats, _ = manager._build_watermark_stock_plans(
            stocks, target_date='20261119', force=False, allow_skip_delisted=True
        )
        assert stats['full_fallback'] == 1
        assert stats['multi_day'] == 1
        assert plans['sh.600000'].fetch_full is True
        assert len(plans['sh.600000'].trade_dates) == 16

    def test_hyphenated_target_date_and_fundamentals_yyyymmdd(self, manager, monkeypatch):
        """target_date 含横线(2026-11-27)时自动归一为 YYYYMMDD，且基本面区间查询传 8 位无横线"""
        self._patch_calendar(manager, monkeypatch)
        monkeypatch.setattr(manager.db_conn, 'fetch_kline_day_last_dates',
                            lambda codes: {'sz.300246': '20261125'})
        stocks = [{'ts_code': 'sz.300246', 'stock_code': '300246', 'stock_name': '宝莱特', 'list_status': 'L'}]
        _, plans, stats, fgroups = manager._build_watermark_stock_plans(
            stocks, target_date='2026-11-27', force=False, allow_skip_delisted=True
        )
        assert stats['multi_day'] == 1
        assert plans['sz.300246'].skip is False
        assert plans['sz.300246'].trade_dates == ['20261126', '20261127']

        captured = []
        monkeypatch.setattr(
            manager.db_conn, 'fetch_fundamentals_range_with_prev',
            lambda codes, s, e: captured.append((codes, s, e)) or []
        )
        manager._build_watermark_fundamentals_map(fgroups, '2026-11-27')
        assert captured == [(['sz.300246'], '20261126', '20261127')]


class TestSyncKlineDayWatermarkEndToEnd:
    def _setup_fake_env(self, manager, monkeypatch, tmp_path, stocks, last_dates,
                        qfq_data, raw_data, fundamentals_rows=None, detect_hit_codes=None):
        monkeypatch.setattr(manager, '_latest_closed_trade_date', lambda: '2026-11-27')
        monkeypatch.setattr(manager.db_conn, 'fetch_trade_calendar',
                            lambda s, e: [{'calendar_date': d} for d in CAL_DAYS if s <= d <= e])
        monkeypatch.setattr(manager.db_conn, 'fetch_stock_basic', lambda codes=None: (
            [s for s in stocks if not codes or s['ts_code'] in codes]
        ))
        monkeypatch.setattr(manager.db_conn, 'fetch_kline_day_last_dates',
                            lambda codes=None: {c: last_dates.get(c) for c in (codes or [])})
        monkeypatch.setattr(manager.db_conn, 'ensure_raw_fallback_table', lambda: None)
        monkeypatch.setattr(manager.db_conn, 'fetch_open_raw_fallback', lambda: [])
        monkeypatch.setattr(manager.db_conn, 'execute_query', lambda sql, params=None: [])
        monkeypatch.setattr(manager.db_conn, 'fetch_prev_his_kline_day_close', lambda c, d: None)

        frows = fundamentals_rows or []
        monkeypatch.setattr(manager.db_conn, 'fetch_fundamentals_latest',
                            lambda codes=None: [r for r in frows if not codes or r['ts_code'] in codes])
        monkeypatch.setattr(manager.db_conn, 'fetch_fundamentals_range_with_prev',
                            lambda codes, s, e: [r for r in frows if not codes or r['ts_code'] in codes])
        monkeypatch.setattr(manager.db_conn, 'fetch_fundamentals_all',
                            lambda codes=None: [r for r in frows if not codes or r['ts_code'] in codes])

        upserted: List[Dict[str, Any]] = []
        replaced: List[Any] = []
        csv_written: Dict[str, List[Dict[str, Any]]] = {}

        def _fake_upsert(rows):
            upserted.extend(rows)
            return len(rows)

        def _fake_replace(code, rows):
            replaced.append((code, rows))
            return len(rows)

        monkeypatch.setattr(manager.db_conn, 'upsert_his_kline_day', _fake_upsert)
        monkeypatch.setattr(manager.db_conn, 'replace_his_kline_day', _fake_replace)
        monkeypatch.setattr(manager.csv_writer, 'write_his_kline_day_raw',
                            lambda code, rows: csv_written.setdefault(code, []).extend(rows))
        monkeypatch.setattr(manager, '_save_kline_day_scope_manifest', lambda *a, **k: None)
        monkeypatch.setattr(manager, '_build_kline_day_gap_ledger', lambda *a, **k: None)
        monkeypatch.setattr(manager, '_preflight_kline_day', lambda *a, **k: {'ok': True, 'representatives': {}})
        monkeypatch.setattr(manager, '_write_adjust_trigger', lambda *a, **k: '')

        report_holder: Dict[str, str] = {}
        orig_write_report = manager._write_kline_day_report

        def _capture_report(res, anomalies, timing):
            # 重定向到 tmp_path 避免污染 data/reports
            from src.sync import sync_manager as sm_mod
            old_wmr = sm_mod.write_markdown_report
            p = tmp_path / 'report.md'

            def _fake_wmr(lines, prefix, log_label=''):
                p.write_text('\n'.join(lines), encoding='utf-8')
                report_holder['content'] = '\n'.join(lines)
                return str(p)

            monkeypatch.setattr(sm_mod, 'write_markdown_report', _fake_wmr)
            try:
                return orig_write_report(res, anomalies, timing)
            finally:
                monkeypatch.setattr(sm_mod, 'write_markdown_report', old_wmr)

        monkeypatch.setattr(manager, '_write_kline_day_report', _capture_report)

        hit_set = set(detect_hit_codes or [])
        monkeypatch.setattr(
            manager, '_detect_kline_day_refetch',
            lambda code, merged: (True, {'type': 'qfq_rebase', 'date': '20261125'}) if code in hit_set else (False, {})
        )

        api_calls: List[tuple] = []

        class FakeTdxSource:
            def connect(self):
                return True

            def disconnect(self):
                pass

            def get_kline_qfq_tail(self, code, limit):
                api_calls.append(('qfq_tail', code, limit))
                rows = qfq_data.get(code, [])
                return rows[-limit:] if limit else rows

            def get_kline_raw_tail(self, code, limit):
                api_calls.append(('raw_tail', code, limit))
                rows = raw_data.get(code, [])
                return rows[-limit:] if limit else rows

            def get_kline_qfq_full(self, code, refresh=False):
                api_calls.append(('qfq_full', code, refresh))
                return qfq_data.get(code, [])

            def get_kline_raw_full(self, code):
                api_calls.append(('raw_full', code, None))
                return raw_data.get(code, [])

        monkeypatch.setattr(manager, 'tdx_api_source', FakeTdxSource())
        # 单线程确保确定性顺序
        orig_get = manager.config_manager.get
        monkeypatch.setattr(
            manager.config_manager, 'get',
            lambda k, d=None: 1 if k == 'sync.kline_max_workers' else orig_get(k, d)
        )
        return api_calls, upserted, replaced, csv_written, report_holder

    def test_mixed_pool_watermark_sync_and_backfill(self, manager, monkeypatch, tmp_path):
        """混合池：退市跳过、已最新跳过、单日追 1 根、漏采自动追补 2 根（含跨披露日股本）、新股首建截断盘中"""
        stocks = [
            {'ts_code': 'sh.600002', 'stock_code': '600002', 'stock_name': '退市股', 'list_status': 'D'},
            {'ts_code': 'sh.600001', 'stock_code': '600001', 'stock_name': '已最新', 'list_status': 'L'},
            {'ts_code': 'sh.600519', 'stock_code': '600519', 'stock_name': '茅台', 'list_status': 'L'},
            {'ts_code': 'sz.300246', 'stock_code': '300246', 'stock_name': '宝莱特', 'list_status': 'L'},
            {'ts_code': 'sz.301999', 'stock_code': '301999', 'stock_name': '新股', 'list_status': 'L'},
        ]
        last_dates = {
            'sh.600001': '20261127',
            'sh.600519': '20261126',
            'sz.300246': '20261125',
            'sz.301999': None,
        }
        seq = [
            _bar('20261123', 10000, 9900, vol=1000),
            _bar('20261124', 10100, 10000, vol=1000),
            _bar('20261125', 10200, 10100, vol=1000),
            _bar('20261126', 10300, 10200, vol=2000),
            _bar('20261127', 10400, 10300, vol=4000),
        ]
        ipo_seq = [
            _bar('20261126', 20000, 18000, vol=5000),
            _bar('20261127', 21000, 20000, vol=6000),
            _bar('20261130', 22000, 21000, vol=7000),  # 模拟未来/盘中未收盘日，应被截断
        ]
        qfq_data = {'SH600519': seq, 'SZ300246': seq, 'SZ301999': ipo_seq}
        raw_data = {'SH600519': seq, 'SZ300246': seq, 'SZ301999': ipo_seq}
        # sz.300246 在 20261127 发生股本变动：11-26 用旧流通股 1,000,000，11-27 用新流通股 2,000,000
        fundamentals = [
            {'ts_code': 'sz.300246', 'stat_date': '20260930', 'disclosure_date': '20261030',
             'total_share': 1000000, 'float_share': 1000000},
            {'ts_code': 'sz.300246', 'stat_date': '20261127', 'disclosure_date': '20261127',
             'total_share': 2000000, 'float_share': 2000000},
        ]

        api_calls, upserted, replaced, csv_written, report_holder = self._setup_fake_env(
            manager, monkeypatch, tmp_path, stocks, last_dates, qfq_data, raw_data, fundamentals
        )

        res = manager.sync_kline_day(init_mode=False, save_to_csv=True, save_to_db=True)
        assert res['success'] is True

        # 退市股与已最新股零 API 调用
        called_codes = {c for _, c, _ in api_calls}
        assert 'SH600002' not in called_codes
        assert 'SH600001' not in called_codes
        assert ('qfq_tail', 'SH600519', 4) in api_calls
        assert ('qfq_tail', 'SZ300246', 5) in api_calls
        assert ('qfq_full', 'SZ301999', False) in api_calls

        # DB 写入精确按每只股票缺口落盘
        by_code_dates: Dict[str, List[str]] = {}
        for r in upserted:
            by_code_dates.setdefault(r['ts_code'], []).append(r['trade_date'])
        assert by_code_dates['sh.600519'] == ['20261127']
        assert by_code_dates['sz.300246'] == ['20261126', '20261127']
        assert by_code_dates['sz.301999'] == ['20261126', '20261127']  # 20261130 被截断
        assert replaced == []

        # 跨披露日股本与换手率匹配验证（volume=2000手=200000股 / 1000000 = 20%；4000手=400000股 / 2000000 = 20%）
        r_300246 = {r['trade_date']: r for r in upserted if r['ts_code'] == 'sz.300246'}
        assert r_300246['20261126']['float_share'] == 1000000
        assert r_300246['20261126']['turnover_rate'] == pytest.approx(20.0)
        assert r_300246['20261127']['float_share'] == 2000000
        assert r_300246['20261127']['turnover_rate'] == pytest.approx(20.0)

        # CSV 与 DB 写入范围一致
        assert len(csv_written['sh.600519']) == 1
        assert len(csv_written['sz.300246']) == 2
        assert len(csv_written['sz.301999']) == 2

        # 历史追补统计与报告输出
        assert res['watermark_stats']['skipped_delisted'] == 1
        assert res['watermark_stats']['skipped_up_to_date'] == 1
        assert res['watermark_stats']['multi_day'] == 1
        assert res['backfilled_dates'] == {'20261126': 2}  # sz.300246 + sz.301999
        assert '## 水位线增量统计' in report_holder['content']
        assert '20261126: 2行' in report_holder['content']

    def test_all_up_to_date_skips_zero_requests_and_force_reruns(self, manager, monkeypatch, tmp_path):
        """同日重跑全部已最新 → 0 网络请求直接成功；加 force=True 强制重拉目标日"""
        stocks = [{'ts_code': 'sh.600519', 'stock_code': '600519', 'stock_name': '茅台', 'list_status': 'L'}]
        last_dates = {'sh.600519': '20261127'}
        seq = [_bar('20261125', 10000, 9900), _bar('20261126', 10100, 10000), _bar('20261127', 10200, 10100)]

        api_calls, upserted, _, _, _ = self._setup_fake_env(
            manager, monkeypatch, tmp_path, stocks, last_dates,
            {'SH600519': seq}, {'SH600519': seq}
        )
        res1 = manager.sync_kline_day(init_mode=False, save_to_csv=False, save_to_db=True, force=False)
        assert res1['success'] is True
        assert api_calls == []
        assert upserted == []
        assert res1['watermark_stats']['skipped_up_to_date'] == 1

        res2 = manager.sync_kline_day(init_mode=False, save_to_csv=False, save_to_db=True, force=True)
        assert res2['success'] is True
        assert ('qfq_tail', 'SH600519', 4) in api_calls
        assert [r['trade_date'] for r in upserted] == ['20261127']

    def test_multiday_refetch_hit_triggers_full_replace(self, manager, monkeypatch, tmp_path):
        """多日追补在重叠日命中除权检测 → 触发 refresh=True 全量重拉并整股 replace"""
        stocks = [{'ts_code': 'sz.300246', 'stock_code': '300246', 'stock_name': '宝莱特', 'list_status': 'L'}]
        last_dates = {'sz.300246': '20261125'}
        seq = [
            _bar('20261124', 10000, 9900),
            _bar('20261125', 10100, 10000),
            _bar('20261126', 10200, 10100),
            _bar('20261127', 10300, 10200),
        ]
        api_calls, upserted, replaced, _, _ = self._setup_fake_env(
            manager, monkeypatch, tmp_path, stocks, last_dates,
            {'SZ300246': seq}, {'SZ300246': seq}, detect_hit_codes=['sz.300246']
        )
        res = manager.sync_kline_day(init_mode=False, save_to_csv=False, save_to_db=True)
        assert res['success'] is True
        assert ('qfq_full', 'SZ300246', True) in api_calls
        assert len(replaced) == 1
        assert replaced[0][0] == 'sz.300246'
        assert len(replaced[0][1]) == 4
        assert upserted == []

    def test_explicit_range_unaffected_by_watermark(self, manager, monkeypatch, tmp_path):
        """显式指定 --start-date/--end-date 仍按指定区间重刷，不被已最新水位线跳过"""
        stocks = [{'ts_code': 'sh.600519', 'stock_code': '600519', 'stock_name': '茅台', 'list_status': 'L'}]
        last_dates = {'sh.600519': '20261127'}
        seq = [_bar('20261125', 10000, 9900), _bar('20261126', 10100, 10000), _bar('20261127', 10200, 10100)]
        api_calls, upserted, _, _, _ = self._setup_fake_env(
            manager, monkeypatch, tmp_path, stocks, last_dates,
            {'SH600519': seq}, {'SH600519': seq}
        )
        res = manager.sync_kline_day(
            init_mode=False, start_date='20261126', end_date='20261126',
            save_to_csv=False, save_to_db=True
        )
        assert res['success'] is True
        assert 'watermark_stats' not in res
        assert any(kind == 'qfq_tail' for kind, _, _ in api_calls)
        assert [r['trade_date'] for r in upserted] == ['20261126']
