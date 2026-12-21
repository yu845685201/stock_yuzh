# -*- coding: utf-8 -*-
"""2026-12-06 数据采集质量与追赶效率 + 复盘防失真优化回归单测（UT-01 ~ UT-12）。

覆盖范围（对齐《数据采集质量与追赶效率详细技术方案-V1.0-20261206.md》§5）：
- UT-01：两融 SQL LIKE %% 转义、分交易所 SLA、深市失败隔离不阻断沪市、自适应行数阈值
- UT-02：外围日K 选项 A（盘中未收盘 bar 剥离、raw/末日不误触发重述、重述配额、501 单码隔离）
- UT-03：新闻追赶模式翻页上限放大 + 未追平记 PARTIAL 与缺口落盘
- UT-04：编排器历史目标日 F2 校验对齐 + ETF 深市真实日期解析与单边失败记待补 + 动态报告状态
- UT-05：短显式区间日K除权接缝自动自愈 + 逐日除权触发分桶与全量接缝告警
- UT-06：多日追赶会话非日期敏感源去重 + 股票列表 list_date 回填 30 天负缓存
- UT-07：国家统计局 hgyd M2/PPI 解析与主备切换 + 细粒度新鲜度巡检（分所/逐指标/中债豁免）
- UT-08：新浪 rt_hk/gb_ 报价日期提取 + OverseasManager 真实报价日/observed_at + 断连会话重置
- UT-09：ReviewReadinessGate L0/L1/L2 分级门禁 + ReviewReportGenerator 阻断与草稿保护
- UT-10：复盘聚合防失真（ETF 共同基金交集防单边相减、ADX/量价滞后阻断、A-H 严禁跨日、宏观陈旧降级）
- UT-11：VETO 就绪校验 Fail-Closed 闭锁正式候选发布 + R1 封板缺失硬拦截
- UT-12：聚合缓存输入数据指纹自动失效与清理 + 预测表 PROVISIONAL→READY 升级且禁止反向降级
"""

from __future__ import annotations

import json
import sys
from datetime import date, datetime, timezone
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests

BACKEND = Path(__file__).resolve().parent.parent
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))


# ===================================================================== UT-01

def test_ut01_margin_sql_escape_sla_and_szse_isolation(monkeypatch):
    """UT-01：LIKE %% 转义 + 分所 SLA（周六沪市到期/深市周一到期）+ 深市异常不阻断沪市。"""
    from src.database.dao_review_sync import ReviewDaoMixin
    from src.sync import margin_manager as mm
    from src.sync.source_expectations import (
        expected_margin_exchange_due_at,
        should_include_margin_target_day,
    )

    # 1) 验证 fetch_margin_row_counts_by_exchange SQL 中 LIKE 参数安全转义 %%
    captured = {}

    class _DummyDao(ReviewDaoMixin):
        def execute_query(self, sql, params=None):
            captured['sql'] = sql
            captured['params'] = params
            return [{'sse': 2020, 'szse': 1850}]

    cnts = _DummyDao().fetch_margin_row_counts_by_exchange('20261204')
    assert cnts == {'sse': 2020, 'szse': 1850}
    assert "LIKE 'sh.%%'" in captured['sql']
    assert "LIKE 'sz.%%'" in captured['sql']
    # psycopg2 风格 % 格式化不应抛 IndexError
    assert captured['sql'] % ('20261204',)

    # 2) 验证周五 2026-12-04 两融分所 SLA（模拟周一 2026-12-07 为下一交易日）
    from zoneinfo import ZoneInfo

    class _CalDB:
        def execute_query(self, sql, params=None):
            return [{'calendar_date': '2026-12-07'}]

    sse_due = expected_margin_exchange_due_at('sse', '20261204', db=_CalDB(), config={})
    szse_due = expected_margin_exchange_due_at('szse', '20261204', db=_CalDB(), config={})
    sh_tz = ZoneInfo('Asia/Shanghai')
    assert sse_due.astimezone(sh_tz).strftime('%Y-%m-%d %H:%M') == '2026-12-05 09:00'
    assert szse_due.astimezone(sh_tz).strftime('%Y-%m-%d %H:%M') == '2026-12-07 09:00'

    # 周日 2026-12-06 10:00 北京时间（UTC 02:00）：沪市已到期 → should_include_margin_target_day=True
    sun_cutoff = datetime(2026, 12, 6, 2, 0, tzinfo=timezone.utc)
    assert should_include_margin_target_day('20261204', cutoff_at=sun_cutoff, db=_CalDB(), config={}) is True
    # 周五 2026-12-04 18:00 北京时间（UTC 10:00）：双所均未到期 → False
    fri_cutoff = datetime(2026, 12, 4, 10, 0, tzinfo=timezone.utc)
    assert should_include_margin_target_day('20261204', cutoff_at=fri_cutoff, db=_CalDB(), config={}) is False

    # 3) 验证深市 XLSX 抛异常时不会阻断沪市采集，且单所 2020 行不报行数不足、整轮标 partial
    mgr = mm.MarginManager.__new__(mm.MarginManager)
    mgr.config = {}
    mgr.lookback_days = 1
    mgr.szse_xlsx_enabled = True
    mgr.cninfo_verify_enabled = False
    saved = []

    class _FakeDB:
        def upsert_margin_trades(self, rows):
            saved.extend(rows)
            return len(rows)

        def execute_query(self, sql, params=None):
            return []

    mgr.db = _FakeDB()
    monkeypatch.setattr(mgr, '_szse_collect', lambda day, cn: (_ for _ in ()).throw(RuntimeError('XLSX parse boom')))
    sse_rows = [{'ts_code': f'sh.{600000 + i}', 'trade_date': '20261204'} for i in range(2020)]
    monkeypatch.setattr(mgr, '_sse_rows', lambda day: sse_rows)
    monkeypatch.setattr(mgr, '_write_report', lambda r: None)

    res = mgr.execute(trade_date='20261204', explicit_date=True, write_report=False)
    assert res['success'] is True
    assert res.get('partial') is True
    assert res['stats']['sse_rows'] == 2020
    assert res['stats']['szse_rows'] == 0
    assert len(saved) == 2020


# ===================================================================== UT-02

def test_ut02_overseas_kline_option_a_guards(monkeypatch):
    """UT-02：盘中未收盘 bar 剥离、raw/末日不触发重述、重述配额上限、501 单码隔离。"""
    from src.sync import overseas_kline_manager as okm
    from zoneinfo import ZoneInfo

    mgr = okm.OverseasKlineManager.__new__(okm.OverseasKlineManager)
    mgr.config = {}
    mgr.strip_intraday = True
    mgr.restate_tol = 0.002
    mgr.max_restate_per_run = 2
    mgr.init_years = 10

    # 1) 港股 14:30 盘中剥离当日 bar；16:30 收盘后保留
    bars = [
        {'trade_date': '20261203', 'close': 100.0},
        {'trade_date': '20261204', 'close': 102.0},
    ]
    hk_midday = datetime(2026, 12, 4, 14, 30, tzinfo=ZoneInfo('Asia/Shanghai'))
    stripped = mgr._strip_unfinished_intraday_bar('hk00700', bars, now_utc=hk_midday.astimezone(timezone.utc))
    assert [b['trade_date'] for b in stripped] == ['20261203']

    hk_after = datetime(2026, 12, 4, 16, 30, tzinfo=ZoneInfo('Asia/Shanghai'))
    kept = mgr._strip_unfinished_intraday_bar('hk00700', bars, now_utc=hk_after.astimezone(timezone.utc))
    assert [b['trade_date'] for b in kept] == ['20261203', '20261204']

    # 2) _detect_restatement：raw 指数跳过；qfq 仅末日(db_latest)波动跳过；历史日 >0.2% 命中
    class _FakeDB:
        def fetch_overseas_kline_latest_date(self, code):
            return '20261203'

        def fetch_overseas_klines_since(self, code, start_date):
            return {'20261202': 100.0, '20261203': 101.0}

        def upsert_overseas_klines(self, rows):
            return len(rows)

        def replace_overseas_klines_for_code(self, code, rows):
            return len(rows)

        def fetch_overseas_kline_recent_closes(self, code, n=5):
            return [100.0, 101.0, 102.0]

    mgr.db = _FakeDB()
    # raw 永不触发（返回空 diff 列表）
    assert mgr._detect_restatement('hkHSI', [{'trade_date': '20261202', 'close': 120.0}], adj_type='raw') == []
    # 仅末日 20261203 变化不触发（盘中/收盘修正）
    assert mgr._detect_restatement('hk00700', [
        {'trade_date': '20261202', 'close': 100.0},
        {'trade_date': '20261203', 'close': 105.0},
    ], adj_type='qfq', db_latest='20261203') == []
    # 历史日 20261202 偏差 1% 触发
    assert len(mgr._detect_restatement('hk00700', [
        {'trade_date': '20261202', 'close': 101.0},
        {'trade_date': '20261203', 'close': 101.0},
    ], adj_type='qfq', db_latest='20261203')) == 1

    # 3) HTTPError(501) 单码隔离 + max_restate_per_run 配额限制
    resp_501 = requests.Response()
    resp_501.status_code = 501
    http_err = requests.HTTPError('501 Not Implemented', response=resp_501)

    class _FakeIfzq:
        def fetch_daily(self, code, start=None, end=None, count=30, adj='qfq'):
            if code == 'hkBAD':
                raise http_err
            return {
                'rows': [
                    {'trade_date': '20261202', 'open': 101, 'high': 102, 'low': 100, 'close': 101.0, 'volume': 10},
                    {'trade_date': '20261203', 'open': 101, 'high': 102, 'low': 100, 'close': 101.0, 'volume': 10},
                    {'trade_date': '20261204', 'open': 102, 'high': 103, 'low': 101, 'close': 102.0, 'volume': 10},
                ],
                'qt': {},
                'skipped_rows': 0,
            }

    mgr.source = _FakeIfzq()
    mgr.sina = None
    mgr.indices = []
    mgr.stocks = [
        {'code': 'hk00001', 'name': 'S1'},
        {'code': 'hk00002', 'name': 'S2'},
        {'code': 'hk00003', 'name': 'S3'},
        {'code': 'hkBAD', 'name': 'Bad501'},
    ]
    mgr.futures = []
    mgr.registry = {
        s['code']: {'name': s['name'], 'a_code': None, 'is_stock': True,
                    'adj_type': 'qfq', 'source': 'ifzq'}
        for s in mgr.stocks
    }
    mgr.strip_intraday = False
    monkeypatch.setattr(mgr, '_write_report', lambda r: None)

    res = mgr.execute(init_mode=False, dry_run=False)
    assert res['stats']['codes_ok'] == 3
    assert len(res['stats']['failed']) == 1 and 'hkBAD' in res['stats']['failed'][0]
    assert res['stats']['rows'] == 9
    assert res.get('partial') is True
    assert len(res['stats']['qfq_refresh']) == 2
    assert res['stats']['qfq_deferred'] == ['hk00003']


# ===================================================================== UT-03

def test_ut03_news_catchup_and_unclosed_gap(monkeypatch):
    """UT-03：新闻未触及游标时自动追赶并在触顶后标 PARTIAL + 落盘缺口。"""
    from src.sync import news_telegraph_manager as ntm

    mgr = ntm.NewsTelegraphManager.__new__(ntm.NewsTelegraphManager)
    mgr.config = {}
    mgr.default_pages = 2
    mgr.catchup_max_pages = 3
    mgr.page_size = 2

    cursor_store = {('sina_7x24', 'news_telegraph'): '999999'}
    gap_store: list = []

    class _FakeDB:
        def get_cursor(self, src, key):
            return cursor_store.get((src, key))

        def set_cursor(self, src, key, val):
            cursor_store[(src, key)] = val

        def upsert_news_telegraph(self, rows):
            return len(rows)

        # ---- v1.2 §4.2：sync_news_gap 独立表桩（废除 195 字符游标存储） ----
        def ensure_news_gap_table(self):
            return None

        def get_connection(self):
            import contextlib

            class _FakeConn:
                def commit(self):
                    return None

                def rollback(self):
                    return None

            @contextlib.contextmanager
            def _cm():
                yield _FakeConn()
            return _cm()

        def register_news_gap_tx(self, conn, source_name, from_exclusive,
                                 to_exclusive, job_id=None):
            gap_store.append({'source_name': source_name,
                              'from_exclusive': from_exclusive,
                              'to_exclusive': to_exclusive})
            return len(gap_store)

        def list_news_gaps(self, source_name, statuses=('OPEN', 'RECOVERING')):
            return []

        def news_gap_summary(self, source_name):
            return {'OPEN': {'count': len(gap_store),
                             'min_from': min((g['from_exclusive'] for g in gap_store), default=None),
                             'max_to': max((g['to_exclusive'] for g in gap_store), default=None)}} \
                if gap_store else {}

        def update_news_gap_progress(self, *a, **k):
            return None

        def mark_news_gap(self, *a, **k):
            return None

        def upsert_news_telegraph_tx(self, conn, rows):
            return len(rows)

    class _FakeCollector:
        def get_json(self, url, params=None):
            page = int((params or {}).get('page') or 1)
            base = 2000000 - page * 10
            return {
                'result': {'data': {'feed': {'list': [
                    {'id': base, 'create_time': '2026-12-06 10:00:00', 'rich_text': 't1'},
                    {'id': base - 1, 'create_time': '2026-12-06 09:50:00', 'rich_text': 't2'},
                ]}}}
            }

    mgr.db = _FakeDB()
    mgr.collector = _FakeCollector()
    monkeypatch.setattr(ntm, 'write_review_report', lambda *a, **k: None)

    res = mgr.execute(dry_run=False)
    assert res['stats']['pages'] == 3  # 自动放大到 catchup_max_pages
    assert res['stats']['caught_up'] is False
    assert res.get('partial') is True
    assert res['success'] is False
    # v1.2 §4.2：断档登记到独立表 sync_news_gap（不再写 195 字符游标）
    assert len(gap_store) == 1
    assert gap_store[0]['from_exclusive'] == 999999
    assert gap_store[0]['to_exclusive'] == res['stats']['gap_unclosed']['to_exclusive']
    assert cursor_store.get(('sina_7x24', 'news_telegraph_gaps')) is None


# ===================================================================== UT-04

def test_ut04_orchestrator_f2_historical_and_etf_partial(monkeypatch):
    """UT-04：F2 按历史目标业务日校验不误判滞后 + ETF 深市真实日期与单所失败记待补。"""
    from src.sync.etf_scale_manager import EtfScaleManager
    from src.sync.review_sync_orchestrator import ReviewSyncOrchestrator

    # 1) 编排器 _fill_entry 对历史回补 20261203 比对 expected_date=20261203（非全局 20261204）
    orch = ReviewSyncOrchestrator.__new__(ReviewSyncOrchestrator)
    orch.config = {'review_sync': {'data_date_check_enabled': True}}
    orch.db = MagicMock()
    orch._current_as_of = '20261203'
    orch._expected_dates_by_source = {'lhb': '20261203'}
    entry = {'source': 'lhb', 'label': '龙虎榜', 'status': '', 'rows': 0, 'detail': ''}
    orch._fill_entry(entry, {'success': True, 'stats': {'rows': 50, 'data_date_max': '20261203'}, 'errors': []})
    assert entry['status'] == '成功'
    assert entry['rows'] == 50

    # partial 状态保留已入库行数并记“待补”
    entry_p = {'source': 'etf_scale', 'label': 'ETF份额', 'status': '', 'rows': 0, 'detail': ''}
    orch._fill_entry(entry_p, {
        'success': False, 'partial': True,
        'stats': {'rows': 600, 'sse_rows': 600, 'szse_rows': 0},
        'errors': ['SZSE 断连'],
    })
    assert entry_p['status'] == '待补'
    assert entry_p['rows'] == 600
    assert entry_p['sub_counts']['sse_rows'] == 600 and entry_p['sub_counts']['szse_rows'] == 0

    # 2) EtfScaleManager 深市解析 metadata.subname 真实日期 + 单所异常置 partial=True, success=False
    em = EtfScaleManager.__new__(EtfScaleManager)
    em.config = {}
    em.type_filter = set()
    em.backfill_days = 10

    # 2a) 验证 fetch_szse 从 metadata.subname 解析真实报表日（2026-12-04 而非周日请求日 2026-12-06）
    em.szse = SimpleNamespace(get_json=lambda url, params=None: [{
        'metadata': {'subname': '2026-12-04', 'recordcount': 1, 'pagesize': 10},
        'data': [{'sys_key': '<a href="#">159915</a>', 'jjjc': '创业板ETF', 'dqgm': '100,000'}],
    }])
    sz_rows = em.fetch_szse('20261206')
    assert len(sz_rows) == 1 and sz_rows[0]['trade_date'] == '20261204'

    # 2b) 验证 execute 单所断连失败时置 partial=True, success=False 且保留上交所已入库行数
    class _FakeEtfDB:
        def execute_query(self, sql, params=None):
            return [{'max_date': '20261203'}]

        def upsert_etf_scale(self, rows):
            return len(rows)

    em.db = _FakeEtfDB()
    monkeypatch.setattr(em, 'fetch_sse', lambda ymd: [
        {'trade_date': ymd, 'exchange': 'sse', 'fund_code': '510300', 'shares_wan': 100.0}
    ])
    monkeypatch.setattr(em, 'fetch_szse', lambda ymd: (_ for _ in ()).throw(RuntimeError('RemoteDisconnected')))
    monkeypatch.setattr('src.sync.etf_scale_manager.write_review_report', lambda *a, **k: None)

    r_etf = em.execute(start_date='20261204', end_date='20261204', write_report=False)
    assert r_etf['stats']['sse_rows'] == 1
    assert r_etf['stats']['szse_rows'] == 0
    assert r_etf.get('partial') is True
    assert r_etf['success'] is False


# ===================================================================== UT-05

def test_ut05_kline_explicit_range_auto_rebase_and_per_date_triggers():
    """UT-05：短显式区间检出 qfq_rebase 自动整股重拉自愈 + 逐日 xdxr 分桶与全量告警保留。"""
    from src.sync.kline_day_pipeline import (
        KlineDayDeps,
        KlineDaySharedState,
        merge_stock_result,
        process_one_stock,
    )

    refetch_called = []

    class _FakeTdx:
        def get_kline_qfq_tail(self, code, limit=5):
            return [{'Time': '2026-12-03', 'Close': 10.0, 'Last': 9.8}]

        def get_kline_raw_tail(self, code, limit=5):
            return [{'Time': '2026-12-03', 'Close': 10.0}]

        def get_kline_qfq_full(self, code, refresh=False):
            refetch_called.append(('qfq', code, refresh))
            return [{'Time': '2026-12-03', 'Close': 10.0, 'Last': 9.8}]

        def get_kline_raw_full(self, code):
            refetch_called.append(('raw', code))
            return [{'Time': '2026-12-03', 'Close': 10.0}]

    class _FakeDB:
        def upsert_kline_day(self, rows):
            return len(rows)

        def replace_his_kline_day(self, ts_code, rows, min_ratio=0.9):
            return len(rows)

    deps = KlineDayDeps(
        tdx_api_source=_FakeTdx(),
        csv_writer=MagicMock(),
        db_conn=_FakeDB(),
        logger=MagicMock(),
        fundamentals_map={},
        trade_dates=['20261203'],
        init_mode=False,
        is_explicit_range=True,
        save_to_csv=False,
        save_to_db=True,
        fetch_full=False,
        tail_limit=5,
        total_stocks=1,
        log_progress=lambda *a, **k: None,
        merge_sources=lambda q, r, tds, ts, bud: ([{'ts_code': ts, 'trade_date': '20261203', 'close': 10.0}], {}),
        detect_refetch=lambda ts, recs: (True, {'type': 'qfq_rebase', 'trade_date': '20261203', 'diff_pct': 0.05}),
        filter_raw=lambda recs, tds: recs,
        normalize_records=lambda recs, stock, fmap: (recs, []),
        explicit_auto_rebase=True,
    )
    ctx = KlineDaySharedState(result={'errors': [], 'failed_stocks': 0, 'records': 0, 'db_rows': 0}, target_date='20261203')
    res = process_one_stock(
        {'ts_code': 'sh.600000', 'stock_code': '600000', 'stock_name': '浦发'},
        1, ctx=ctx, deps=deps,
    )
    assert ('qfq', 'SH600000', True) in refetch_called or ('qfq', '600000', True) in refetch_called
    assert res['detection']['refetched'] == 1
    assert res['detection_details'][0].get('explicit_auto_rebased') is True

    merge_stock_result(res, ctx)
    assert 'sh.600000' in ctx.xdxr_hit_codes
    assert ctx.xdxr_hits_by_date.get('20261203') == ['sh.600000']
    assert len(ctx.all_seam_alerts) == 1


# ===================================================================== UT-06

def test_ut06_catchup_dedup_and_stock_list_cooldown(tmp_path, monkeypatch):
    """UT-06：execute_catchup 非日期敏感源仅末日跑一次 + StockListManager 负缓存跳过重复探测。"""
    from src.sync.review_sync_orchestrator import DATE_SENSITIVE_CATCHUP_SOURCES, ReviewSyncOrchestrator
    from src.sync.stock_list_manager import StockListManager

    # 1) execute_catchup 仅末日跑全量/快照源，前序日只跑 DATE_SENSITIVE_CATCHUP_SOURCES
    orch = ReviewSyncOrchestrator.__new__(ReviewSyncOrchestrator)
    orch.config = {'review_sync': {'weekly_refresh_weekday': 6}}
    orch.db = MagicMock()
    calls = []

    def _fake_exec(sources='all', as_of=None, dry_run=False, include_kline=False):
        calls.append((as_of, sources.split(','), include_kline))
        return {'success': True, 'execution_status': '0', 'duration': 1.0}

    monkeypatch.setattr(orch, 'execute', _fake_exec)
    monkeypatch.setattr('src.sync.review_common.expand_trade_days', lambda db, s, e: ['20261202', '20261203', '20261204'])

    r = orch.execute_catchup('20261202', '20261204', include_weekly='never', include_kline=True)
    assert r['execution_status'] == '0'
    assert len(calls) == 3
    assert calls[0][1] == list(DATE_SENSITIVE_CATCHUP_SOURCES) and calls[0][2] is True
    assert calls[1][1] == list(DATE_SENSITIVE_CATCHUP_SOURCES) and calls[1][2] is False
    assert 'macro' not in calls[0][1] and 'macro' in calls[2][1]
    assert 'news' not in calls[1][1] and 'news' in calls[2][1]

    # 2) StockListManager 30 天负缓存命中跳过
    slm = StockListManager.__new__(StockListManager)
    slm.backfill_cooldown_path = tmp_path / 'cooldown.json'
    slm.backfill_cooldown_days = 30
    today_d = date(2026, 12, 6)
    slm._save_backfill_cooldown({'sh.603455': '20261201', 'sz.301999': '20261001'})
    cd = slm._load_backfill_cooldown()
    assert slm._in_backfill_cooldown('sh.603455', cd, today_d) is True
    assert slm._in_backfill_cooldown('sz.301999', cd, today_d) is False


# ===================================================================== UT-07

def test_ut07_nbs_macro_parse_and_granular_freshness(monkeypatch):
    """UT-07：国家统计局 M2/PPI 解析与降级 + FreshnessCheckManager 分所/逐指标/中债豁免。"""
    from src.data_sources.macro_source import MacroSource
    from src.sync.freshness_check_manager import FreshnessCheckManager

    nbs_payload = {
        'returndata': {
            'datanodes': [
                {'data': {'hasdata': True, 'data': 8.4}, 'wds': [{'wdcode': 'sj', 'valuecode': '202610'}]},
                {'data': {'hasdata': False, 'data': 0.0}, 'wds': [{'wdcode': 'sj', 'valuecode': '202611'}]},
            ]
        }
    }
    m2_rows = MacroSource.parse_nbs_response(nbs_payload, 'M2_YOY', transform='raw')
    assert m2_rows == [{'indicator_code': 'M2_YOY', 'trade_date': '20261031', 'value': 8.4, 'source': 'nbs_hgyd'}]

    ppi_payload = {
        'returndata': {
            'datanodes': [
                {'data': {'hasdata': True, 'data': 97.8}, 'wds': [{'wdcode': 'sj', 'valuecode': '202610'}]},
            ]
        }
    }
    ppi_rows = MacroSource.parse_nbs_response(ppi_payload, 'PPI_YOY', transform='minus100')
    assert ppi_rows == [{'indicator_code': 'PPI_YOY', 'trade_date': '20261031', 'value': -2.2, 'source': 'nbs_hgyd'}]

    # 细粒度巡检穿透单表 MAX 掩盖（ETF 沪新深旧、宏观单指标停更、中债曲线豁免）
    fcm = FreshnessCheckManager.__new__(FreshnessCheckManager)
    fcm.logger = MagicMock()
    fcm.config_manager = SimpleNamespace(
        load_config=lambda: {'review_sync': {'overseas_kline_indices': [], 'overseas_kline_stocks': []}},
    )

    class _FakeFreshDB:
        def execute_query(self, sql, params=None):
            s = ' '.join(sql.split())
            if 'margin_trade_daily' in s:
                return [{'sse_mx': '20261204', 'szse_mx': '20261203'}]
            if 'etf_scale_daily' in s:
                return [{'ex': 'sse', 'mx': '20261204'}, {'ex': 'szse', 'mx': '20261128'}]
            if 'macro_indicator_daily' in s:
                return [{'indicator_code': 'SHIBOR_ON', 'mx': '20261204'},
                        {'indicator_code': 'PPI_YOY', 'mx': '20250831'}]
            return []

    rows, red, yellow = [], [], []
    monkeypatch.setattr('src.sync.review_common.prev_trade_date', lambda db, d: '20261203')
    fcm._append_granular_checks(_FakeFreshDB(), date(2026, 12, 4), rows, red, yellow)

    by_tbl = {r['table']: r for r in rows}
    assert by_tbl['etf_scale_daily[sse]']['status'] == '绿灯'
    assert by_tbl['etf_scale_daily[szse]']['status'] == '红灯'
    assert by_tbl['macro_indicator_daily[per_indicator]']['status'] == '红灯'
    assert 'PPI_YOY' in by_tbl['macro_indicator_daily[per_indicator]']['detail']
    assert by_tbl['chinabond_yield_curve']['status'] == '豁免'
    assert by_tbl['chinabond_yield_curve']['exempt'] is True


# ===================================================================== UT-08

def test_ut08_sina_quote_date_overseas_observed_and_http_session_reset(monkeypatch):
    """UT-08：rt_hk/gb_ 真实报价日提取 + OverseasManager 写入真实日期与 observed_at + 断连会话重置。"""
    from src.data_sources import http_collector_base as hcb
    from src.data_sources.sina_source import SinaSource
    from src.sync import overseas_manager as om

    # 1) rt_hkHSI 字段[17]日期 + gb_ixic 北京时间转美东日期
    hk_fields = ['HSI', '恒生指数', '20000', '19900', '20100', '19800', '20050', '150', '0.75'] + [''] * 8 + ['2026/12/04']
    gb_fields = ['纳斯达克', '19500.5', '0.82', '2026-12-05 05:15:00']
    raw = f'var hq_str_rt_hkHSI="{",".join(hk_fields)}";\nvar hq_str_gb_ixic="{",".join(gb_fields)}";'
    parsed = SinaSource._parse_response(raw)
    assert parsed['rt_hkHSI']['date'] == '2026-12-04'
    assert parsed['gb_ixic']['date'] == '2026-12-04'  # 北京次日 05:15 = 美东前一日 16:15

    # 2) OverseasManager 使用真实报价日 + observed_at（不给周五收盘打上周日日期）
    saved_rows = []
    mgr = om.OverseasManager.__new__(om.OverseasManager)
    mgr.config = {}
    mgr.markets = [{'code': 'rt_hkHSI', 'name': '恒生指数'}]
    mgr.source = SimpleNamespace(fetch_markets=lambda m: [{
        'market_code': 'rt_hkHSI', 'market_name': '恒生指数',
        'close': 20050.0, 'change_pct': 0.75, 'quote_date': '2026-12-04',
    }])
    mgr.db = SimpleNamespace(upsert_overseas_markets=lambda rows: saved_rows.extend(rows) or len(rows))
    monkeypatch.setattr(om, 'write_review_report', lambda *a, **k: None)

    res = mgr.execute(trade_date='20261206', dry_run=False)
    assert res['success'] is True
    assert saved_rows[0]['trade_date'] == '20261204'
    assert saved_rows[0]['observed_at'] is not None

    # 3) HttpCollectorBase 遭遇 ConnectionError(RemoteDisconnected) 自动销毁并重建 host session
    test_url = 'https://reset-test.example.com/api'
    s0 = hcb._session_for(test_url)
    closed_flag = {'closed': False}
    orig_close = s0.close

    def _close():
        closed_flag['closed'] = True
        orig_close()

    s0.close = _close
    s0.request = MagicMock(side_effect=requests.ConnectionError('RemoteDisconnected'))

    dummy_gate = SimpleNamespace(acquire=lambda *a, **k: None, report=lambda *a, **k: None)
    collector = hcb.HttpCollectorBase({}, 'test', gate=dummy_gate)
    with pytest.raises(requests.ConnectionError):
        collector._attempt('GET', test_url, params=None, data=None, headers=None, expect_json=False, allow_status=())
    assert closed_flag['closed'] is True
    assert hcb._session_for(test_url) is not s0


# ===================================================================== UT-09

def test_ut09_readiness_gate_blocking_provisional_and_degraded(tmp_path, monkeypatch):
    """UT-09：L0 阻断拒绝出报 + allow_partial 草稿不写缓存/预测表 + L1/L2 分级准确。"""
    from src.review.generator import ReviewReportGenerator
    from src.review.readiness_gate import (
        ReviewDataNotReadyError,
        ReviewReadinessGate,
        readiness_banner_blocks,
    )

    class _MockDB:
        def __init__(self, kline_n=5000, prev_n=5000, indices=None, mf_n=5000,
                     seal_n=60, lu_n=60, ann_n=100, lhb_n=30,
                     etf_ex=('sse', 'szse'), margin_sh=2000, margin_sz=1800,
                     macro_rows=None):
            self.kline_n = kline_n
            self.prev_n = prev_n
            self.indices = indices if indices is not None else [
                'sh.000001', 'sz.399001', 'sh.000300', 'sh.000905', 'sh.000852', 'sh.932000'
            ]
            self.mf_n = mf_n
            self.seal_n = seal_n
            self.lu_n = lu_n
            self.ann_n = ann_n
            self.lhb_n = lhb_n
            self.etf_ex = etf_ex
            self.margin_sh = margin_sh
            self.margin_sz = margin_sz
            self.macro_rows = macro_rows or [('SHIBOR_ON', '20261204'), ('M2_YOY', '20261130')]

        def _query(self, sql, params=None):
            s = ' '.join(sql.split())
            if 'his_kline_day' in s and 'MAX(trade_date)' in s:
                return [(self.prev_n,)]
            if 'his_kline_day' in s:
                return [(self.kline_n,)]
            if 'trade_index_info' in s:
                return [(c,) for c in self.indices]
            if 'money_flow_daily' in s:
                return [(self.mf_n,)]
            if 'limit_seal_stats_daily' in s:
                return [(self.seal_n,)]
            if 'sentiment_metrics_daily' in s:
                return [(self.lu_n,)]
            if 'announcement_daily' in s:
                return [(self.ann_n,)]
            if 'lhb_detail' in s:
                return [(self.lhb_n,)]
            if 'etf_scale_daily' in s:
                return [(ex,) for ex in self.etf_ex]
            if 'margin_trade_daily' in s:
                return [('20261203', self.margin_sh, self.margin_sz)]
            if 'macro_indicator_daily' in s:
                return list(self.macro_rows)
            return []

    now_post = datetime(2026, 12, 4, 18, 0)
    # 1) 全齐 → READY（横幅为空）
    r_ok = ReviewReadinessGate(_MockDB(), {}).evaluate('20261204', now=now_post)
    assert r_ok['level'] == 'READY'
    assert readiness_banner_blocks(r_ok) == []

    # 2) L0 缺核心指数或日K覆盖 <98% → BLOCKED
    r_blk = ReviewReadinessGate(_MockDB(kline_n=4000, prev_n=5000, indices=['sh.000001']), {}).evaluate('20261204', now=now_post)
    assert r_blk['level'] == 'BLOCKED'
    assert len(r_blk['blocked_reasons']) >= 2
    assert 'BLOCKED' in readiness_banner_blocks(r_blk)[0]['text']

    # 3) L1 缺公告/龙虎榜 → PROVISIONAL
    r_prov = ReviewReadinessGate(_MockDB(ann_n=0, lhb_n=0), {}).evaluate('20261204', now=now_post)
    assert r_prov['level'] == 'PROVISIONAL'
    assert any('公告' in x for x in r_prov['provisional_reasons'])
    assert any('龙虎榜' in x for x in r_prov['provisional_reasons'])

    # 4) L2 仅缺深市 ETF → DEGRADED_NOTE
    r_deg = ReviewReadinessGate(_MockDB(etf_ex=('sse',)), {}).evaluate('20261204', now=now_post)
    assert r_deg['level'] == 'DEGRADED_NOTE'
    assert any('ETF' in x for x in r_deg['degraded_notes'])

    # 5) ReviewReportGenerator.generate：BLOCKED 默认抛 ReviewDataNotReadyError；allow_partial=True 跳过预测落库
    gen = ReviewReportGenerator.__new__(ReviewReportGenerator)
    gen.config_manager = MagicMock()
    gen.config = {'review': {'readiness_gate': {'enabled': True}}}
    gen.output_dir = tmp_path

    class _FakeReader:
        def resolve_as_of(self, a):
            return '20261204'

        def _query(self, sql, params=None):
            return []

        def survivor_pool_stats(self, a):
            return None

        def close(self):
            pass

    monkeypatch.setattr('src.review.generator.DataReader', lambda cm: _FakeReader())
    monkeypatch.setattr(gen, '_ensure_derived_index', lambda r, a: None)

    with pytest.raises(ReviewDataNotReadyError):
        gen.generate(as_of='20261204', output_dir=str(tmp_path), allow_partial=False)

    persist_called = {'n': 0}
    cache_flags = []
    monkeypatch.setattr(gen, '_persist_prediction_and_verification', lambda *a, **k: persist_called.__setitem__('n', 1))
    monkeypatch.setattr('src.review.generator.ReviewAggregator', lambda r, c: SimpleNamespace(
        aggregate=lambda as_of, use_cache=True: (cache_flags.append(use_cache) or {
            'as_of': as_of, 'prev_date': '20261203', 'stock_count': 0, 'panel_rows': 0,
            'sentiment': {'available': False, 'data': {}}, 'market_env': {'available': False, 'data': {}},
            'sector': {'available': False, 'data': {}}, 'movers': {'available': False, 'data': {}},
            'fundamentals': {'available': False, 'data': {}}, 'verification': {},
            'data_fingerprint': 'deadbeef00',
        })
    ))
    monkeypatch.setattr(ReviewReportGenerator, '_render_blocks', staticmethod(lambda agg, cfg: [
        {'type': 'para', 'text': 'draft'}, *readiness_banner_blocks(agg.get('readiness'))
    ]))
    out = gen.generate(as_of='20261204', output_dir=str(tmp_path), allow_partial=True)
    assert out['readiness']['level'] == 'BLOCKED'
    assert cache_flags == [False]
    assert persist_called['n'] == 0
    assert 'BLOCKED' in Path(out['md_path']).read_text(encoding='utf-8')


# ===================================================================== UT-10

def test_ut10_aggregator_anti_distortion_guards():
    """UT-10：ETF 单边缺所不造假变动、ADX/量价滞后阻断、A-H 严禁跨日、宏观陈旧降级。"""
    from src.review.aggregator import ReviewAggregator

    # 1) ETF 单边缺深市 → chg_yi_fen=None, partial=True, anchor_tags['etf']='停旧值'
    class _EtfPartialDB:
        def _query(self, sql, params=None):
            s = ' '.join(sql.split())
            if 'etf_scale_daily' in s:
                return [
                    # 20261204 仅上交所（缺深市 159915）
                    ('20261204', 'sse', '510300', 100000.0),
                    ('20261204', 'sse', '510050', 50000.0),
                    # 20261203 双所齐全
                    ('20261203', 'sse', '510300', 98000.0),
                    ('20261203', 'sse', '510050', 50000.0),
                    ('20261203', 'szse', '159915', 3500000.0),
                ]
            if 'macro_indicator_daily' in s:
                return [('PPI_YOY', -2.5, '%', '20250831')]
            return []

    agg = ReviewAggregator(_EtfPartialDB(), {'review': {}})
    ca = agg._capital_anchors('20261204').data
    assert ca['etf']['chg_yi_fen'] is None
    assert ca['etf']['partial'] is True
    assert ca['etf']['partial_chg_yi_fen'] == pytest.approx(0.2, abs=1e-4)  # 仅同口径 510300 (+2000万份 = +0.2亿份)
    assert ca['anchor_tags']['etf'] == '停旧值'
    assert ca['macro']['any_stale'] is True
    assert ca['anchor_tags']['macro'] == '停旧值'
    assert ca['confidence'] == '低'

    # 2) ADX 指数最新日 < as_of → gate='closed', market_weak=True, stale=True
    class _StaleIdxDB:
        def _query(self, sql, params=None):
            return [
                (f'202611{d:02d}', 3400.0, 3420.0, 3380.0, 3410.0)
                for d in range(1, 31)
            ][::-1]

    agg_idx = ReviewAggregator(_StaleIdxDB(), {'review': {}})
    gate = agg_idx._calc_single_index_trend_gate('sh.000001', '20261204')
    assert gate['gate'] == 'closed'
    assert gate['market_weak'] is True
    assert gate['stale'] is True

    # 3) _volume_price 剔除滞后指数到 stale_anchors
    class _StaleVpDB:
        def _query(self, sql, params=None):
            return [
                ('000001', '上证指数', f'2026110{i}', 5e11, 0.5)
                for i in range(1, 8)
            ]

    vp = ReviewAggregator(_StaleVpDB(), {'review': {'volume_price': {'index_codes': ['000001']}}})._volume_price('20261204')
    assert vp.available is False
    assert len(vp.data['stale_anchors']) == 1

    # 4) _ah_mapping：生产配置 ah_mapping_max_lag_days=0，H 侧滞后 1 日即 unaligned=True 且 premium/diff=None
    class _AhStaleDB:
        def _query(self, sql, params=None):
            s = ' '.join(sql.split())
            if 'fx_shkdcny' in s:
                return [('20261204', 0.92)]
            if 'base_trade_calendar' in s:
                return [(f'2026-12-0{d}',) for d in (1, 2, 3, 4)]
            if "market_code = 'hkHSI'" in s:
                return [('20261204',)]
            if 'his_kline_day' in s:
                return [(f'2026120{d}', 30.0) for d in (4, 3, 2, 1)] + [('20261128', 29.0), ('20261127', 28.0)]
            if 'overseas_kline_day' in s:
                # 港股停在 20261203（lag_h=1）
                return [(f'2026120{d}', 25.0) for d in (3, 2, 1)] + [('20261128', 24.0), ('20261127', 23.0), ('20261126', 22.0)]
            return []

    agg_ah = ReviewAggregator(_AhStaleDB(), {
        'review': {'ah_mapping_max_lag_days': 0},
        'review_sync': {'overseas_kline_stocks': [{'code': 'hk00700', 'name': '腾讯', 'a_code': 'sh.600000'}]},
    })
    row_ah = agg_ah._ah_mapping('20261204')['rows'][0]
    assert row_ah['unaligned'] is True
    assert row_ah['diff'] is None
    assert row_ah['premium'] is None


# ===================================================================== UT-11

def test_ut11_veto_fail_closed_and_r1_seal_required(monkeypatch):
    """UT-11：VETO 未就绪闭锁正式候选发布 + R1 封板缺失硬拦截。"""
    from src.analysis.candidate_veto import check_veto_readiness
    from src.review.aggregator import ReviewAggregator
    from src.review.candidate_publication import build_candidate_publication, published_flat

    # 1) check_veto_readiness：公告=0 & 17:30 后龙虎榜=0 → ready=False
    class _EmptyVetoDB:
        def _query(self, sql, params=None):
            return [(0,)]

    vr = check_veto_readiness(
        _EmptyVetoDB(), '20261204', now=datetime(2026, 12, 4, 18, 0),
        expected_limit_up_count=50,
    )
    assert vr['ready'] is False
    assert len(vr['reasons']) >= 3

    # 2) build_candidate_publication：veto_readiness.ready=False → 正式池全锁 0 只，原始命中入 unverified_preview
    r2_hit = [{'ts_code': 'sz.000001', 'code': '000001', 'name': '平安', 'streak': 1,
               'concepts': ['AI'], 'score': 80.0, 'evidence': ['资金'], 'evidence_count': 1, 'veto': []}]
    cand = {
        'available': True, 'rules': {'top_n': 5},
        'R1': [], 'R2': r2_hit, 'R3': [], 'R4': [],
        'R1_filtered': [], 'vetoed': [], 'vetoed_count': 0,
        'adx_gate': {'gate': 'full', 'market_weak': False},
        'veto_readiness': vr,
    }
    sent = {'data': {'cycle': {'position': '回暖/震荡'}}}
    pub = build_candidate_publication(cand, sent, {'tomorrow_plan': {'require_veto_ready': True}})
    assert pub['veto_locked'] is True
    assert pub['open_types'] == []
    assert published_flat(pub) == []
    assert len(pub['unverified_preview']['R2']) == 1

    # 3) _build_candidates：require_seal_for_r1=True 时 open_count=None 的连板股不得进入正式 R1
    agg = ReviewAggregator(_EmptyVetoDB(), {'review': {'tomorrow_plan': {'require_seal_for_r1': True}}})
    monkeypatch.setattr(agg, '_index_adx_gate', lambda a: {'gate': 'full', 'market_weak': False, 'as_of': a})
    monkeypatch.setattr(agg, '_concept_map', lambda a: {})
    monkeypatch.setattr(agg, '_candidate_veto_map', lambda *a, **k: {})
    monkeypatch.setattr(agg, '_valuation_map_of_day', lambda a: {})
    monkeypatch.setattr(agg, '_ann_map_of_day', lambda a: {})

    cs = pd.DataFrame([{
        'ts_code': 'sz.301502', 'stock_code': '301502', 'stock_name': '华阳智能',
        'is_st': False, '_limit_up': True, '_streak': 3, '_new_high': False,
        '_volume_surge': 2.5, 'change_rate': 10.0, 'amount': 5e8,
        'open': 10.0, 'preclose': 10.0, 'close': 11.0,
    }])
    out = agg._build_candidates(cs, '20261204', [], {}, [])
    assert out['R1'] == []
    assert len(out['R1_filtered']) == 1
    assert '封板数据缺失' in out['R1_filtered'][0]['reason']


# ===================================================================== UT-12

def test_ut12_cache_fingerprint_invalidation_and_prediction_upgrade(tmp_path, monkeypatch):
    """UT-12：数据指纹变化触发缓存自动失效并清理旧缓存 + 预测表 PROVISIONAL→READY 升级且防反向降级。"""
    from src.review.aggregator import ReviewAggregator
    from src.review.generator import ReviewReportGenerator

    # 1) 数据指纹随上游写入变化，自动失效并删除同日旧指纹 pkl
    state = {'kline_cnt': 4800, 'calls': 0}

    class _DynDB:
        def _query(self, sql, params=None):
            if 'his_kline_day' in sql:
                return [(state['kline_cnt'], '2026-12-04 17:00:00')]
            return [(10, '2026-12-04 17:00:00')]

    agg = ReviewAggregator(_DynDB(), {'review': {'agg_cache': True}})
    monkeypatch.setattr(agg, '_agg_cache_path', lambda as_of, fp=None: tmp_path / f'{as_of}_{agg.AGG_CACHE_VERSION}_{fp}.pkl')

    def _fake_uncached(as_of):
        state['calls'] += 1
        return {'as_of': as_of, 'stock_count': state['kline_cnt']}

    monkeypatch.setattr(agg, '_aggregate_uncached', _fake_uncached)

    r1 = agg.aggregate('20261204')
    r1_hit = agg.aggregate('20261204')
    assert state['calls'] == 1
    assert r1_hit['data_fingerprint'] == r1['data_fingerprint']

    # 补齐日K后行数变化 → 指纹变化 → 缓存失效重算且只保留最新指纹文件
    state['kline_cnt'] = 5300
    r2 = agg.aggregate('20261204')
    assert state['calls'] == 2
    assert r2['data_fingerprint'] != r1['data_fingerprint']
    assert len(list(tmp_path.glob('20261204_*.pkl'))) == 1

    # 2) _persist_prediction_and_verification：允许 PROVISIONAL→READY 升级，拒绝 READY→PROVISIONAL 降级
    stored = {}

    class _FakePredDB:
        def __init__(self, cm):
            pass

        def ensure_review_tables(self):
            pass

        def fetch_review_prediction_meta(self, td):
            return stored.get(td)

        def upsert_review_prediction(self, td, payload, version=1, readiness_level='READY', data_fingerprint=None):
            stored[td] = {'trade_date': td, 'readiness_level': readiness_level,
                          'data_fingerprint': data_fingerprint, 'payload': payload}
            return 1

        def upsert_review_verification(self, *a, **k):
            return 1

    gen = ReviewReportGenerator.__new__(ReviewReportGenerator)
    gen.config_manager = MagicMock()
    gen.config = {'review': {}}
    monkeypatch.setattr('src.review.generator.DatabaseConnection', _FakePredDB)
    monkeypatch.setattr('src.review.generator.build_predictions', lambda agg, cfg: {'ok': True})

    base_agg = {'as_of': '20261204', 'prev_date': '20261203', 'next_trade_date': '20261207', 'data_fingerprint': 'fp1'}
    gen._persist_prediction_and_verification('20261204', base_agg, readiness={'level': 'PROVISIONAL'})
    assert stored['20261204']['readiness_level'] == 'PROVISIONAL'

    # 补齐后升级 READY
    base_agg['data_fingerprint'] = 'fp2'
    gen._persist_prediction_and_verification('20261204', base_agg, readiness={'level': 'READY'})
    assert stored['20261204']['readiness_level'] == 'READY'
    assert stored['20261204']['data_fingerprint'] == 'fp2'

    # 再次传入 PROVISIONAL 不得反向覆盖 READY
    base_agg['data_fingerprint'] = 'fp3'
    gen._persist_prediction_and_verification('20261204', base_agg, readiness={'level': 'PROVISIONAL'})
    assert stored['20261204']['readiness_level'] == 'READY'
    assert stored['20261204']['data_fingerprint'] == 'fp2'
