"""2026-11-27 盘后采集 7 项优化回归单测：
1. 北交老号段僵尸码跳过（bj.43/83/87）+ 北交所涨跌幅阈值 30.1%
2. 内嵌 _recover_raw_fallback 上限截断与并发执行
3. TdxApiSource 对中间件包装的瞬时 502/超时自动重试、永久业务错不重试
4. SwSectorSource sw_prefer_bundle 直用本地 CA bundle
5. 编排器并行长尾优先调度 + 一键模式水位线接通 + 自动对账挂载
6. MacroSource 官方中国货币网 SHIBOR 合并、多指标会话缓存、以及 Macro/ETF/Option 顶层 stats['rows']
"""

import pytest

from src.config.config_manager import ConfigManager
from src.data_sources.macro_source import MacroSource
from src.data_sources.sw_source import SwSectorSource
from src.data_sources.tdx_api_source import TdxApiSource, TdxApiUnavailableError
from src.sync.macro_manager import MacroManager
from src.sync.review_sync_orchestrator import ReviewSyncOrchestrator
from src.sync.sync_manager import SyncManager
from src.utils.kline_normalize import get_kline_limit_rate


# ---------------------------------------------------------------- 1. 北交僵尸码 & 涨跌幅阈值

def test_bj_limit_rate_is_30_1():
    assert get_kline_limit_rate('920751', '惠同新材') == 30.1
    assert get_kline_limit_rate('920575', '*ST康乐') == 30.1
    assert get_kline_limit_rate('830832', '老号段') == 30.1
    assert get_kline_limit_rate('300750', '宁德时代') == 20.1
    assert get_kline_limit_rate('688981', '中芯国际') == 20.1
    assert get_kline_limit_rate('600519', '贵州茅台') == 10.1
    assert get_kline_limit_rate('600180', '*ST瑞茂') == 5.1


def test_bj_legacy_skipped_in_watermark_daily_but_allowed_explicit(monkeypatch):
    mgr = SyncManager(ConfigManager())
    monkeypatch.setattr(mgr.db_conn, 'fetch_kline_day_last_dates',
                        lambda codes: {c: '20261126' for c in codes})
    monkeypatch.setattr(mgr, '_get_trade_dates', lambda s, e: ['20261126', '20261127'])

    stocks = [
        {'ts_code': 'sh.600519', 'stock_code': '600519', 'stock_name': '贵州茅台', 'list_status': 'L'},
        {'ts_code': 'bj.920751', 'stock_code': '920751', 'stock_name': '惠同新材', 'list_status': 'L'},
        {'ts_code': 'bj.830832', 'stock_code': '830832', 'stock_name': '老码1', 'list_status': 'L'},
        {'ts_code': 'bj.430047', 'stock_code': '430047', 'stock_name': '老码2', 'list_status': 'L'},
        {'ts_code': 'bj.870204', 'stock_code': '870204', 'stock_name': '老码3', 'list_status': 'L'},
        {'ts_code': 'sz.000003', 'stock_code': '000003', 'stock_name': '退市', 'list_status': 'D'},
    ]
    active, plans, stats, _ = mgr._build_watermark_stock_plans(
        stocks, target_date='20261127', force=False, allow_skip_delisted=True)
    assert [s['ts_code'] for s in active] == ['sh.600519', 'bj.920751']
    assert stats['skipped_delisted'] == 1
    assert stats['skipped_bj_legacy'] == 3

    # 显式指定 --codes（allow_skip_delisted=False）仍放行
    active2, _, stats2, _ = mgr._build_watermark_stock_plans(
        stocks, target_date='20261127', force=False, allow_skip_delisted=False)
    assert len(active2) == 6
    assert stats2['skipped_bj_legacy'] == 0


# ---------------------------------------------------------------- 2. 内嵌恢复上限截断

def test_embedded_recover_respects_max_stocks_cap(monkeypatch):
    mgr = SyncManager(ConfigManager())
    open_rows = [{'ts_code': f'sh.60000{i}', 'trade_date': '20261126'} for i in range(5)]
    monkeypatch.setattr(mgr.db_conn, 'fetch_open_raw_fallback', lambda: open_rows)
    monkeypatch.setattr(mgr.db_conn, 'update_raw_fallback_row_prices', lambda *a: 1)
    marked = []
    monkeypatch.setattr(mgr.db_conn, 'mark_raw_fallback_recovered',
                        lambda pairs, recover_source='recovery_stage': marked.extend(pairs) or len(pairs))
    monkeypatch.setattr(mgr.db_conn, 'fetch_trade_calendar',
                        lambda s, e: [{'calendar_date': s}, {'calendar_date': e}])
    monkeypatch.setattr(mgr.config_manager, 'get',
                        lambda k, d=None: 2 if 'embedded_recover_max_stocks' in k else d)

    requested = []

    class FakeSrc:
        def get_kline_qfq_tail(self, code, limit):
            requested.append(code)
            return [{'Time': '2026-11-26T15:00:00+08:00', 'Open': 10000, 'High': 10000,
                     'Low': 10000, 'Close': 10100, 'Last': 10000, 'Volume': 1000}]

    monkeypatch.setattr(mgr, 'tdx_api_source', FakeSrc())
    res = {}
    n = mgr._recover_raw_fallback(['20261127'], res)
    assert n == 2
    assert len(requested) == 2
    assert len(marked) == 2


# ---------------------------------------------------------------- 3. TdxApiSource 瞬时 502 重试

def test_tdx_api_source_retries_transient_502_and_skips_permanent(monkeypatch):
    src = TdxApiSource({'base_url': 'http://127.0.0.1:8080', 'rate_limit': {'enabled': False}})
    monkeypatch.setattr('src.utils.retry.time.sleep', lambda s: None)

    # 场景 A：第 1 次 HTTP 200 + code=-1 (THS上游HTTP 502)，第 2 次成功
    calls = {'n': 0}

    class FakeResp:
        def __init__(self, payload):
            self._payload = payload

        def raise_for_status(self):
            pass

        def json(self):
            return self._payload

    def fake_get_502_then_ok(url, params=None, timeout=30, proxies=None):
        calls['n'] += 1
        if calls['n'] == 1:
            return FakeResp({'code': -1, 'message': '获取前复权数据失败: THS上游HTTP 502 Bad Gateway'})
        return FakeResp({'code': 0, 'data': {'List': [{'Close': 10000}]}})

    monkeypatch.setattr('src.data_sources.tdx_api_source.requests.get', fake_get_502_then_ok)
    out = src._request('/api/kline-qfq', {'code': 'SH600519'}, retries=3, allow_empty=False)
    assert calls['n'] == 2
    assert out == [{'Close': 10000}]

    # 场景 B：永久业务错（僵尸码 total=0）绝不重试，仅发 1 次，且抛出 biz 类型
    calls['n'] = 0

    def fake_get_perm(url, params=None, timeout=30, proxies=None):
        calls['n'] += 1
        return FakeResp({'code': -1, 'message': '获取前复权数据失败: total=0 prices=0'})

    monkeypatch.setattr('src.data_sources.tdx_api_source.requests.get', fake_get_perm)
    with pytest.raises(TdxApiUnavailableError) as exc_info:
        src._request('/api/kline-qfq', {'code': 'BJ830832'}, retries=3, allow_empty=False)
    assert calls['n'] == 1
    assert exc_info.value.err_type == 'biz'

    # 场景 C：连续 3 次 502 重试耗尽，仍归为 biz（不误触发本地中间件熔断）
    calls['n'] = 0

    def fake_get_always_502(url, params=None, timeout=30, proxies=None):
        calls['n'] += 1
        return FakeResp({'code': -1, 'message': 'THS上游HTTP 502'})

    monkeypatch.setattr('src.data_sources.tdx_api_source.requests.get', fake_get_always_502)
    with pytest.raises(TdxApiUnavailableError) as exc_info2:
        src._request('/api/kline-qfq', {'code': 'SH600519'}, retries=3, allow_empty=False)
    assert calls['n'] == 3
    assert exc_info2.value.err_type == 'biz'


# ---------------------------------------------------------------- 4. SwSectorSource 优先 bundle

def test_sw_source_prefer_bundle_config(tmp_path):
    bundle = tmp_path / 'sw.pem'
    bundle.write_text('dummy-pem', encoding='utf-8')
    src_pref = SwSectorSource({'review_sync': {
        'sw_ca_bundle': str(bundle), 'sw_prefer_bundle': True, 'sw_interval': 0}})
    assert src_pref.verify == str(bundle)

    src_def = SwSectorSource({'review_sync': {
        'sw_ca_bundle': str(bundle), 'sw_interval': 0}})
    assert src_def.verify is None


# ---------------------------------------------------------------- 5. 编排器并行优先级 & 水位线

def test_orchestrator_parallel_priority_starts_industry_first(monkeypatch):
    import threading
    from src.sync import review_sync_orchestrator as orch_mod

    started = []
    lock = threading.Lock()
    gate = threading.Event()

    def make_runner(name):
        def run(dry):
            with lock:
                started.append(name)
            gate.wait(2)
            return {'success': True, 'stats': {'rows': 1}, 'errors': [], 'blocked': False}
        return run

    class _FakeCM:
        def load_config(self):
            return {'review_sync': {'parallel_sources': True, 'parallel_workers': 2,
                                    'freshness_check_enabled': False,
                                    'middleware_health_check_enabled': False}}

        def get(self, k, d=None):
            return d

        def get_database_config(self):
            return {}

    class _FakeDB:
        def execute_query(self, *a, **k):
            return [{'n': 5500}]

    monkeypatch.setattr(orch_mod, 'DatabaseConnection', lambda cm: _FakeDB())
    monkeypatch.setattr(orch_mod, 'write_review_report', lambda *a, **k: None)
    monkeypatch.setattr(ReviewSyncOrchestrator, '_build_runners',
                        lambda self, as_of: {n: make_runner(n) for n in ('index', 'overseas', 'industry', 'disclosure')})
    orch = ReviewSyncOrchestrator(_FakeCM())

    def release():
        for _ in range(50):
            if len(started) >= 2:
                break
            __import__('time').sleep(0.01)
        gate.set()

    threading.Thread(target=release, daemon=True).start()
    orch.execute(sources='index,overseas,industry,disclosure', as_of='20261127')
    # parallel_workers=2 时，前两个启动的必须是高优长尾源 industry 与 disclosure
    assert set(started[:2]) == {'industry', 'disclosure'}


def test_orchestrator_daily_kline_uses_watermark_when_no_explicit_as_of(monkeypatch):
    captured = {}

    class FakeSyncMgr:
        def __init__(self, cm):
            pass

        def sync_kline_day(self, **kw):
            captured.update(kw)
            return {'success': True, 'db_rows': 100, 'failed_stocks': 0, 'errors': []}

    monkeypatch.setattr('src.sync.sync_manager.SyncManager', FakeSyncMgr)
    orch = ReviewSyncOrchestrator.__new__(ReviewSyncOrchestrator)
    orch.config_manager = None
    orch._as_of_explicit = False
    orch._run_kline_sync(False, trade_date='20261127')
    assert captured['start_date'] is None and captured['end_date'] is None

    captured.clear()
    orch._as_of_explicit = True
    orch._run_kline_sync(False, trade_date='20261127')
    assert captured['start_date'] == '20261127' and captured['end_date'] == '20261127'


# ---------------------------------------------------------------- 6. Macro ChinaMoney SHIBOR & rows 记账

def test_macro_chinamoney_shibor_merge_and_cache(monkeypatch):
    src = MacroSource({'review_sync': {'macro': {'interval_seconds': 0}}})
    calls = []

    def fake_get_json(url, **kw):
        calls.append(url)
        if 'jin10.com' in url:
            return {'values': {
                '2026-11-13': {'O/N': ['1.3100', '0'], '1W': ['1.4100', '0']},
            }}
        if 'chinamoney.com.cn' in url:
            return {
                'data': {'showDateCN': '2026-11-27 11:00'},
                'records': [
                    {'termCode': 'O/N', 'shibor': '1.2800'},
                    {'termCode': '1W', 'shibor': '1.3770'},
                ],
            }
        return {}

    monkeypatch.setattr(src, 'get_json', fake_get_json)

    on_rows = src.fetch_indicator('SHIBOR_ON')
    w1_rows = src.fetch_indicator('SHIBOR_1W')
    # 两个档位仅发 1 次金十 + 1 次中国货币网（会话缓存命中）
    assert len(calls) == 2
    assert {r['trade_date']: r['value'] for r in on_rows} == {'20261113': 1.31, '20261127': 1.28}
    assert {r['trade_date']: r['value'] for r in w1_rows} == {'20261113': 1.41, '20261127': 1.377}


def test_macro_manager_populates_top_level_rows(monkeypatch):
    mgr = MacroManager.__new__(MacroManager)
    mgr.indicators = ['SHIBOR_ON', 'SHIBOR_1W']

    class _Src:
        def fetch_indicator(self, code):
            return [{'indicator_code': code, 'trade_date': '20261127', 'value': 1.28}]

    class _DB:
        def upsert_macro_indicators(self, rows):
            return len(rows)

    mgr.source = _Src()
    mgr.db = _DB()
    res = mgr.execute(write_report=False)
    assert res['success'] is True
    assert res['stats']['rows'] == 2
