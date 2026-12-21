"""2026-12-18 复盘锚定与对账质量回归（不依赖数据库）。"""

import json
import sys
from pathlib import Path

import pandas as pd

BACKEND = Path(__file__).resolve().parent.parent
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from src.analysis.data_reader import DataReader
from src.review import coverage as coverage_mod
from src.sync.review_sync_orchestrator import ReviewSyncOrchestrator


class _Config:
    def get(self, key, default=None):
        return 3000 if key == 'review_sync.kline_gate_min_rows' else default


class _Reader(DataReader):
    def __init__(self, groups):
        super().__init__(_Config(), conn=object())
        self.groups = groups

    def _query(self, sql, params=None):
        if 'SELECT 1 FROM his_kline_day' in sql:
            return [(1,)] if params and params[0] in self.groups else []
        if 'GROUP BY trade_date HAVING COUNT(*)' in sql:
            rows = [(d,) for d, n in sorted(self.groups.items(), reverse=True)
                    if n >= (params[0] if params else 3000)]
            return rows[:1]
        if 'GROUP BY trade_date' in sql:
            d = max(self.groups)
            return [(d, self.groups[d])]
        raise AssertionError(sql)


def test_default_anchor_skips_newer_partial_day_and_small_fixture_falls_back():
    reader = _Reader({'20261218': 3, '20261217': 5577})
    assert reader.latest_complete_trade_date() == ('20261217', '20261218', 3)
    assert reader.resolve_as_of() == '20261217'
    assert _Reader({'20260923': 91}).resolve_as_of() == '20260923'
    assert _Reader({'20261218': 3, '20261217': 5577}).resolve_as_of('20261218') == '20261218'


def test_kline_gate_uses_previous_complete_day():
    class DB:
        def execute_query(self, sql, params=None):
            if 'HAVING COUNT(*)' in sql:
                return [{'trade_date': '20261215', 'n': 5578}]
            return [{'n': 5577}]

    orch = ReviewSyncOrchestrator.__new__(ReviewSyncOrchestrator)
    orch.db = DB()
    orch.config = {'review_sync': {'kline_gate_min_rows': 3000}}
    ok, detail = orch._check_kline_ready('20261217')
    assert ok
    assert '上一完整交易日(20261215) 5578' in detail


def test_coverage_note_includes_untraded_names(tmp_path, monkeypatch):
    (tmp_path / 'kline_day_scope_20261217.json').write_text(json.dumps({
        'active_codes_by_market': {'sh': ['sh.600519', 'sh.600180', 'sh.603213']},
        'active_total': 3, 'codes_total': 3,
    }), encoding='utf-8')
    manifest = tmp_path / 'kline_day_reconcile_20261217.json'
    manifest.write_text(json.dumps({
        'package_status': 'ok',
        'missing_traded': [],
        'missing_untraded': ['sh.600180', 'sh.603213'],
        'missing_untraded_names': {
            'sh.600180': '*ST瑞茂', 'sh.603213': '镇洋发展',
        },
    }), encoding='utf-8')
    monkeypatch.setattr(coverage_mod, '_repo_tmp_dir', lambda: tmp_path)
    rows = pd.DataFrame({
        'ts_code': ['sh.600519'], 'change_rate': [1.0], '_traded': [True],
    })
    cov = coverage_mod.coverage_facts('20261217', rows)
    note = coverage_mod.coverage_note(cov)
    assert 'sh.600180 *ST瑞茂' in note
    assert 'sh.603213 镇洋发展' in note


def test_legacy_reconcile_manifest_looks_up_missing_names_once(tmp_path, monkeypatch):
    (tmp_path / 'kline_day_scope_20261217.json').write_text(json.dumps({
        'active_codes_by_market': {'sh': ['sh.600519', 'sh.600180']},
        'active_total': 2, 'codes_total': 2,
    }), encoding='utf-8')
    (tmp_path / 'kline_day_reconcile_20261217.json').write_text(json.dumps({
        'package_status': 'ok', 'missing_traded': [],
        'missing_untraded': ['sh.600180'],
    }), encoding='utf-8')
    monkeypatch.setattr(coverage_mod, '_repo_tmp_dir', lambda: tmp_path)

    class Reader:
        calls = 0

        def _query(self, sql, params=None):
            self.calls += 1
            return [('sh.600180', '*ST示例')]

    reader = Reader()
    rows = pd.DataFrame({'ts_code': ['sh.600519'], 'change_rate': [1.0],
                         '_traded': [True], 'stock_name': ['贵州茅台']})
    cov = coverage_mod.coverage_facts('20261217', rows, reader=reader)
    assert reader.calls == 1
    assert 'sh.600180 *ST示例' in coverage_mod.coverage_note(cov)
