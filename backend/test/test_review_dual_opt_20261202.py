# -*- coding: utf-8 -*-
"""每日复盘双端对比优化（2026-12-02）专项单测矩阵（G1 ~ G6）。

覆盖：
- G1: 采集范围在市/非在市豁免拆分、盘后包对账清单联动、三态广度敏感性（修复“普跌印普涨”）
- G2: 情绪判据炸板率百分数（≥50.0%）、个股大单榜 成交额(亿) 与动态分笔口径注记
- G3: 冰点/退潮日第六章双轨趋势闸门常驻渲染、冰点企稳解封条件合一与卡点提示
- G4: renderer.md_inline + digest 富文本装配（.tldr 富文本 / `code` / `<hr>` / H1 去重 / 二级列表）
- G5: check_digest 入仓、港股/外围/对账跨链白名单、规则⑩ html_hygiene、规则⑪ trunk_concise、底稿事实
- G6: CLI review digest 内嵌强门禁（合规放行 0 / 违规阻断 1 / --skip-check 调试旁路）
"""

from __future__ import annotations

import json
from pathlib import Path
from unittest.mock import patch

import pandas as pd
import pytest
from click.testing import CliRunner

from src.review import check_digest as cdn
from src.review import coverage as cov_mod
from src.review.aggregator import ReviewAggregator
from src.review.digest import _extract_tldr_fields, _render_tldr, md_fragment_to_html
from src.review.renderer import md_inline
from src.review.sections import stock_movers, tomorrow_plan
from src.sync.sync_manager import SyncManager


# ------------------------------------------------------------------ G1 覆盖率与对账联动

class TestG1CoverageAndScope:
    def test_split_active_and_exempt_stocks(self):
        stocks = [
            {'ts_code': 'sh.600519', 'list_status': 'L', 'list_date': '20010827', 'delist_date': None},
            {'ts_code': 'sh.600260', 'list_status': 'D', 'list_date': '20000706', 'delist_date': '20230215'},
            {'ts_code': 'bj.830832', 'list_status': 'L', 'list_date': '20211115', 'delist_date': None},
            {'ts_code': 'sz.001999', 'list_status': 'L', 'list_date': '20261210', 'delist_date': None},
        ]
        active, exempt = SyncManager._split_active_and_exempt_stocks(stocks, '20261201')
        assert active == ['sh.600519']
        assert set(exempt) == {'sh.600260', 'bj.830832', 'sz.001999'}

    def test_coverage_reconciled_crash_day_no_false_bullish(self, tmp_path, monkeypatch):
        """G1①：20261201 普跌日（27.5% 上涨）+ 盘后包对账有成交 0 缺口 → 绝不输出「普涨判断较稳」。"""
        monkeypatch.setattr(cov_mod, '_repo_tmp_dir', lambda: tmp_path)
        active = [f'sh.6000{i:02d}' for i in range(1, 21)]
        exempt = ['sh.600260', 'bj.830832']
        (tmp_path / 'kline_day_scope_20261201.json').write_text(
            json.dumps({
                'codes_total': len(active) + len(exempt),
                'codes_by_market': {'sh': active + ['sh.600260'], 'bj': ['bj.830832']},
                'active_total': len(active),
                'exempt_inactive_total': len(exempt),
                'active_codes_by_market': {'sh': active},
                'exempt_inactive_codes': exempt,
            }, ensure_ascii=False),
            encoding='utf-8',
        )
        (tmp_path / 'kline_day_reconcile_20261201.json').write_text(
            json.dumps({
                'trade_date': '20261201',
                'package_status': 'ok',
                'missing_traded': [],
                'missing_untraded': ['sh.600020'],
                'clean': True,
            }, ensure_ascii=False),
            encoding='utf-8',
        )
        # 19 只入库有成交，其中 5 只上涨（26.3% <= 30% 普跌），sh.600020 停牌无行情行
        rows = [
            {'ts_code': code, 'change_rate': 1.5 if idx < 5 else -2.0, '_traded': True}
            for idx, code in enumerate(active[:19])
        ]
        cov = cov_mod.coverage_facts('20261201', pd.DataFrame(rows))
        assert cov['n_expected'] == 20
        assert cov['n_exempt_inactive'] == 2
        assert cov['n_missing'] == 1
        assert cov['reconciled_traded_zero_gap'] is True
        assert cov['missing_reasons']['停牌/无成交（盘后包核实）'] == 1

        note = cov_mod.coverage_note(cov)
        sens = cov_mod.coverage_sensitive_note(cov)
        assert '非在市豁免 2 只' in note
        assert '盘后包对账有成交缺口 0 只' in note
        assert '普涨判断较稳' not in sens
        assert '普跌判断精确成立' in sens

    def test_coverage_sensitive_three_states_unreconciled(self):
        """G1②③：未对账时，普跌验上界、普涨验下界、分化展双边区间。"""
        # 普跌且上界仍 <=30%
        cov_down_stable = {
            'available': True, 'n_expected': 100, 'n_rows': 98, 'n_missing': 2,
            'up_ratio_valid': 0.25, 'up_ratio_scope': 0.245, 'up_ratio_scope_upper': 0.265,
            'reconciled_traded_zero_gap': False,
        }
        s_down = cov_mod.coverage_sensitive_note(cov_down_stable)
        assert '普跌判断较稳' in s_down and '26.5%' in s_down and '普涨' not in s_down

        # 普跌但缺口较大（上界超 30%）
        cov_down_warn = {
            'available': True, 'n_expected': 100, 'n_rows': 90, 'n_missing': 10,
            'up_ratio_valid': 0.275, 'up_ratio_scope': 0.248, 'up_ratio_scope_upper': 0.348,
            'reconciled_traded_zero_gap': False,
        }
        s_warn = cov_mod.coverage_sensitive_note(cov_down_warn)
        assert '34.8%' in s_warn and '待补采确认' in s_warn and '普涨' not in s_warn

        # 普涨验下界
        cov_up = {
            'available': True, 'n_expected': 100, 'n_rows': 95, 'n_missing': 5,
            'up_ratio_valid': 0.80, 'up_ratio_scope': 0.76, 'up_ratio_scope_upper': 0.81,
            'reconciled_traded_zero_gap': False,
        }
        assert '普涨判断较稳' in cov_mod.coverage_sensitive_note(cov_up)

        # 分化展区间
        cov_mid = {
            'available': True, 'n_expected': 100, 'n_rows': 96, 'n_missing': 4,
            'up_ratio_valid': 0.50, 'up_ratio_scope': 0.48, 'up_ratio_scope_upper': 0.52,
            'reconciled_traded_zero_gap': False,
        }
        s_mid = cov_mod.coverage_sensitive_note(cov_mid)
        assert '48.0%~52.0%' in s_mid and '分化判断较稳' in s_mid


# ------------------------------------------------------------------ G2 情绪阈值与个股大单榜

class TestG2SentimentAndMoneyFlow:
    def test_ice_burst_threshold_formatted_as_percent(self):
        agg = ReviewAggregator(None, {
            'review': {
                'sentiment_calibrated': True,
                'sentiment_rules': {
                    'ice': {'max_streak_lte': 2, 'burst_rate_gte': 0.5},
                    'ebb': {'premium_mean_lte': 0},
                    'climax': {'max_streak_gte': 5, 'premium_mean_gte': 4.0},
                },
            }
        })
        out = agg._sentiment_cycle(
            {'max_streak': 5, 'burst_rate': 0.5385, 'premium_mean': 0.44}, '20261201')
        assert out['position'] == '冰点'
        assert '炸板率≥50.0%' in out['criteria'][1]['expr']
        assert '炸板率53.8%≥50.0%' in ''.join(out['basis'])
        assert '0.5%' not in ''.join(out['basis'])

    def test_stock_money_flow_unit_yi_and_dynamic_calib_note(self):
        blocks = stock_movers._money_flow_blocks({
            'available': True,
            'data': {
                'inflow_top': [{'ts_code': 'sh.600410', 'name': '华胜天成',
                                'big_net': 7.1962e8, 'total_amt': 1.1846e10}],
                'outflow_top': [{'ts_code': 'sh.688256', 'name': '寒武纪',
                                 'big_net': -2.12104e9, 'total_amt': 1.2941e10}],
                'row_count': 5573,
                'coverage': 100.0,
                'calib_note': '分笔分桶:全市场',
            },
        })
        tbl = next(b for b in blocks if b['type'] == 'table')
        note = next(b for b in blocks if b['type'] == 'note')['text']
        assert tbl['headers'][-1] == '成交额(亿)'
        assert tbl['rows'][0][-1] == 118.46
        assert '全市场分笔分桶' in note and '5573' in note and '非全市场' not in note


# ------------------------------------------------------------------ G3 冰点双轨闸门与企稳条件

class TestG3IceDualGateAndExitCondition:
    def test_ice_day_renders_dual_gate_and_unified_exit_condition(self):
        adx_info = {
            'index': 'sh.000001', 'gate': 'closed', 'adx': 32.22, 'adx_rising': False,
            'close': 3653.22, 'ma20': 3609.0, 'ma60': 3746.0, 'market_weak': True,
            'compare': {
                'index': 'sh.990001', 'name': '上证剔科创', 'as_of': '20261201',
                'hl_envelope_only': True, 'close': 3729.06, 'ma20': 3715.0,
                'ma60': 3793.0, 'market_weak': True, 'divergent': False,
            },
        }
        agg = {
            'as_of': '20261201',
            'sentiment': {
                'available': True,
                'data': {
                    'cycle': {'position': '冰点'},
                    'max_streak': 5, 'limit_up_count': 72, 'limit_down_count': 17,
                    'burst_rate': 0.5385, 'premium_mean': 0.44,
                },
            },
            'candidates': {'available': True, 'adx_gate': adx_info, 'rules': {}},
            'candidate_publication': {
                'available': True, 'position': '冰点', 'open_types': [],
                'close_reason': '情绪定位冰点', 'adx_gate': adx_info,
                'pools': {}, 'theme_watch': [],
            },
            'market_env': {'available': True, 'data': {'turnover': {'today_total': 1.9175e12}}},
        }
        cfg = {'sentiment_rules': {'ice': {'max_streak_lte': 2, 'burst_rate_gte': 0.5}}}
        blocks = tomorrow_plan.build(agg, review_cfg=cfg)
        full_text = '\n'.join(b.get('text', '') for b in blocks if b.get('text'))

        assert '指数 ADX 闸门：closed' in full_text
        assert 'MA60 3746' in full_text
        assert '对照影子闸门（上证剔科创 sh.990001）' in full_text
        assert 'MA60 3793' in full_text
        assert '炸板率<50%' in full_text
        assert '当前待修复：炸板率(53.8%)需回落至<50%' in full_text


# ------------------------------------------------------------------ G4 富文本与嵌套列表渲染

class TestG4DigestMarkdownRendering:
    def test_md_inline_protects_code_before_bold(self):
        assert md_inline('值 `a*b**c` 与 **重点**') == '值 <code>a*b**c</code> 与 <strong>重点</strong>'

    def test_fragment_and_tldr_eliminate_all_five_glitches(self):
        sample_note = (
            "# 20261201 每日复盘解读\n\n"
            "## 综合研判\n\n"
            "**主干：普跌冰点与高低切换——炸板率 53.8% 触发冰点；剔科创沪主板仅 `-0.07%`。**\n\n"
            "---\n\n"
            "1. **第一点**：\n"
            "   - 子项 A `sh.000001`\n"
            "   - 子项 B `sh.990001`\n"
            "2. **第二点**：\n"
            "   - 子项 C\n"
            "3. **第三点**：\n"
            "   - 子项 D\n\n"
            "**基准倾向**：情绪定位 **冰点**，溢价 `+0.44%`。\n"
        )
        frag = md_fragment_to_html(sample_note)
        assert '<h2>20261201 每日复盘解读</h2>' not in frag
        assert '<hr>' in frag and '<p>---</p>' not in frag
        assert '<code>sh.000001</code>' in frag and '`' not in frag
        # 只有一个外层 <ol>，三条主项不断号
        assert frag.count('<ol>') == 1 and frag.count('</ol>') == 1
        assert frag.count('<ul>') == 3

        tldr_fields = _extract_tldr_fields(sample_note)
        tldr_html = _render_tldr(tldr_fields, {'position': '冰点'}, {}, {})
        assert tldr_html is not None
        assert '**' not in tldr_html and '`' not in tldr_html
        assert '<strong>冰点</strong>' in tldr_html
        assert '<code>+0.44%</code>' in tldr_html


# ------------------------------------------------------------------ G5 跨链白名单与规则⑩⑪

class TestG5CheckDigestUpgrades:
    def test_cross_chain_hk_whitelist_clears_189_08_warn(self, tmp_path):
        analysis = tmp_path / 'data' / 'analysis'
        reports = tmp_path / 'doc' / 'reports'
        tmp_dir = tmp_path / 'tmp'
        analysis.mkdir(parents=True)
        reports.mkdir(parents=True)
        tmp_dir.mkdir(parents=True)

        daily_csv = analysis / 'daily_review_20261201.csv'
        daily_csv.write_text('股票代码,股票名称\n600000,浦发银行\n', encoding='utf-8-sig')
        hk_csv = analysis / 'hk_stock_review_20261201.csv'
        hk_csv.write_text('股票代码,股票名称,AH溢价%\n00981,中芯国际,189.08\n', encoding='utf-8-sig')
        rec_json = tmp_dir / 'kline_day_reconcile_20261201.json'
        rec_json.write_text(json.dumps({'kline_rows': 5578, 'clean': True}), encoding='utf-8')
        note = reports / 'daily_review_20261201_digest_note.md'
        note.write_text('中芯国际溢价 189.08%，当日入库 5578 行。\n', encoding='utf-8')

        res = cdn.validate_digest_bundle(note_path=note, csv_path=daily_csv, check_facts=False)
        assert res['ok'] is True
        assert res['warns'] == []

    def test_html_hygiene_and_trunk_concise_and_pct_criteria(self, tmp_path):
        cfg = tmp_path / 'config.yaml'
        cfg.write_text(
            'review:\n  sentiment_rules:\n'
            '    ice: {max_streak_lte: 2, burst_rate_gte: 0.5}\n'
            '    ebb: {premium_mean_lte: 0}\n'
            '    climax: {max_streak_gte: 5, premium_mean_gte: 4.0}\n',
            encoding='utf-8',
        )
        report = tmp_path / 'daily_review_20261201.md'
        report.write_text('情绪定位冰点；指数 ADX 闸门：closed', encoding='utf-8')
        # 含新格式 50.0% 判据 + 故意注入的脏 HTML 残留
        dirty_digest = tmp_path / 'dirty.html'
        dirty_digest.write_text(
            '<details>口径字典</details><p>|Σhist₂|/|Σhist₁| &lt; 1 即背驰</p>'
            '<tr><td>高度≥5 且 溢价≥4.0%</td><td>高度≤2 或 炸板率≥50.0%</td><td>溢价均值≤0%</td></tr>'
            '<div class="tldr"><p>**裸粗体** 与 `裸反引号`</p></div>'
            '<div class="interp"><h2>复盘解读</h2><h2>20261201 每日复盘解读</h2><p>---</p></div>',
            encoding='utf-8',
        )
        long_note = tmp_path / 'note.md'
        long_note.write_text(
            '缠论候选×存疑：0 只。\n精选观察池（非推荐）\n'
            '**主干：' + '这是一段超过六十五字的冗长主干测试文本' * 4 + '**\n'
            '**基准倾向**：观察等企稳。\n',
            encoding='utf-8',
        )
        fails = cdn.run_structural_rules(long_note, dirty_digest, cfg, report)
        assert not any('criteria_cfg' in f for f in fails)  # 50.0% 新阈值通过
        assert any('html_hygiene' in f for f in fails)
        assert any('trunk_concise' in f for f in fails)


# ------------------------------------------------------------------ G6 CLI 内嵌门禁

class TestG6DigestCliGate:
    def test_review_digest_blocks_invalid_note_and_allows_clean_note(self, tmp_path):
        from src.cli.main import cli

        cfg = tmp_path / 'config.yaml'
        cfg.write_text(
            'review:\n  sentiment_rules:\n'
            '    ice: {max_streak_lte: 2, burst_rate_gte: 0.5}\n'
            '    ebb: {premium_mean_lte: 0}\n'
            '    climax: {max_streak_gte: 5, premium_mean_gte: 4.0}\n',
            encoding='utf-8',
        )
        report = tmp_path / 'daily_review_20261201.md'
        report.write_text('情绪定位冰点；指数 ADX 闸门：closed', encoding='utf-8')
        html_p = tmp_path / 'daily_review_20261201_digest.html'
        html_p.write_text(
            '<details>口径字典</details><p>|Σhist₂|/|Σhist₁| &lt; 1 即背驰</p>'
            '<tr><td>高度≥5 且 溢价≥4.0%</td><td>高度≤2 或 炸板率≥50.0%</td><td>溢价均值≤0%</td></tr>'
            '<div class="tldr"><p><strong>主干</strong>：普跌冰点。</p></div>'
            '<div class="interp"><h2>复盘解读</h2><p>正文干净</p></div>',
            encoding='utf-8',
        )

        bad_note = tmp_path / 'bad_note.md'
        bad_note.write_text('缺少主干与交叉披露。\n', encoding='utf-8')
        good_note = tmp_path / 'good_note.md'
        good_note.write_text(
            '## 综合研判\n\n**主干：普跌冰点关闭候选池。**\n\n'
            '**基准倾向**：观察等企稳。\n\n'
            '| 精选观察池（非推荐） | 结果 |\n|---|---|\n| 正式池 | 空 |\n\n'
            '缠论候选×存疑：0 只。\n',
            encoding='utf-8',
        )

        class _DummyCM:
            config_path = str(cfg)

            def load_config(self):
                return {'review': {'output_dir': str(tmp_path)}}

        def _fake_build(cm, as_of=None, interpretation_path=None, output_dir=None):
            return {
                'html_path': str(html_p),
                'as_of': as_of or '20261201',
                'prev_date': '20261130',
                'has_interpretation': True,
                'duration_seconds': 0.1,
            }

        runner = CliRunner()
        with patch('src.cli.main.ConfigManager', return_value=_DummyCM()), \
             patch('src.review.digest.build_digest', side_effect=_fake_build):
            res_bad = runner.invoke(cli, [
                'review', 'digest', '--as-of', '20261201',
                '--interpretation', str(bad_note), '--output-dir', str(tmp_path),
            ])
            assert res_bad.exit_code == 1
            assert '结构校验失败' in res_bad.output

            res_skip = runner.invoke(cli, [
                'review', 'digest', '--as-of', '20261201',
                '--interpretation', str(bad_note), '--output-dir', str(tmp_path),
                '--skip-check',
            ])
            assert res_skip.exit_code == 0

            res_good = runner.invoke(cli, [
                'review', 'digest', '--as-of', '20261201',
                '--interpretation', str(good_note), '--output-dir', str(tmp_path),
            ])
            assert res_good.exit_code == 0
            assert '结构校验通过' in res_good.output
