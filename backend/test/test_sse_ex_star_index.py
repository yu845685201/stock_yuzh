# -*- coding: utf-8 -*-
"""上证指数剥离科创板（路线 B）单元测试：
1. 派许链式合成数学准确性：流通市值静态权重、停牌保留分母、现金分红除息自然回落 vs 送转拆股保护、
   新股 365d/90d 快速入指、剔除 ST、日 K 开收盘高低范围；
2. 分析链前置节点（pre_nodes）：配置解析与强校验、ChainEngine 执行顺序与失败降级；
3. 双轨对比引擎（sse_split）：四态判读、同日对齐门控、位置背离提示、权重拉动 Top3；
4. 报告渲染、Digest 双线对比 SVG、情景双开盘缺口、F1 巡检排除 99xxxx 衍生指数。
"""

from __future__ import annotations

import pandas as pd
import pytest

from src.analysis.chain_config import ChainConfig, ModuleSpec, load_chain
from src.analysis.pre_node_registry import build_pre_node
from src.review.digest import svg_dual_sparkline
from src.review.generator import _homepage_bits
from src.review.sections import market_env, tomorrow_plan, yesterday_review
from src.review.sse_split import build_sse_split_comparison, compute_mainboard_contributions
from src.sync.derived_index_manager import (
    DEFAULT_SSE_EX_STAR_SPEC,
    SseExStarIndexBuilder,
    _pick_single_day_price_return,
    compute_sse_ex_star_series,
)
from src.sync.freshness_check_manager import DEFAULT_RULES


def _make_base_kline_rows():
    """构造 2 只沪主板股票 + 1 只科创板股票（应被排除）+ 1 只 ST 股票的两日合成样本。"""
    return pd.DataFrame([
        # Seed 日 20261124：A 流通市值=10*100=1000，B 流通市值=20*150=3000（权重 0.25 vs 0.75）
        {'ts_code': 'sh.600001', 'trade_date': '20261124', 'open': 10.0, 'close': 10.0, 'preclose': 10.0,
         'raw_close': 10.0, 'change_rate': 0.0, 'volume': 1000, 'amount': 10000.0, 'is_st': False,
         'trade_status': 1, 'float_share': 100.0, 'total_share': 100.0},
        {'ts_code': 'sh.601001', 'trade_date': '20261124', 'open': 20.0, 'close': 20.0, 'preclose': 20.0,
         'raw_close': 20.0, 'change_rate': 0.0, 'volume': 2000, 'amount': 40000.0, 'is_st': False,
         'trade_status': 1, 'float_share': 150.0, 'total_share': 150.0},
        # 科创板股票（必须被完全忽略）
        {'ts_code': 'sh.688981', 'trade_date': '20261124', 'open': 100.0, 'close': 100.0, 'preclose': 100.0,
         'raw_close': 100.0, 'change_rate': 0.0, 'volume': 5000, 'amount': 500000.0, 'is_st': False,
         'trade_status': 1, 'float_share': 500.0, 'total_share': 500.0},
        # ST 股票（必须被剔除）
        {'ts_code': 'sh.600999', 'trade_date': '20261124', 'open': 5.0, 'close': 5.0, 'preclose': 5.0,
         'raw_close': 5.0, 'change_rate': 0.0, 'volume': 100, 'amount': 500.0, 'is_st': True,
         'trade_status': 1, 'float_share': 200.0, 'total_share': 200.0},

        # Target 日 20261125：A 涨 +10%（开盘+2%），B 跌 -2%（开盘 0%），科创暴涨 +20%（应零影响）
        {'ts_code': 'sh.600001', 'trade_date': '20261125', 'open': 10.2, 'close': 11.0, 'preclose': 10.0,
         'raw_close': 11.0, 'change_rate': 10.0, 'volume': 1200, 'amount': 13000.0, 'is_st': False,
         'trade_status': 1, 'float_share': 100.0, 'total_share': 100.0},
        {'ts_code': 'sh.601001', 'trade_date': '20261125', 'open': 20.0, 'close': 19.6, 'preclose': 20.0,
         'raw_close': 19.6, 'change_rate': -2.0, 'volume': 1800, 'amount': 35000.0, 'is_st': False,
         'trade_status': 1, 'float_share': 150.0, 'total_share': 150.0},
        {'ts_code': 'sh.688981', 'trade_date': '20261125', 'open': 110.0, 'close': 120.0, 'preclose': 100.0,
         'raw_close': 120.0, 'change_rate': 20.0, 'volume': 9000, 'amount': 1000000.0, 'is_st': False,
         'trade_status': 1, 'float_share': 500.0, 'total_share': 500.0},
        {'ts_code': 'sh.600999', 'trade_date': '20261125', 'open': 5.25, 'close': 5.25, 'preclose': 5.0,
         'raw_close': 5.25, 'change_rate': 5.0, 'volume': 100, 'amount': 525.0, 'is_st': True,
         'trade_status': 1, 'float_share': 200.0, 'total_share': 200.0},
    ])


class TestRouteBMath:
    def test_exact_float_mv_weighting_excludes_star_and_st(self):
        df = _make_base_kline_rows()
        meta = {
            'sh.600001': {'list_date': '20100101', 'delist_date': None, 'stock_name': '主板A'},
            'sh.601001': {'list_date': '20100101', 'delist_date': None, 'stock_name': '主板B'},
            'sh.600999': {'list_date': '20100101', 'delist_date': None, 'stock_name': '*ST测试'},
        }
        spec = {**DEFAULT_SSE_EX_STAR_SPEC, 'min_valid_stocks': 1}
        rows, attrs = compute_sse_ex_star_series(
            trade_days=['20261125'],
            prev_close_exact=3000.0,
            stock_meta=meta,
            kline_df=df,
            spec=spec,
            seed_trade_days=['20261124'],
            return_attributions=True,
        )
        assert len(rows) == 1
        r = rows[0]
        # 权重：A=0.25, B=0.75；预期收盘涨幅 = 0.25*10% + 0.75*(-2%) = +1.00%
        # 预期开盘涨幅 = 0.25*2% + 0.75*0% = +0.50%
        assert r['ts_code'] == 'sh.990001'
        assert r['change_rate'] == pytest.approx(1.0, abs=1e-4)
        assert r['close'] == pytest.approx(3030.0, abs=1e-4)
        assert r['open'] == pytest.approx(3015.0, abs=1e-4)
        assert r['preclose'] == pytest.approx(3000.0, abs=1e-4)
        assert r['amount'] == pytest.approx(48000.0, abs=1e-2)
        assert r['up_count'] == 1
        assert r['down_count'] == 1
        # 归因：A 贡献 +2.5pp，B 贡献 -1.5pp
        attr = attrs['20261125']
        assert attr['top_positive'][0]['ts_code'] == 'sh.600001'
        assert attr['top_positive'][0]['contrib_pp'] == pytest.approx(2.5, abs=1e-3)
        assert attr['top_negative'][0]['ts_code'] == 'sh.601001'
        assert attr['top_negative'][0]['contrib_pp'] == pytest.approx(-1.5, abs=1e-3)

    def test_suspended_stock_remains_in_denominator(self):
        """停牌股必须保留在权重分母中且当日收益为 0（防高估波动）。"""
        df = pd.DataFrame([
            {'ts_code': 'sh.600001', 'trade_date': '20261124', 'open': 10, 'close': 10, 'preclose': 10,
             'raw_close': 10, 'change_rate': 0, 'volume': 100, 'amount': 1000, 'is_st': False,
             'trade_status': 1, 'float_share': 100, 'total_share': 100},
            {'ts_code': 'sh.601001', 'trade_date': '20261124', 'open': 10, 'close': 10, 'preclose': 10,
             'raw_close': 10, 'change_rate': 0, 'volume': 100, 'amount': 1000, 'is_st': False,
             'trade_status': 1, 'float_share': 100, 'total_share': 100},
            # 次日：sh.600001 涨 +10%，sh.601001 停牌无行
            {'ts_code': 'sh.600001', 'trade_date': '20261125', 'open': 11, 'close': 11, 'preclose': 10,
             'raw_close': 11, 'change_rate': 10, 'volume': 100, 'amount': 1100, 'is_st': False,
             'trade_status': 1, 'float_share': 100, 'total_share': 100},
        ])
        meta = {
            'sh.600001': {'list_date': '20100101', 'delist_date': None, 'stock_name': 'A'},
            'sh.601001': {'list_date': '20100101', 'delist_date': None, 'stock_name': 'B'},
        }
        rows, _ = compute_sse_ex_star_series(
            ['20261125'], 3000.0, meta, df,
            spec={**DEFAULT_SSE_EX_STAR_SPEC, 'min_valid_stocks': 1},
            seed_trade_days=['20261124'],
        )
        # 50% 权重涨 +10% + 50% 停牌涨 0% = +5.0%（绝非 +10%！）
        assert rows[0]['change_rate'] == pytest.approx(5.0, abs=1e-4)

    def test_cash_dividend_drops_naturally_while_stock_split_protected(self):
        # 1. 现金分红除息（总股本未变，raw_close 100 -> 95，交易所 change_rate=0%）：价格指数自然回落 -5%
        r_div = _pick_single_day_price_return(
            raw_close=95.0, prev_raw_close=100.0,
            total_share=1000.0, prev_total_share=1000.0,
            change_rate_pct=0.0, close=95.0, preclose=95.0,
        )
        assert r_div == pytest.approx(-0.05, abs=1e-6)

        # 2. 10 送 10 除权（总股本翻倍 1000 -> 2000，raw_close 100 -> 51，交易所 change_rate=+2%）：
        #    切 change_rate 保护，返回 +2% 而非 -49%
        r_split = _pick_single_day_price_return(
            raw_close=51.0, prev_raw_close=100.0,
            total_share=2000.0, prev_total_share=1000.0,
            change_rate_pct=2.0, close=51.0, preclose=50.0,
        )
        assert r_split == pytest.approx(0.02, abs=1e-6)

    def test_daily_kline_high_low_use_open_close_envelope(self):
        """只使用日 K 计算，最高最低分别为合成开盘和收盘中的较大、较小值。"""
        df = _make_base_kline_rows()
        meta = {
            'sh.600001': {'list_date': '20100101', 'delist_date': None, 'stock_name': 'A'},
            'sh.601001': {'list_date': '20100101', 'delist_date': None, 'stock_name': 'B'},
        }
        rows, attrs = compute_sse_ex_star_series(
            ['20261125'], 3000.0, meta, df,
            spec={**DEFAULT_SSE_EX_STAR_SPEC, 'min_valid_stocks': 1},
            seed_trade_days=['20261124'], return_attributions=True,
        )
        assert attrs['20261125']['hl_mode'] == 'oc_envelope'
        assert rows[0]['open'] == pytest.approx(3015.0)
        assert rows[0]['close'] == pytest.approx(3030.0)
        assert rows[0]['high'] == pytest.approx(3030.0)
        assert rows[0]['low'] == pytest.approx(3015.0)

    def test_builder_runs_without_five_minute_data(self, monkeypatch):
        """单日计算只访问日 K 输入，数据库无分钟线表也能输出指数。"""
        class DailyOnlyDb:
            def ensure_review_tables(self):
                pass

            def execute_query(self, *args, **kwargs):
                pytest.fail('日 K 构造过程不应额外查询分钟线表')

        builder = object.__new__(SseExStarIndexBuilder)
        builder.spec = {**DEFAULT_SSE_EX_STAR_SPEC, 'min_valid_stocks': 1}
        builder.db = DailyOnlyDb()
        meta = {
            'sh.600001': {'list_date': '20100101', 'delist_date': None, 'stock_name': 'A'},
            'sh.601001': {'list_date': '20100101', 'delist_date': None, 'stock_name': 'B'},
        }
        monkeypatch.setattr(builder, '_next_trading_day', lambda day: '20200722')
        monkeypatch.setattr(builder, '_fetch_trade_days', lambda start, end: ['20261125'])
        monkeypatch.setattr(builder, '_resolve_anchor_close', lambda day, rows: ('20261124', 3000.0))
        monkeypatch.setattr(builder, '_fetch_prev_trade_days', lambda day, n: ['20261124'])
        monkeypatch.setattr(builder, '_load_sh_main_stock_meta', lambda: meta)
        monkeypatch.setattr(builder, '_load_sh_main_kline', lambda start, end: _make_base_kline_rows())
        monkeypatch.setattr(builder, '_load_sh_main_fundamentals', lambda end: {})
        result = builder.execute(start_date='20261125', end_date='20261125', dry_run=True)
        assert result['success'], result['errors']
        assert result['stats']['calc_rows'] == 1
        assert result['stats']['last_close'] == pytest.approx(3030.0)

    def test_new_stock_buffer_365d(self):
        df = _make_base_kline_rows()
        # 设 sh.601001 上市仅 30 天（未满 365 日且未满 90 日），不应入指
        meta = {
            'sh.600001': {'list_date': '20100101', 'delist_date': None, 'stock_name': '老股A'},
            'sh.601001': {'list_date': '20261025', 'delist_date': None, 'stock_name': '次新B'},
        }
        rows, _ = compute_sse_ex_star_series(
            ['20261125'], 3000.0, meta, df,
            spec={**DEFAULT_SSE_EX_STAR_SPEC, 'min_valid_stocks': 1},
            seed_trade_days=['20261124'],
        )
        # 只有老股 A 入指（+10%）
        assert rows[0]['change_rate'] == pytest.approx(10.0, abs=1e-4)

    def test_missing_prev_day_uses_single_day_change_rate_not_multi_day_raw_ratio(self):
        """若个股前一日缺行，复出日必须使用当日 change_rate，禁止跨多日用 raw_close 相除。"""
        df = pd.DataFrame([
            # Day0: raw_close=10
            {'ts_code': 'sh.600001', 'trade_date': '20261125', 'open': 10, 'close': 10, 'preclose': 10,
             'raw_close': 10.0, 'change_rate': 0.0, 'volume': 100, 'amount': 1000, 'is_st': False,
             'trade_status': 1, 'float_share': 100, 'total_share': 100},
            # Day1 (20261126): 该股缺行（但大盘正常交易，假设另一股在交易）
            {'ts_code': 'sh.601001', 'trade_date': '20261125', 'open': 10, 'close': 10, 'preclose': 10,
             'raw_close': 10.0, 'change_rate': 0.0, 'volume': 100, 'amount': 1000, 'is_st': False,
             'trade_status': 1, 'float_share': 100, 'total_share': 100},
            {'ts_code': 'sh.601001', 'trade_date': '20261126', 'open': 10, 'close': 10, 'preclose': 10,
             'raw_close': 10.0, 'change_rate': 0.0, 'volume': 100, 'amount': 1000, 'is_st': False,
             'trade_status': 1, 'float_share': 100, 'total_share': 100},
            # Day2 (20261127): sh.600001 实际 1126 收 11、1127 收 10.89（当日真实跌 -1.0%，但相对 1125 是 +8.9%）
            {'ts_code': 'sh.600001', 'trade_date': '20261127', 'open': 11.0, 'close': 10.89, 'preclose': 11.0,
             'raw_close': 10.89, 'change_rate': -1.0, 'volume': 100, 'amount': 1089, 'is_st': False,
             'trade_status': 1, 'float_share': 100, 'total_share': 100},
            {'ts_code': 'sh.601001', 'trade_date': '20261127', 'open': 10.0, 'close': 10.0, 'preclose': 10.0,
             'raw_close': 10.0, 'change_rate': 0.0, 'volume': 100, 'amount': 1000, 'is_st': False,
             'trade_status': 1, 'float_share': 100, 'total_share': 100},
        ])
        meta = {
            'sh.600001': {'list_date': '20100101', 'delist_date': None, 'stock_name': 'A'},
            'sh.601001': {'list_date': '20100101', 'delist_date': None, 'stock_name': 'B'},
        }
        rows, _ = compute_sse_ex_star_series(
            ['20261126', '20261127'], 3000.0, meta, df,
            spec={**DEFAULT_SSE_EX_STAR_SPEC, 'min_valid_stocks': 1},
            seed_trade_days=['20261125'],
        )
        # 20261127: 50% 权重 A(-1.0%) + 50% 权重 B(0.0%) = -0.50%（绝不能误算成 +4.45%！）
        assert rows[1]['change_rate'] == pytest.approx(-0.5, abs=1e-4)


class TestPreNodesAndFreshness:
    def test_daily_review_mounts_sse_ex_star_pre_node(self):
        chain = load_chain('daily_review')
        assert [p.name_en for p in chain.pre_nodes] == ['sse_ex_star_index']

    def test_unknown_pre_node_rejected(self):
        with pytest.raises(ValueError, match='未知前置节点'):
            build_pre_node('no_such_pre_node')

    def test_freshness_rule_excludes_derived_99_prefix(self):
        idx_rule = next(r for r in DEFAULT_RULES if r['table'] == 'trade_index_info')
        assert 'where_clause' in idx_rule
        assert '99' in idx_rule['where_clause']


class TestSseSplitComparisonAndRender:
    @staticmethod
    def _series(name, base_close, chg_today, open_ratio=1.0, amt=8000e8, days=61, end_date='20261201'):
        out = []
        for i in range(days - 1):
            d = f'202609{i + 1:02d}' if i < 28 else f'202610{i - 27:02d}'
            c = base_close * (0.95 + 0.05 * i / max(days - 2, 1))
            out.append({
                'index_name': name, 'trade_date': d, 'open': c, 'high': c, 'low': c,
                'close': c, 'preclose': c, 'volume': 1e9, 'amount': amt, 'change_rate': 0.0,
                'up_count': 500, 'down_count': 500,
            })
        prev_c = out[-1]['close']
        c_today = prev_c * (1.0 + chg_today / 100.0)
        out.append({
            'index_name': name, 'trade_date': end_date,
            'open': prev_c * open_ratio, 'high': max(prev_c * open_ratio, c_today),
            'low': min(prev_c * open_ratio, c_today),
            'close': c_today, 'preclose': prev_c, 'volume': 1e9, 'amount': amt * 1.1,
            'change_rate': chg_today, 'up_count': 600, 'down_count': 400,
        })
        return out

    def test_regime_star_drag_and_render_blocks(self):
        raw_s = self._series('上证指数', 3600.0, -0.58, open_ratio=0.999, amt=8800e8)
        str_s = self._series('上证剔科创', 3500.0, -0.06, open_ratio=1.001, amt=5700e8)
        cmp = build_sse_split_comparison(raw_s, str_s, '20261201')
        assert cmp['available'] is True
        assert cmp['regime'] == '科创拖累假摔'
        assert cmp['significant'] is True
        assert cmp['diff']['change_rate_pp'] == pytest.approx(-0.52, abs=1e-2)
        assert cmp['lede_note'] and '科创拖累' in cmp['lede_note']

        # 验证报告章节渲染与首页导语接线
        blocks = market_env.build(
            {'available': True, 'data': {'indices': [], 'sse_split': cmp}},
            {'available': False},
            volume_price={'available': True, 'data': {
                'anchors': [
                    {'name': '上证指数', 'amount_yi': 8800, 'r5': 1.2, 'chg': -0.58,
                     'volume_state': '放量', 'quad': '放量跌', 'verdict': '恐慌抛售', 'trend_5d': '递增'},
                    {'name': '上证剔科创', 'amount_yi': 5700, 'r5': 0.95, 'chg': -0.06,
                     'volume_state': '温和', 'quad': '温和盘整', 'verdict': '观望', 'trend_5d': '平稳'},
                ],
                'sse_vp_divergence': '沪市内部量价分歧：上证指数为「放量跌」，而上证剔科创为「温和盘整」',
            }},
        )
        all_txt = ' '.join(str(b.get('text', '')) for b in blocks)
        assert '上证指数拆分对比' in all_txt
        assert '科创拖累假摔' in all_txt
        assert '沪市内部量价分歧' in all_txt

        lede = _homepage_bits({'as_of': '20261201', 'market_env': {'data': {'sse_split': cmp}}})
        assert any('科创拖累' in str(x) for x in lede)

    def test_same_day_alignment_guard_blocks_stale_raw_index(self):
        raw_s = self._series('上证指数', 3600.0, 0.5, end_date='20261130')  # 滞后一日
        str_s = self._series('上证剔科创', 3500.0, 0.1, end_date='20261201')
        cmp = build_sse_split_comparison(raw_s, str_s, '20261201')
        assert cmp['available'] is False
        assert cmp['status'] == '待核'
        assert '20261130' in cmp['reason']

    def test_dual_sparkline_and_shadow_gate_and_scenario_open_gap(self):
        svg = svg_dual_sparkline('上证指数', [3500.0, 3550.0, 3600.0],
                                 '上证剔科创', [3400.0, 3420.0, 3434.0],
                                 ['20261125', '20261126', '20261127'])
        assert '<svg' in svg and '上证指数 vs 上证剔科创' in svg

        note = tomorrow_plan._gate_note({
            'gate': 'full', 'index': 'sh.000001', 'adx': 26.5, 'adx_rising': True,
            'close': 3600.0, 'ma20': 3500.0, 'ma60': 3400.0, 'market_weak': False,
            'compare': {
                'index': 'sh.990001', 'name': '上证剔科创', 'as_of': '20261201',
                'gate': 'closed', 'adx': 18.0, 'adx_rising': False,
                'close': 3380.0, 'ma20': 3450.0, 'ma60': 3480.0,
                'market_weak': True, 'hl_envelope_only': False,
                'divergent': True, 'divergence_note': '趋势结构背离测试',
            },
        }, market_weak=False)
        assert '对照影子闸门' in note and '趋势结构背离测试' in note

        sc_blocks = yesterday_review._scenario_blocks({
            'status': '记录', 'triggered': 'P1', 'completeness': '两锚有效',
            'expectation': '低开', 'open_gap': -0.45,
            'open_gap_stripped': -0.08, 'open_gap_diff_pp': -0.37,
            'fulfilled': '成立', 'moves': [],
        })
        assert any('剔科创沪主板 -0.08%' in str(b.get('text', '')) for b in sc_blocks)
