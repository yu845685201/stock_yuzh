# -*- coding: utf-8 -*-
"""上证指数拆分前后（含科创 000001 vs 剔科创 990001）双轨对比纯计算模块。

方案依据：doc/上证指数剥离科创板优化与技术方案-V1.0-20261201.md

设计原则：
- 纯函数、零 DB 访问，聚合层 / 报告渲染层 / Digest 共用同一份结构化输出；
- 严格同日对齐门控：两侧最新业务日必须均等于锚定日 ``as_of`` 才输出差值与判读，
  任一侧滞后或缺失即标 ``status='待核'``，绝不跨日错位相减；
- 输出四态盘面判读（同向共振 / 科创拉动虚胖 / 科创拖累假摔 + 位置背离附注）与
  路线 B 独享的沪主板当日权重贡献 Top3 拉动 / Top3 拖累个股。
"""

from __future__ import annotations

from typing import Any, Dict, List, Optional, Sequence, Tuple

import pandas as pd

_SH_MAIN_PREFIXES = ('sh.600', 'sh.601', 'sh.603', 'sh.605')
_SH_STAR_PREFIXES = ('sh.688', 'sh.689')


def _f(v: Any, nd: int = 2) -> Optional[float]:
    if v is None:
        return None
    try:
        if pd.isna(v):
            return None
        return round(float(v), nd)
    except (TypeError, ValueError):
        return None


def _summarize_index_series(
    rows: Sequence[Dict[str, Any]],
    as_of: str,
    fallback_name: str,
    ts_code: str,
    code: str,
) -> Dict[str, Any]:
    """从升序指数日 K 序列提取当日读数、开盘缺口、5d/20d 累计收益、60d 位置与成交额变动。"""
    if not rows:
        return {
            'available': False, 'name': fallback_name, 'ts_code': ts_code,
            'code': code, 'trade_date': None,
        }
    last = rows[-1]
    last_date = str(last.get('trade_date') or '')
    close = _f(last.get('close'), 2)
    preclose = _f(last.get('preclose'), 2)
    open_p = _f(last.get('open'), 2)
    chg = _f(last.get('change_rate'), 2)
    amt = float(last['amount']) if last.get('amount') is not None and pd.notna(last.get('amount')) else None

    open_gap = None
    if open_p is not None and preclose is not None and preclose > 0:
        open_gap = round((open_p / preclose - 1.0) * 100.0, 2)

    # 5日 / 20日累计涨跌幅（以 close[T] / close[T-n] - 1 精确计算）
    closes = [float(r['close']) for r in rows if r.get('close') is not None and pd.notna(r.get('close'))]
    ret_5d = None
    if len(closes) >= 6 and closes[-6] > 0:
        ret_5d = round((closes[-1] / closes[-6] - 1.0) * 100.0, 2)
    ret_20d = None
    if len(closes) >= 21 and closes[-21] > 0:
        ret_20d = round((closes[-1] / closes[-21] - 1.0) * 100.0, 2)

    # 60日位置百分位（与 aggregator._index_positions 同口径：近 61 根收盘）
    w60 = closes[-61:]
    pos_pct = None
    if len(w60) >= 2:
        lo, hi = min(w60), max(w60)
        if hi > lo:
            pos_pct = round((w60[-1] - lo) / (hi - lo) * 100.0, 1)

    # 成交额较昨日变动%
    amt_yi = round(amt / 1e8, 1) if amt is not None else None
    amt_delta_pct = None
    if amt is not None and len(rows) >= 2:
        prev_amt = rows[-2].get('amount')
        if prev_amt is not None and pd.notna(prev_amt) and float(prev_amt) > 0:
            amt_delta_pct = round((amt / float(prev_amt) - 1.0) * 100.0, 1)

    return {
        'available': last_date == as_of,
        'name': str(last.get('index_name') or fallback_name),
        'ts_code': ts_code,
        'code': code,
        'trade_date': last_date,
        'close': close,
        'preclose': preclose,
        'open': open_p,
        'change_rate': chg,
        'open_gap': open_gap,
        'ret_5d': ret_5d,
        'ret_20d': ret_20d,
        'position_pct': pos_pct,
        'amount_yi': amt_yi,
        'amount_delta_pct': amt_delta_pct,
        'up_count': int(last['up_count']) if last.get('up_count') is not None and pd.notna(last.get('up_count')) else None,
        'down_count': int(last['down_count']) if last.get('down_count') is not None and pd.notna(last.get('down_count')) else None,
    }


def _sh_breadth_and_star_turnover(
    cs_today: Optional[pd.DataFrame],
) -> Dict[str, Any]:
    """从当日全市场截面统计沪市整体 / 沪主板 / 科创板的成交额与涨跌家数（同源分母）。"""
    out: Dict[str, Any] = {
        'sh_up': None, 'sh_down': None, 'sh_traded': None, 'sh_up_ratio': None,
        'main_up': None, 'main_down': None, 'main_traded': None, 'main_up_ratio': None,
        'star_amount_yi': None, 'sh_amount_yi': None, 'main_amount_yi': None,
        'star_amount_share_pct': None,
    }
    if cs_today is None or cs_today.empty or 'ts_code' not in cs_today.columns:
        return out

    df = cs_today.copy()
    ts = df['ts_code'].astype(str).str.lower()
    vol = pd.to_numeric(df['volume'], errors='coerce') if 'volume' in df.columns else pd.Series(0, index=df.index)
    amt = pd.to_numeric(df['amount'], errors='coerce') if 'amount' in df.columns else pd.Series(0, index=df.index)
    chg = pd.to_numeric(df['change_rate'], errors='coerce') if 'change_rate' in df.columns else pd.Series(None, index=df.index)

    is_main = ts.str.startswith(_SH_MAIN_PREFIXES)
    is_star = ts.str.startswith(_SH_STAR_PREFIXES)
    is_sh = is_main | is_star
    traded = vol > 0

    def _stats(mask):
        sub_chg = chg[mask & traded].dropna()
        n = int(len(sub_chg))
        if n <= 0:
            return None, None, 0, None
        up = int((sub_chg > 0).sum())
        dn = int((sub_chg < 0).sum())
        return up, dn, n, round(up / n * 100.0, 1)

    sh_u, sh_d, sh_n, sh_r = _stats(is_sh)
    m_u, m_d, m_n, m_r = _stats(is_main)
    out.update({
        'sh_up': sh_u, 'sh_down': sh_d, 'sh_traded': sh_n, 'sh_up_ratio': sh_r,
        'main_up': m_u, 'main_down': m_d, 'main_traded': m_n, 'main_up_ratio': m_r,
    })

    sh_amt = float(amt[is_sh & traded].fillna(0).sum())
    main_amt = float(amt[is_main & traded].fillna(0).sum())
    star_amt = float(amt[is_star & traded].fillna(0).sum())
    if sh_amt > 0:
        out['sh_amount_yi'] = round(sh_amt / 1e8, 1)
        out['main_amount_yi'] = round(main_amt / 1e8, 1)
        out['star_amount_yi'] = round(star_amt / 1e8, 1)
        out['star_amount_share_pct'] = round(star_amt / sh_amt * 100.0, 1)
    return out


def compute_mainboard_contributions(
    panel: Optional[pd.DataFrame],
    cs_today: Optional[pd.DataFrame],
    prev_date: Optional[str],
    top_n: int = 3,
) -> Dict[str, List[Dict[str, Any]]]:
    """路线 B 白盒归因：基于前一日真实不复权流通市值，计算沪主板当日拉动/拖累 TopN。"""
    empty = {'top_positive': [], 'top_negative': []}
    if (panel is None or panel.empty or cs_today is None or cs_today.empty
            or not prev_date or 'float_share' not in panel.columns):
        return empty

    prev_df = panel[panel['trade_date'].astype(str) == str(prev_date)].copy()
    if prev_df.empty:
        return empty
    prev_df = prev_df[prev_df['ts_code'].astype(str).str.lower().str.startswith(_SH_MAIN_PREFIXES)]
    if prev_df.empty:
        return empty

    raw_c = pd.to_numeric(prev_df['raw_close'], errors='coerce') if 'raw_close' in prev_df.columns else pd.Series(None, index=prev_df.index)
    cl = pd.to_numeric(prev_df['close'], errors='coerce')
    price = raw_c.where(raw_c.notna() & (raw_c > 0), cl)
    fshare = pd.to_numeric(prev_df['float_share'], errors='coerce')
    prev_df['prev_mv'] = price * fshare
    prev_df = prev_df[prev_df['prev_mv'].notna() & (prev_df['prev_mv'] > 0)][['ts_code', 'prev_mv']]
    if prev_df.empty:
        return empty

    today_df = cs_today[cs_today['ts_code'].astype(str).str.lower().str.startswith(_SH_MAIN_PREFIXES)].copy()
    if 'is_st' in today_df.columns:
        today_df = today_df[~today_df['is_st'].fillna(False).astype(bool)]
    merged = prev_df.merge(
        today_df[['ts_code', 'stock_name', 'change_rate', 'volume']],
        on='ts_code', how='left',
    )
    total_mv = float(merged['prev_mv'].sum())
    if total_mv <= 0:
        return empty

    vol = pd.to_numeric(merged['volume'], errors='coerce').fillna(0)
    chg = pd.to_numeric(merged['change_rate'], errors='coerce').fillna(0.0)
    chg = chg.where(vol > 0, 0.0)
    merged['weight_pct'] = merged['prev_mv'] / total_mv * 100.0
    merged['chg'] = chg
    merged['contrib_pp'] = (merged['prev_mv'] / total_mv) * chg

    pos = merged[merged['contrib_pp'] > 0].sort_values('contrib_pp', ascending=False).head(top_n)
    neg = merged[merged['contrib_pp'] < 0].sort_values('contrib_pp', ascending=True).head(top_n)

    def _pack(frame: pd.DataFrame) -> List[Dict[str, Any]]:
        res = []
        for _, r in frame.iterrows():
            ts = str(r['ts_code'])
            res.append({
                'ts_code': ts,
                'code': ts.split('.')[-1],
                'name': str(r.get('stock_name') or ts),
                'change_rate': round(float(r['chg']), 2),
                'weight_pct': round(float(r['weight_pct']), 2),
                'contrib_pp': round(float(r['contrib_pp']), 3),
            })
        return res

    return {'top_positive': _pack(pos), 'top_negative': _pack(neg)}


def build_sse_split_comparison(
    raw_rows: Sequence[Dict[str, Any]],
    stripped_rows: Sequence[Dict[str, Any]],
    as_of: str,
    cs_today: Optional[pd.DataFrame] = None,
    panel: Optional[pd.DataFrame] = None,
    prev_date: Optional[str] = None,
    compare_cfg: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """构建拆分前（000001）与拆分后（990001）全维度对照与四态判读。"""
    cfg = dict(compare_cfg or {})
    raw_code = str(cfg.get('raw_code') or 'sh.000001')
    stripped_code = str(cfg.get('stripped_code') or 'sh.990001')
    div_warn = float(cfg.get('divergence_warn_pct', 0.30))
    pos_warn = float(cfg.get('position_warn_pct', 15.0))

    raw = _summarize_index_series(raw_rows, as_of, '上证指数', raw_code, raw_code.split('.')[-1])
    stripped = _summarize_index_series(stripped_rows, as_of, '上证剔科创', stripped_code, stripped_code.split('.')[-1])

    # 严格同日对齐门控：任一侧缺当日行情即暂停差值对比
    if not raw['available'] or not stripped['available']:
        missing_parts = []
        if not raw['available']:
            missing_parts.append(
                f"{raw['name']}({raw['code']}) 最新停于 {raw['trade_date'] or '空'}"
            )
        if not stripped['available']:
            missing_parts.append(
                f"{stripped['name']}({stripped['code']}) 最新停于 {stripped['trade_date'] or '空'}"
            )
        return {
            'available': False,
            'status': '待核',
            'as_of': as_of,
            'raw': raw,
            'stripped': stripped,
            'reason': '；'.join(missing_parts) + f'（非锚定日 {as_of}，暂停跨日错位对比）',
        }

    breadth = _sh_breadth_and_star_turnover(cs_today)
    # 同步回填沪市/沪主板精确上涨占比
    raw['up_ratio'] = breadth['sh_up_ratio']
    raw['breadth_up'] = breadth['sh_up']
    raw['breadth_down'] = breadth['sh_down']
    raw['breadth_traded'] = breadth['sh_traded']
    stripped['up_ratio'] = breadth['main_up_ratio']
    stripped['breadth_up'] = breadth['main_up']
    stripped['breadth_down'] = breadth['main_down']
    stripped['breadth_traded'] = breadth['main_traded']

    def _diff(a: Optional[float], b: Optional[float], nd: int = 2) -> Optional[float]:
        if a is None or b is None:
            return None
        return round(float(a) - float(b), nd)

    chg_diff = _diff(raw['change_rate'], stripped['change_rate'], 2)
    gap_diff = _diff(raw['open_gap'], stripped['open_gap'], 2)
    pt_diff = _diff(raw['close'], stripped['close'], 2)
    r5_diff = _diff(raw['ret_5d'], stripped['ret_5d'], 2)
    r20_diff = _diff(raw['ret_20d'], stripped['ret_20d'], 2)
    pos_diff = _diff(raw['position_pct'], stripped['position_pct'], 1)
    up_ratio_diff = _diff(raw['up_ratio'], stripped['up_ratio'], 1)

    star_amt_yi = breadth['star_amount_yi']
    star_share = breadth['star_amount_share_pct']
    if star_amt_yi is None and raw['amount_yi'] is not None and stripped['amount_yi'] is not None:
        diff_amt = round(raw['amount_yi'] - stripped['amount_yi'], 1)
        if diff_amt >= 0:
            star_amt_yi = diff_amt
            if raw['amount_yi'] > 0:
                star_share = round(diff_amt / raw['amount_yi'] * 100.0, 1)

    # ---- 四态盘面自动判读 ----
    raw_c = raw['change_rate']
    str_c = stripped['change_rate']
    opposite = bool(
        raw_c is not None and str_c is not None
        and ((raw_c > 0 and str_c < 0) or (raw_c < 0 and str_c > 0))
    )
    significant = bool(
        chg_diff is not None and (abs(chg_diff) >= div_warn or opposite)
    )

    if chg_diff is not None and (chg_diff >= div_warn or (opposite and chg_diff > 0)):
        regime = '科创拉动虚胖'
        verdict = (
            f"科创板正贡献 {chg_diff:+.2f}pp，原上证涨幅显著高于沪主板流通盘（{str_c:+.2f}%）"
        )
        if stripped['up_ratio'] is not None and stripped['up_ratio'] < 40.0:
            verdict += f"；且沪主板上涨家数占比仅 {stripped['up_ratio']:.1f}%，警惕赚指数不赚主板钱"
    elif chg_diff is not None and (chg_diff <= -div_warn or (opposite and chg_diff < 0)):
        regime = '科创拖累假摔'
        verdict = (
            f"科创板负拖累 {chg_diff:+.2f}pp，剥离后沪主板实际表现（{str_c:+.2f}%）"
            f"明显稳于表观上证（{raw_c:+.2f}%），蓝筹承接尚稳"
        )
    else:
        regime = '同向共振'
        verdict = (
            f"拆分前后差值仅 {chg_diff:+.2f}pp（<{div_warn:.2f}pp），"
            f"沪主板与科创板方向一致，原上证指数读数未明显失真"
            if chg_diff is not None else '数据完整，方向一致'
        )

    pos_div = bool(pos_diff is not None and abs(pos_diff) >= pos_warn)
    pos_note = None
    if pos_div and raw['position_pct'] is not None and stripped['position_pct'] is not None:
        side = '高于' if pos_diff > 0 else '低于'
        pos_note = (
            f"位置区间背离：原上证 60 日位置 {raw['position_pct']:.1f}%，"
            f"{side}沪主板（{stripped['position_pct']:.1f}%）{abs(pos_diff):.1f}pp，"
            f"评估超买超卖空间应以沪主板真实水位为准"
        )

    # 首页导语精炼一句（仅显著背离或位置背离时触发）
    lede_note = None
    if significant and raw_c is not None and str_c is not None and chg_diff is not None:
        if chg_diff > 0:
            lede_note = (
                f"上证指数 {raw_c:+.2f}%，剔除科创板后沪主板 {str_c:+.2f}%"
                f"（科创拉动 {chg_diff:+.2f}pp，{regime}）"
            )
        else:
            lede_note = (
                f"上证指数 {raw_c:+.2f}%，剔除科创板后沪主板 {str_c:+.2f}%"
                f"（科创拖累 {chg_diff:+.2f}pp，{regime}）"
            )
    elif pos_note:
        lede_note = pos_note

    contribs = compute_mainboard_contributions(panel, cs_today, prev_date, top_n=3)

    return {
        'available': True,
        'status': 'ok',
        'as_of': as_of,
        'raw': raw,
        'stripped': stripped,
        'diff': {
            'change_rate_pp': chg_diff,
            'open_gap_pp': gap_diff,
            'point_gap': pt_diff,
            'ret_5d_pp': r5_diff,
            'ret_20d_pp': r20_diff,
            'position_pp': pos_diff,
            'star_amount_yi': star_amt_yi,
            'star_amount_share_pct': star_share,
            'up_ratio_pp': up_ratio_diff,
        },
        'regime': regime,
        'significant': significant,
        'opposite_sign': opposite,
        'verdict': verdict,
        'position_divergence': pos_div,
        'position_note': pos_note,
        'lede_note': lede_note,
        'contributions': contribs,
        'thresholds': {'divergence_warn_pct': div_warn, 'position_warn_pct': pos_warn},
    }
