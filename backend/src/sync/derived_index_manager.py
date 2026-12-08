# -*- coding: utf-8 -*-
"""衍生指数合成管理器（路线 B：沪主板流通市值派许链式正向合成）。

方案依据：doc/上证指数剥离科创板优化与技术方案-V1.0-20261201.md

核心职责：
- 基于本地 ``base_stock_info`` / ``his_kline_day`` / ``base_fundamentals_info``（可选
  ``his_kline_5min`` 精确截面合成高低价），按沪市主板（600/601/603/605，含已退市历史股）
  流通市值加权正向合成「上证剔科创」指数（默认 ``sh.990001`` / ``990001``），幂等写入
  ``trade_index_info``（与 ``sh.000001`` 同表）；
- 同构于 ``sh.000001`` 价格指数口径：
  1. 基日 ``20200721``（2020-07-22 上证综指修订纳入科创板生效日前一交易日）无缝锚定
     ``sh.000001`` 收盘点位，``<= 20200721``（自 ``20190101`` 起）镜像复制 ``sh.000001``
     历史行以支撑 60 日位置 / MA60 / ADX 预热窗口；
  2. 价格指数属性（现金分红除息自然回落，送转拆股消除伪跳变）：总股本未拆分日用
     ``raw_close[t] / raw_close[t-1] - 1`` 体现除息回落；送转拆股日或无 ``raw_close`` 时
     回退 ``change_rate / 100``；
  3. 静态防前视权重：以 ``t-1`` 日（或停牌前最近有效交易日）真实不复权流通市值
     ``raw_close × float_share`` 为权数；停牌股保留在分母中且当日收益为 0；
  4. 新股缓冲期对齐官方规则：常规新股上市满 365 自然日入指，沪市前 10 大市值新股满
     90 自然日快速入指；剔除 ST/*ST；
- 同时支持单日/区间权重贡献归因查询（TopN 拉动/拖累主板权重股），供复盘报告层直接消费。
"""

from __future__ import annotations

import logging
from bisect import bisect_right
from datetime import datetime, timedelta
from typing import Any, Dict, Iterable, List, Optional, Sequence, Tuple

import numpy as np
import pandas as pd

from ..config.config_manager import ConfigManager
from ..database.connection import DatabaseConnection
from .review_common import write_review_report

logger = logging.getLogger(__name__)

#: 缺省「上证剔科创」衍生指数配置（config review.derived_indices 可覆盖）
DEFAULT_SSE_EX_STAR_SPEC: Dict[str, Any] = {
    'code': '990001',
    'ts_code': 'sh.990001',
    'name': '上证剔科创',
    'base_index': 'sh.000001',
    'base_date': '20200721',
    'base_point': 3320.89,
    'mirror_start_date': '20190101',
    'min_listed_days': 365,
    'fast_entry_top_n': 10,
    'fast_entry_days': 90,
    'suspend_carry_days': 120,
    'min_valid_stocks': 100,
}

#: 沪市主板 A 股代码前缀（显式排除 688/689 科创板、900 沪B）
_SH_MAIN_PREFIXES = ('sh.600', 'sh.601', 'sh.603', 'sh.605')


def is_sh_main_ts_code(ts_code: str) -> bool:
    return str(ts_code or '').lower().startswith(_SH_MAIN_PREFIXES)


def _norm_ymd(val: Any) -> Optional[str]:
    if val is None:
        return None
    s = str(val).strip().replace('-', '')
    if len(s) >= 8 and s[:8].isdigit():
        return s[:8]
    return None


def _date_sub_days(ymd: str, days: int) -> str:
    dt = datetime.strptime(ymd, '%Y%m%d') - timedelta(days=int(days))
    return dt.strftime('%Y%m%d')


def _asof_share(
    fmap: Dict[str, Tuple[List[str], List[Optional[float]], List[Optional[float]]]],
    ts_code: str,
    trade_date: str,
) -> Tuple[Optional[float], Optional[float]]:
    """按 disclosure_date <= trade_date 查最近一条 (float_share, total_share)。"""
    entry = fmap.get(ts_code)
    if not entry:
        return None, None
    dates, flts, tots = entry
    idx = bisect_right(dates, trade_date) - 1
    if idx < 0:
        return None, None
    return flts[idx], tots[idx]


def resolve_derived_specs(config: Dict[str, Any]) -> List[Dict[str, Any]]:
    """读取 config review.derived_indices；未配置时返回缺省 sh.990001。"""
    review_cfg = (config or {}).get('review') or {}
    raw_list = review_cfg.get('derived_indices')
    if isinstance(raw_list, list) and raw_list:
        specs: List[Dict[str, Any]] = []
        for item in raw_list:
            if not isinstance(item, dict):
                continue
            merged = dict(DEFAULT_SSE_EX_STAR_SPEC)
            merged.update(item)
            if not merged.get('ts_code') and merged.get('code'):
                merged['ts_code'] = f"sh.{merged['code']}"
            if not merged.get('code') and merged.get('ts_code'):
                merged['code'] = str(merged['ts_code']).split('.')[-1]
            specs.append(merged)
        if specs:
            return specs
    return [dict(DEFAULT_SSE_EX_STAR_SPEC)]


def get_primary_derived_spec(config: Dict[str, Any]) -> Dict[str, Any]:
    """返回主剥离指数规格（默认 sh.990001）。"""
    review_cfg = (config or {}).get('review') or {}
    cmp_cfg = review_cfg.get('sse_split_compare') or {}
    target_ts = cmp_cfg.get('stripped_code') or DEFAULT_SSE_EX_STAR_SPEC['ts_code']
    for spec in resolve_derived_specs(config):
        if spec.get('ts_code') == target_ts:
            return spec
    return resolve_derived_specs(config)[0]


def _pick_single_day_price_return(
    raw_close: Optional[float],
    prev_raw_close: Optional[float],
    total_share: Optional[float],
    prev_total_share: Optional[float],
    change_rate_pct: Optional[float],
    close: Optional[float],
    preclose: Optional[float],
) -> Optional[float]:
    """计算价格指数口径的单股当日收盘收益率（小数，非百分点）。

    规则：
    - 默认（无送转/缩股等总股本拆分，且前后两日不复权价有效）：使用
      ``raw_close / prev_raw_close - 1``，使现金分红除息自然回落，与 ``000001``
      价格指数口径保持一致（消除多年红利复利漂移）；
    - 若发生送转/配股/缩股（总股本变动超过 1%）或缺少 ``raw_close``，或两日不复权
      变动超过 ±25%（拆股/恢复上市/数据异常）：回退 ``change_rate / 100``，最后兜底
      ``close / preclose - 1``。
    """
    fallback: Optional[float] = None
    if change_rate_pct is not None and pd.notna(change_rate_pct):
        fallback = float(change_rate_pct) / 100.0
    elif (close is not None and preclose is not None
          and pd.notna(close) and pd.notna(preclose) and float(preclose) > 0):
        fallback = float(close) / float(preclose) - 1.0

    split_occurred = False
    if (total_share is not None and prev_total_share is not None
            and total_share > 0 and prev_total_share > 0):
        ratio = total_share / prev_total_share
        if abs(ratio - 1.0) > 0.01:
            split_occurred = True

    if (not split_occurred
            and raw_close is not None and prev_raw_close is not None
            and pd.notna(raw_close) and pd.notna(prev_raw_close)
            and float(raw_close) > 0 and float(prev_raw_close) > 0):
        raw_ret = float(raw_close) / float(prev_raw_close) - 1.0
        # 沪主板正常交易日涨跌幅 ±10%（含高股息除息通常仍在 ±25% 内）；
        # 若相对 change_rate 偏差极大且伴随大幅跳空，视为未记录股本事件的拆股/合股，回退 fallback
        if abs(raw_ret) <= 0.25:
            if fallback is None or abs(raw_ret - fallback) <= 0.20:
                return raw_ret
    return fallback


def compute_sse_ex_star_series(
    trade_days: Sequence[str],
    prev_close_exact: float,
    stock_meta: Dict[str, Dict[str, Any]],
    kline_df: pd.DataFrame,
    fundamentals_map: Optional[
        Dict[str, Tuple[List[str], List[Optional[float]], List[Optional[float]]]]
    ] = None,
    min5_df: Optional[pd.DataFrame] = None,
    spec: Optional[Dict[str, Any]] = None,
    seed_trade_days: Optional[Sequence[str]] = None,
    return_attributions: bool = False,
) -> Tuple[List[Dict[str, Any]], Dict[str, Dict[str, Any]]]:
    """纯函数：按路线 B（沪主板流通市值派许链式正向合成）计算逐日指数行。

    Args:
        trade_days: 待生成指数行的交易日升序列表（每项 ``yyyyMMdd``）。
        prev_close_exact: ``trade_days[0]`` 前一交易日的精确收盘点位。
        stock_meta: ``{ts_code: {list_date, delist_date, stock_name}}``（须含退市股）。
        kline_df: 沪主板日 K DataFrame（须涵盖 ``seed_trade_days + trade_days``，列含
            ``ts_code, trade_date, open, close, preclose, raw_close, change_rate,
            volume, amount, is_st, trade_status, float_share, total_share``）。
        fundamentals_map: 可选，日 K 缺股本时的 as-of 查表。
        min5_df: 可选，沪主板 5 分钟 K 线（``ts_code, trade_date, trade_time, close``），
            有覆盖（市值覆盖率 >= 0.8）时截面合成真实日内 ``high / low``。
        spec: 指数规格字典（默认 ``DEFAULT_SSE_EX_STAR_SPEC``）。
        seed_trade_days: 位于 ``trade_days[0]`` 之前的预热交易日升序列表（用于建立
            ``last_state`` 昨日基准市值与停牌延续状态，不产出输出行）。
        return_attributions: 是否返回每日权重归因摘要（Top3 拉动/拖累股等）。

    Returns:
        ``(index_rows, attributions_by_date)``。``index_rows`` 与
        ``DatabaseConnection.upsert_index_klines`` 字段完全兼容。
    """
    cfg = dict(DEFAULT_SSE_EX_STAR_SPEC)
    if spec:
        cfg.update(spec)
    fmap = fundamentals_map or {}
    target_days = [d for d in trade_days if d]
    if not target_days or prev_close_exact is None or prev_close_exact <= 0:
        return [], {}

    seed_days = [d for d in (seed_trade_days or []) if d and d < target_days[0]]
    all_days = list(seed_days) + list(target_days)
    target_set = set(target_days)

    min_listed_days = int(cfg.get('min_listed_days', 365))
    fast_entry_top_n = int(cfg.get('fast_entry_top_n', 10))
    fast_entry_days = int(cfg.get('fast_entry_days', 90))
    suspend_carry_days = int(cfg.get('suspend_carry_days', 120))
    min_valid_stocks = int(cfg.get('min_valid_stocks', 100))

    # 预处理日 K 按日期分组（一次扫描，避免每日整表过滤）
    by_day: Dict[str, List[Tuple]] = {}
    if kline_df is not None and not kline_df.empty:
        df = kline_df.copy()
        for col in ('open', 'close', 'preclose', 'raw_close', 'change_rate',
                    'volume', 'amount', 'float_share', 'total_share'):
            if col not in df.columns:
                df[col] = np.nan
            else:
                df[col] = pd.to_numeric(df[col], errors='coerce')
        if 'is_st' not in df.columns:
            df['is_st'] = False
        if 'trade_status' not in df.columns:
            df['trade_status'] = 1
        df['trade_date'] = df['trade_date'].astype(str)
        df['ts_code'] = df['ts_code'].astype(str)
        df = df[df['ts_code'].str.startswith(_SH_MAIN_PREFIXES)]

        # 一次性补齐缺失的 list_date（回退取首根 K 线日期）
        first_k_date = df.groupby('ts_code')['trade_date'].min().to_dict()
        for code, fd in first_k_date.items():
            meta = stock_meta.setdefault(code, {})
            if not _norm_ymd(meta.get('list_date')):
                meta['list_date'] = fd

        for td, g in df.groupby('trade_date', sort=False):
            by_day[str(td)] = list(zip(
                g['ts_code'].tolist(),
                g['open'].tolist(),
                g['close'].tolist(),
                g['preclose'].tolist(),
                g['raw_close'].tolist(),
                g['change_rate'].tolist(),
                g['volume'].tolist(),
                g['amount'].tolist(),
                g['is_st'].tolist(),
                g['trade_status'].tolist(),
                g['float_share'].tolist(),
                g['total_share'].tolist(),
            ))

    # 预处理 5 分钟 K 线按交易日索引
    min5_by_day: Dict[str, pd.DataFrame] = {}
    if min5_df is not None and not min5_df.empty:
        m5 = min5_df.copy()
        m5['trade_date'] = m5['trade_date'].astype(str)
        m5['ts_code'] = m5['ts_code'].astype(str)
        m5['close'] = pd.to_numeric(m5['close'], errors='coerce')
        m5 = m5[m5['ts_code'].str.startswith(_SH_MAIN_PREFIXES) & m5['close'].notna()]
        for td, g in m5.groupby('trade_date', sort=False):
            min5_by_day[str(td)] = g

    # 跨日状态：ts_code -> {day_idx, raw_close, float_share, total_share, float_mv, is_st}
    last_state: Dict[str, Dict[str, Any]] = {}
    # 新股累计流通市值均值（用于 fast_entry_top_n 快速入指判定，无前视）
    new_stock_mv_sum: Dict[str, float] = {}
    new_stock_mv_cnt: Dict[str, int] = {}

    # 标准化股票元信息
    norm_meta: Dict[str, Tuple[Optional[str], Optional[str], str]] = {}
    for code, m in stock_meta.items():
        norm_meta[code] = (
            _norm_ymd(m.get('list_date')),
            _norm_ymd(m.get('delist_date')),
            str(m.get('stock_name') or code),
        )

    out_rows: List[Dict[str, Any]] = []
    attributions: Dict[str, Dict[str, Any]] = {}
    prev_exact = float(prev_close_exact)

    for day_idx, td in enumerate(all_days):
        day_records = by_day.get(td) or []
        today_map: Dict[str, Tuple] = {rec[0]: rec for rec in day_records}

        if td in target_set and last_state:
            cutoff_normal = _date_sub_days(td, min_listed_days) if min_listed_days > 0 else '99999999'
            cutoff_fast = _date_sub_days(td, fast_entry_days) if fast_entry_days > 0 else '99999999'

            # 计算前一日活跃沪主板流通市值第 fast_entry_top_n 门槛（用于大盘新股 90 日快速入指）
            fast_threshold: Optional[float] = None
            if fast_entry_top_n > 0 and fast_entry_days < min_listed_days:
                active_mvs = sorted(
                    (st['float_mv'] for c, st in last_state.items()
                     if (day_idx - st['day_idx']) <= suspend_carry_days
                     and st['float_mv'] > 0
                     and (not norm_meta.get(c, (None, None, ''))[1]
                          or norm_meta[c][1] > td)),
                    reverse=True,
                )
                if len(active_mvs) >= fast_entry_top_n:
                    fast_threshold = active_mvs[fast_entry_top_n - 1]

            eligible_weights: Dict[str, float] = {}
            eligible_open_ret: Dict[str, float] = {}
            eligible_close_ret: Dict[str, float] = {}
            eligible_preclose_for_m5: Dict[str, float] = {}

            total_mv = 0.0
            total_vol = 0.0
            total_amt = 0.0
            up_cnt = 0
            down_cnt = 0
            traded_cnt = 0
            suspended_cnt = 0

            for ts_code, st in last_state.items():
                if (day_idx - st['day_idx']) > suspend_carry_days:
                    continue
                base_mv = st['float_mv']
                if base_mv <= 0:
                    continue

                ld, dd, _ = norm_meta.get(ts_code, (None, None, ts_code))
                if dd and dd <= td:
                    continue
                if ld:
                    if ld > cutoff_normal:
                        # 未满常规 365 日，检验快速入指（满 90 日且日均流通市值居前 N）
                        if (fast_threshold is not None
                                and ld <= cutoff_fast
                                and new_stock_mv_cnt.get(ts_code, 0) > 0):
                            avg_mv = new_stock_mv_sum[ts_code] / new_stock_mv_cnt[ts_code]
                            if avg_mv < fast_threshold:
                                continue
                        else:
                            continue

                rec = today_map.get(ts_code)
                is_st_today = bool(rec[8]) if rec is not None else bool(st['is_st'])
                if is_st_today:
                    continue

                # 有效在编样本：基准流通市值计入分母
                # 若当日有效交易且流通股本有明确变动（如限售股解禁），盘前权重应使用当日新股本
                eff_mv = base_mv
                r_close = 0.0
                r_open = 0.0

                if rec is not None:
                    (_, op, cl, pre_c, raw_c, chg_pct, vol, amt,
                     _, t_status, fs_today, ts_today) = rec
                    is_traded = (
                        vol is not None and pd.notna(vol) and float(vol) > 0
                        and (t_status is None or pd.isna(t_status) or int(t_status) != 0)
                    )
                    if is_traded:
                        # 解析当日生效股本（用于除权/解禁精准衔接）
                        t_fs = float(fs_today) if (fs_today is not None and pd.notna(fs_today) and float(fs_today) > 0) else None
                        t_ts = float(ts_today) if (ts_today is not None and pd.notna(ts_today) and float(ts_today) > 0) else None
                        if t_fs is None or t_ts is None:
                            af_fs, af_ts = _asof_share(fmap, ts_code, td)
                            t_fs = t_fs or af_fs
                            t_ts = t_ts or af_ts

                        # 限售股解禁（总股本未拆分但流通股本增加）：用不复权昨收 × 新流通股本更新盘前权重
                        prev_ts = st['total_share']
                        prev_fs = st['float_share']
                        if (t_fs and prev_fs and abs(t_fs / prev_fs - 1.0) > 1e-4
                                and (not t_ts or not prev_ts or abs(t_ts / prev_ts - 1.0) <= 0.01)
                                and st['raw_close'] > 0):
                            eff_mv = st['raw_close'] * t_fs

                        # 仅当 st 来自紧邻上一交易日（day_idx - 1）才使用 raw_close/prev_raw_close
                        # 捕获现金分红除息回落；跨日停牌复牌或前一日缺行时回退当日 change_rate 防跨日累积误差
                        adj_prev_raw = st['raw_close'] if st['day_idx'] == day_idx - 1 else None
                        rc = _pick_single_day_price_return(
                            raw_close=raw_c if pd.notna(raw_c) else None,
                            prev_raw_close=adj_prev_raw,
                            total_share=t_ts,
                            prev_total_share=prev_ts,
                            change_rate_pct=chg_pct if pd.notna(chg_pct) else None,
                            close=cl if pd.notna(cl) else None,
                            preclose=pre_c if pd.notna(pre_c) else None,
                        )
                        if rc is not None and abs(rc) <= 0.50:
                            r_close = rc
                        if (op is not None and pre_c is not None
                                and pd.notna(op) and pd.notna(pre_c) and float(pre_c) > 0):
                            ro = float(op) / float(pre_c) - 1.0
                            if abs(ro) <= 0.50:
                                r_open = ro
                            eligible_preclose_for_m5[ts_code] = float(pre_c)

                        traded_cnt += 1
                        total_vol += float(vol)
                        if amt is not None and pd.notna(amt) and float(amt) > 0:
                            total_amt += float(amt)
                        if r_close > 0:
                            up_cnt += 1
                        elif r_close < 0:
                            down_cnt += 1
                    else:
                        suspended_cnt += 1
                else:
                    suspended_cnt += 1

                eligible_weights[ts_code] = eff_mv
                eligible_close_ret[ts_code] = r_close
                eligible_open_ret[ts_code] = r_open
                total_mv += eff_mv

            if total_mv > 0 and traded_cnt >= min_valid_stocks:
                r_close_idx = sum(
                    eligible_weights[c] * eligible_close_ret[c]
                    for c in eligible_weights
                ) / total_mv
                r_open_idx = sum(
                    eligible_weights[c] * eligible_open_ret[c]
                    for c in eligible_weights
                ) / total_mv

                preclose_exact = prev_exact
                close_exact = preclose_exact * (1.0 + r_close_idx)
                open_exact = preclose_exact * (1.0 + r_open_idx)

                # 高低价双模合成：有 5min 截面覆盖 >=80% 市值时精确合成，否则实体包络
                high_exact = max(open_exact, close_exact)
                low_exact = min(open_exact, close_exact)
                hl_mode = 'oc_envelope'
                m5_day = min5_by_day.get(td)
                if m5_day is not None and not m5_day.empty and eligible_preclose_for_m5:
                    m5_hl = _calc_intraday_hl_from_5min(
                        m5_day, eligible_weights, eligible_preclose_for_m5,
                        total_mv, preclose_exact, open_exact, close_exact,
                    )
                    if m5_hl is not None:
                        high_exact, low_exact = m5_hl
                        hl_mode = '5min_cross_section'

                out_rows.append({
                    'ts_code': cfg['ts_code'],
                    'index_code': str(cfg['code']),
                    'index_name': str(cfg['name']),
                    'trade_date': td,
                    'open': round(open_exact, 4),
                    'high': round(high_exact, 4),
                    'low': round(low_exact, 4),
                    'close': round(close_exact, 4),
                    'preclose': round(preclose_exact, 4),
                    'volume': round(total_vol),
                    'amount': round(total_amt, 4),
                    'change_rate': round(r_close_idx * 100.0, 6),
                    'up_count': up_cnt,
                    'down_count': down_cnt,
                })

                if return_attributions:
                    contribs = [
                        (c, norm_meta.get(c, (None, None, c))[2],
                         (eligible_weights[c] / total_mv) * eligible_close_ret[c] * 100.0,
                         eligible_close_ret[c] * 100.0,
                         eligible_weights[c] / total_mv * 100.0)
                        for c in eligible_weights
                    ]
                    pos_top = sorted((x for x in contribs if x[2] > 0),
                                     key=lambda x: x[2], reverse=True)[:5]
                    neg_top = sorted((x for x in contribs if x[2] < 0),
                                     key=lambda x: x[2])[:5]
                    attributions[td] = {
                        'trade_date': td,
                        'hl_mode': hl_mode,
                        'eligible_count': len(eligible_weights),
                        'traded_count': traded_cnt,
                        'suspended_count': suspended_cnt,
                        'total_float_mv_yi': round(total_mv / 1e8, 2),
                        'top_positive': [
                            {'ts_code': c, 'name': n, 'contrib_pp': round(cp, 4),
                             'change_rate': round(r, 2), 'weight_pct': round(w, 2)}
                            for c, n, cp, r, w in pos_top
                        ],
                        'top_negative': [
                            {'ts_code': c, 'name': n, 'contrib_pp': round(cp, 4),
                             'change_rate': round(r, 2), 'weight_pct': round(w, 2)}
                            for c, n, cp, r, w in neg_top
                        ],
                    }

                prev_exact = close_exact
            else:
                logger.warning(
                    '衍生指数 %s 在 %s 有效样本不足（traded=%d, total_mv=%.2f），跳过写入',
                    cfg['ts_code'], td, traded_cnt, total_mv,
                )

        # ---- 当日收尾：刷新 last_state 供下一交易日作为基准静态权重 ----
        for rec in day_records:
            (ts_code, _, cl, _, raw_c, _, vol, _, is_st, t_status, fs, ts) = rec
            p_raw = (float(raw_c) if (raw_c is not None and pd.notna(raw_c) and float(raw_c) > 0)
                     else (float(cl) if (cl is not None and pd.notna(cl) and float(cl) > 0) else None))
            if p_raw is None:
                continue

            f_val = float(fs) if (fs is not None and pd.notna(fs) and float(fs) > 0) else None
            t_val = float(ts) if (ts is not None and pd.notna(ts) and float(ts) > 0) else None
            if f_val is None or t_val is None:
                af_fs, af_ts = _asof_share(fmap, ts_code, td)
                f_val = f_val or af_fs
                t_val = t_val or af_ts
            prev_st = last_state.get(ts_code)
            if f_val is None and prev_st is not None:
                f_val = prev_st['float_share']
            if t_val is None and prev_st is not None:
                t_val = prev_st['total_share']
            if f_val is None or f_val <= 0:
                continue

            fmv = p_raw * f_val
            last_state[ts_code] = {
                'day_idx': day_idx,
                'raw_close': p_raw,
                'float_share': f_val,
                'total_share': t_val,
                'float_mv': fmv,
                'is_st': bool(is_st),
            }
            # 维护上市未满 1 年新股的上市以来日均流通市值（服务 90 日快速入指判定）
            ld = norm_meta.get(ts_code, (None, None, ''))[0]
            if ld and ld <= td and _date_sub_days(td, min_listed_days) < ld:
                new_stock_mv_sum[ts_code] = new_stock_mv_sum.get(ts_code, 0.0) + fmv
                new_stock_mv_cnt[ts_code] = new_stock_mv_cnt.get(ts_code, 0) + 1

    return out_rows, attributions


def _calc_intraday_hl_from_5min(
    m5_day: pd.DataFrame,
    eligible_weights: Dict[str, float],
    eligible_preclose: Dict[str, float],
    total_mv: float,
    preclose_exact: float,
    open_exact: float,
    close_exact: float,
    min_mv_coverage: float = 0.80,
) -> Optional[Tuple[float, float]]:
    """基于 5 分钟 K 线截面合成当日真实最高/最低点（覆盖率不足返回 None）。"""
    sub = m5_day[m5_day['ts_code'].isin(eligible_preclose)].copy()
    if sub.empty:
        return None
    sub['w'] = sub['ts_code'].map(eligible_weights)
    sub['pre'] = sub['ts_code'].map(eligible_preclose)
    sub = sub[(sub['w'] > 0) & (sub['pre'] > 0)]
    if sub.empty:
        return None
    covered_mv = float(sub.groupby('ts_code')['w'].first().sum())
    if covered_mv / total_mv < min_mv_coverage:
        return None
    sub['ret'] = sub['close'] / sub['pre'] - 1.0
    # 防脏 5 分钟 bar 污染振幅
    sub = sub[sub['ret'].abs() <= 0.50]
    if sub.empty:
        return None
    sub['w_ret'] = sub['w'] * sub['ret']
    # 每个分钟切片：未出现该切片的个股按 0（或前一 bar，用 pivot ffill 更精确）
    piv = sub.pivot_table(index='trade_time', columns='ts_code', values='ret', aggfunc='last')
    if piv.empty:
        return None
    piv = piv.sort_index().ffill().fillna(0.0)
    w_vec = np.array([eligible_weights[c] for c in piv.columns], dtype=float)
    idx_rets = piv.to_numpy(dtype=float).dot(w_vec) / total_mv
    pts = preclose_exact * (1.0 + idx_rets)
    hi = max(open_exact, close_exact, float(np.max(pts)))
    lo = min(open_exact, close_exact, float(np.min(pts)))
    return hi, lo


class SseExStarIndexBuilder:
    """「上证剔科创」衍生指数构建器：负责查库、增量/回填递推、幂等落库 trade_index_info。"""

    def __init__(self, config_manager: Optional[ConfigManager] = None,
                 spec: Optional[Dict[str, Any]] = None):
        self.config_manager = config_manager or ConfigManager()
        self.config = self.config_manager.load_config()
        self.db = DatabaseConnection(self.config_manager)
        self.spec = dict(get_primary_derived_spec(self.config))
        if spec:
            self.spec.update(spec)

    # ------------------------------------------------------------------ 公共入口

    def ensure_up_to_date(self, as_of: str, dry_run: bool = False) -> Dict[str, Any]:
        """幂等补齐至 ``as_of``（供 daily_review 前置节点与报告层兜底调用）。

        规则：
        - 若 ``trade_index_info`` 尚无该衍生指数行：自动从 ``base_date`` 全历史回填至 ``as_of``；
        - 若已有历史但水位 ``< as_of``：从已有最新交易日衔接递推补齐至 ``as_of``；
        - 若已有 ``as_of`` 行：按单日刷新重算 ``as_of`` 当日（从 ``as_of`` 前一交易日衔接，
          确保日 K 补采/修复后重跑链即可刷新当日指数），耗时 <0.3s。
        """
        as_of_norm = _norm_ymd(as_of)
        if not as_of_norm:
            raise ValueError(f'非法锚定日: {as_of!r}')

        ts_code = self.spec['ts_code']
        base_date = str(self.spec['base_date'])

        # 检查是否已有基日前镜像与最新水位
        existing_max = self._fetch_max_date(ts_code)
        if existing_max is None or existing_max < base_date:
            return self.execute(
                start_date=str(self.spec.get('mirror_start_date', '20190101')),
                end_date=as_of_norm,
                rebuild=True,
                dry_run=dry_run,
            )

        if existing_max < as_of_norm:
            # 从缺口起点衔接递推至 as_of
            next_start = self._next_trading_day(existing_max)
            if not next_start or next_start > as_of_norm:
                return {'success': True, 'ts_code': ts_code, 'as_of': as_of_norm,
                        'rows': 0, 'mode': 'up_to_date', 'errors': []}
            return self.execute(
                start_date=next_start,
                end_date=as_of_norm,
                rebuild=False,
                dry_run=dry_run,
            )

        # existing_max >= as_of_norm：仅幂等重算 as_of 当日（若 as_of <= base_date 则重刷镜像）
        return self.execute(
            start_date=as_of_norm,
            end_date=as_of_norm,
            rebuild=False,
            dry_run=dry_run,
        )

    def execute(
        self,
        start_date: Optional[str] = None,
        end_date: Optional[str] = None,
        rebuild: bool = False,
        dry_run: bool = False,
        write_report: bool = False,
    ) -> Dict[str, Any]:
        """计算并写入 ``[start_date, end_date]`` 区间的衍生指数行。"""
        started = datetime.now()
        ts_code = self.spec['ts_code']
        base_date = str(self.spec['base_date'])
        mirror_start = str(self.spec.get('mirror_start_date', '20190101'))

        result: Dict[str, Any] = {
            'success': False,
            'ts_code': ts_code,
            'index_code': str(self.spec['code']),
            'index_name': str(self.spec['name']),
            'stats': {
                'mirror_rows': 0, 'calc_rows': 0, 'rows': 0,
                'start_date': None, 'end_date': None,
                'last_date': None, 'last_close': None, 'last_change_rate': None,
            },
            'errors': [],
        }

        try:
            self.db.ensure_review_tables()
            eff_end = _norm_ymd(end_date) or self._latest_kline_date()
            if not eff_end:
                result['errors'].append('his_kline_day 无沪主板日K数据，无法合成衍生指数')
                return result

            if rebuild:
                eff_start = _norm_ymd(start_date) or mirror_start
            else:
                eff_start = _norm_ymd(start_date)
                if not eff_start:
                    existing_max = self._fetch_max_date(ts_code)
                    if existing_max is None or existing_max < base_date:
                        eff_start = mirror_start
                    else:
                        eff_start = self._next_trading_day(existing_max) or eff_end

            if eff_start > eff_end:
                result['success'] = True
                result['stats']['start_date'] = eff_start
                result['stats']['end_date'] = eff_end
                return result

            result['stats']['start_date'] = eff_start
            result['stats']['end_date'] = eff_end

            all_rows: List[Dict[str, Any]] = []

            # 1. 基日及之前（<= base_date）：镜像复制 base_index（sh.000001）
            if eff_start <= base_date:
                mirror_end = min(eff_end, base_date)
                mirror_rows = self._build_mirror_rows(eff_start, mirror_end)
                all_rows.extend(mirror_rows)
                result['stats']['mirror_rows'] = len(mirror_rows)

            # 2. 基日之后（> base_date）：路线 B 正向合成
            calc_start = max(eff_start, self._next_trading_day(base_date) or '99999999')
            if calc_start <= eff_end:
                calc_days = self._fetch_trade_days(calc_start, eff_end)
                if calc_days:
                    prev_day, prev_close = self._resolve_anchor_close(
                        calc_days[0], all_rows
                    )
                    if prev_close is None or prev_close <= 0:
                        result['errors'].append(
                            f'无法确定 {calc_days[0]} 前一交易日锚定收盘点位（请先全量回填）'
                        )
                        return result

                    # 预热窗口：向前多取 suspend_carry_days + 5 个交易日建立停牌与新股日均市值状态
                    seed_n = int(self.spec.get('suspend_carry_days', 120)) + 5
                    seed_days = self._fetch_prev_trade_days(calc_days[0], seed_n)
                    load_start = seed_days[0] if seed_days else (prev_day or calc_days[0])

                    stock_meta = self._load_sh_main_stock_meta()
                    kline_df = self._load_sh_main_kline(load_start, calc_days[-1])
                    fmap = self._load_sh_main_fundamentals(calc_days[-1])
                    # 仅在区间较短（<= 20 个交易日，日常增量或小窗口重算）加载 5min 截面合成高低价
                    min5_df = (self._load_sh_main_5min(calc_days[0], calc_days[-1])
                               if len(calc_days) <= 20 else None)

                    calc_rows, _ = compute_sse_ex_star_series(
                        trade_days=calc_days,
                        prev_close_exact=prev_close,
                        stock_meta=stock_meta,
                        kline_df=kline_df,
                        fundamentals_map=fmap,
                        min5_df=min5_df,
                        spec=self.spec,
                        seed_trade_days=seed_days,
                        return_attributions=False,
                    )
                    all_rows.extend(calc_rows)
                    result['stats']['calc_rows'] = len(calc_rows)

            result['stats']['rows'] = len(all_rows)
            if all_rows:
                last = all_rows[-1]
                result['stats']['last_date'] = last['trade_date']
                result['stats']['last_close'] = last['close']
                result['stats']['last_change_rate'] = last['change_rate']

            if not dry_run and all_rows:
                self.db.upsert_index_klines(all_rows)
            result['success'] = True
        except Exception as exc:
            logger.exception('衍生指数 %s 计算失败: %s', ts_code, exc)
            result['errors'].append(str(exc))
        finally:
            result['duration'] = round((datetime.now() - started).total_seconds(), 2)
            if write_report:
                result['report_path'] = self._write_report(result)
        return result

    # ------------------------------------------------------------------ 内部取数

    def _fetch_max_date(self, ts_code: str) -> Optional[str]:
        rows = self.db.execute_query(
            'SELECT MAX(trade_date) AS mx FROM trade_index_info WHERE ts_code = %s',
            (ts_code,),
        )
        return _norm_ymd(rows[0]['mx']) if rows and rows[0].get('mx') else None

    def _latest_kline_date(self) -> Optional[str]:
        rows = self.db.execute_query(
            "SELECT MAX(trade_date) AS mx FROM his_kline_day WHERE ts_code LIKE 'sh.60%'"
        )
        return _norm_ymd(rows[0]['mx']) if rows and rows[0].get('mx') else None

    def _next_trading_day(self, ymd: str) -> Optional[str]:
        dot = f'{ymd[:4]}-{ymd[4:6]}-{ymd[6:]}'
        rows = self.db.execute_query(
            'SELECT calendar_date FROM base_trade_calendar '
            'WHERE is_trading_day = 1 AND calendar_date > %s '
            'ORDER BY calendar_date ASC LIMIT 1',
            (dot,),
        )
        return _norm_ymd(rows[0]['calendar_date']) if rows else None

    def _fetch_trade_days(self, start_ymd: str, end_ymd: str) -> List[str]:
        s_dot = f'{start_ymd[:4]}-{start_ymd[4:6]}-{start_ymd[6:]}'
        e_dot = f'{end_ymd[:4]}-{end_ymd[4:6]}-{end_ymd[6:]}'
        rows = self.db.execute_query(
            'SELECT calendar_date FROM base_trade_calendar '
            'WHERE is_trading_day = 1 AND calendar_date >= %s AND calendar_date <= %s '
            'ORDER BY calendar_date ASC',
            (s_dot, e_dot),
        )
        return [d for d in (_norm_ymd(r['calendar_date']) for r in (rows or [])) if d]

    def _fetch_prev_trade_days(self, before_ymd: str, n: int) -> List[str]:
        dot = f'{before_ymd[:4]}-{before_ymd[4:6]}-{before_ymd[6:]}'
        rows = self.db.execute_query(
            'SELECT calendar_date FROM base_trade_calendar '
            'WHERE is_trading_day = 1 AND calendar_date < %s '
            'ORDER BY calendar_date DESC LIMIT %s',
            (dot, int(n)),
        )
        out = [d for d in (_norm_ymd(r['calendar_date']) for r in (rows or [])) if d]
        out.reverse()
        return out

    def _build_mirror_rows(self, start_ymd: str, end_ymd: str) -> List[Dict[str, Any]]:
        base_index = str(self.spec.get('base_index', 'sh.000001'))
        rows = self.db.execute_query(
            """
            SELECT trade_date, open, high, low, close, preclose,
                   volume, amount, change_rate, up_count, down_count
            FROM trade_index_info
            WHERE ts_code = %s AND trade_date >= %s AND trade_date <= %s
            ORDER BY trade_date ASC
            """,
            (base_index, start_ymd, end_ymd),
        )
        out: List[Dict[str, Any]] = []
        for r in (rows or []):
            out.append({
                'ts_code': self.spec['ts_code'],
                'index_code': str(self.spec['code']),
                'index_name': str(self.spec['name']),
                'trade_date': _norm_ymd(r['trade_date']),
                'open': float(r['open']) if r.get('open') is not None else None,
                'high': float(r['high']) if r.get('high') is not None else None,
                'low': float(r['low']) if r.get('low') is not None else None,
                'close': float(r['close']) if r.get('close') is not None else None,
                'preclose': float(r['preclose']) if r.get('preclose') is not None else None,
                'volume': float(r['volume']) if r.get('volume') is not None else None,
                'amount': float(r['amount']) if r.get('amount') is not None else None,
                'change_rate': float(r['change_rate']) if r.get('change_rate') is not None else None,
                'up_count': r.get('up_count'),
                'down_count': r.get('down_count'),
            })
        return out

    def _resolve_anchor_close(
        self, first_calc_day: str, pending_rows: List[Dict[str, Any]]
    ) -> Tuple[Optional[str], Optional[float]]:
        """解析首个待算交易日前一交易日的收盘点位（优先刚构造的镜像行，再查库，最后回退配置基点）。"""
        base_date = str(self.spec['base_date'])
        prev_days = self._fetch_prev_trade_days(first_calc_day, 1)
        prev_day = prev_days[-1] if prev_days else None

        if pending_rows and prev_day:
            for r in reversed(pending_rows):
                if r.get('trade_date') == prev_day and r.get('close'):
                    return prev_day, float(r['close'])

        if prev_day:
            rows = self.db.execute_query(
                'SELECT trade_date, close FROM trade_index_info '
                'WHERE ts_code = %s AND trade_date <= %s AND close IS NOT NULL '
                'ORDER BY trade_date DESC LIMIT 1',
                (self.spec['ts_code'], prev_day),
            )
            if rows and rows[0].get('close'):
                return _norm_ymd(rows[0]['trade_date']), float(rows[0]['close'])

        # 首个计算日紧随 base_date：查 base_index 在 base_date 的收盘价，再回退配置 base_point
        if prev_day is None or prev_day == base_date:
            base_index = str(self.spec.get('base_index', 'sh.000001'))
            rows = self.db.execute_query(
                'SELECT trade_date, close FROM trade_index_info '
                'WHERE ts_code = %s AND trade_date <= %s AND close IS NOT NULL '
                'ORDER BY trade_date DESC LIMIT 1',
                (base_index, base_date),
            )
            if rows and rows[0].get('close'):
                return _norm_ymd(rows[0]['trade_date']), float(rows[0]['close'])
            return base_date, float(self.spec.get('base_point', 3320.89))

        return prev_day, None

    def _load_sh_main_stock_meta(self) -> Dict[str, Dict[str, Any]]:
        rows = self.db.execute_query(
            """
            SELECT ts_code, stock_name, list_date, delist_date
            FROM base_stock_info
            WHERE type = '1'
              AND (ts_code LIKE 'sh.600%%' OR ts_code LIKE 'sh.601%%'
                   OR ts_code LIKE 'sh.603%%' OR ts_code LIKE 'sh.605%%')
            """
        )
        return {
            str(r['ts_code']): {
                'stock_name': r.get('stock_name'),
                'list_date': _norm_ymd(r.get('list_date')),
                'delist_date': _norm_ymd(r.get('delist_date')),
            }
            for r in (rows or [])
        }

    def _load_sh_main_kline(self, start_ymd: str, end_ymd: str) -> pd.DataFrame:
        rows = self.db.execute_query(
            """
            SELECT ts_code, trade_date, open, close, preclose, raw_close,
                   change_rate, volume, amount, is_st, trade_status,
                   float_share, total_share
            FROM his_kline_day
            WHERE trade_date >= %s AND trade_date <= %s
              AND (ts_code LIKE 'sh.600%%' OR ts_code LIKE 'sh.601%%'
                   OR ts_code LIKE 'sh.603%%' OR ts_code LIKE 'sh.605%%')
            ORDER BY trade_date ASC, ts_code ASC
            """,
            (start_ymd, end_ymd),
        )
        if not rows:
            return pd.DataFrame()
        return pd.DataFrame(rows)

    def _load_sh_main_fundamentals(
        self, end_ymd: str
    ) -> Dict[str, Tuple[List[str], List[Optional[float]], List[Optional[float]]]]:
        rows = self.db.execute_query(
            """
            SELECT ts_code, disclosure_date, float_share, total_share
            FROM base_fundamentals_info
            WHERE disclosure_date IS NOT NULL AND disclosure_date <= %s
              AND (ts_code LIKE 'sh.600%%' OR ts_code LIKE 'sh.601%%'
                   OR ts_code LIKE 'sh.603%%' OR ts_code LIKE 'sh.605%%')
            ORDER BY ts_code ASC, disclosure_date ASC
            """,
            (end_ymd,),
        )
        fmap: Dict[str, Tuple[List[str], List[Optional[float]], List[Optional[float]]]] = {}
        for r in (rows or []):
            ts_code = str(r['ts_code'])
            d = _norm_ymd(r.get('disclosure_date'))
            if not d:
                continue
            fs = float(r['float_share']) if r.get('float_share') is not None else None
            ts = float(r['total_share']) if r.get('total_share') is not None else None
            if ts_code not in fmap:
                fmap[ts_code] = ([], [], [])
            fmap[ts_code][0].append(d)
            fmap[ts_code][1].append(fs)
            fmap[ts_code][2].append(ts)
        return fmap

    def _load_sh_main_5min(self, start_ymd: str, end_ymd: str) -> Optional[pd.DataFrame]:
        try:
            rows = self.db.execute_query(
                """
                SELECT ts_code, trade_date, trade_time, close
                FROM his_kline_5min
                WHERE trade_date >= %s AND trade_date <= %s
                  AND (ts_code LIKE 'sh.600%%' OR ts_code LIKE 'sh.601%%'
                       OR ts_code LIKE 'sh.603%%' OR ts_code LIKE 'sh.605%%')
                """,
                (start_ymd, end_ymd),
            )
            return pd.DataFrame(rows) if rows else None
        except Exception as e:
            logger.debug('5分钟K线不可用（降级实体包络高低价）: %r', e)
            return None

    def _write_report(self, result: Dict[str, Any]) -> Optional[str]:
        st = result['stats']
        lines = [
            f"# 衍生指数合成报告（{result['index_name']} {result['ts_code']}）",
            '',
            f"- 状态: {'成功' if result['success'] else '失败'}",
            f"- 区间: `{st.get('start_date')}` ~ `{st.get('end_date')}`",
            f"- 写入行数: {st.get('rows', 0)}（镜像 {st.get('mirror_rows', 0)} + 合成 {st.get('calc_rows', 0)}）",
            f"- 最新读数: {st.get('last_date') or '—'} 收盘 {st.get('last_close')} ({st.get('last_change_rate')}%)",
            f"- 耗时: {result.get('duration')}s",
        ]
        if result.get('errors'):
            lines.append('')
            lines.append('## 错误')
            lines.extend(f'- {e}' for e in result['errors'])
        return write_review_report('derived_index_calc', '\n'.join(lines))
