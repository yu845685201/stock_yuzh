"""复盘报告前置数据就绪度门禁（T-11，数据采集质量与追赶效率详细技术方案 §2.2）。

分级策略（按对结论失真度划分）：
- L0 ``BLOCKED``：核心行情层缺失（全市场日K覆盖率 <98%、盘后包对账缺已成交股、
  六大核心指数缺当日行情）→ 默认拒绝生成正式报告（抛出 :class:`ReviewDataNotReadyError`）；
  传入 ``allow_partial=True`` 时仅允许输出带显眼警示横幅的草稿，且不写聚合缓存、
  不写 ``review_prediction_daily``。
- L1 ``PROVISIONAL``：策略过滤与资金主层缺失（分笔资金流 <95%、封板统计 <90%、
  近 3 日公告为空、17:30 后龙虎榜明细为空）→ 允许生成暂定稿（PROVISIONAL），
  首页顶部置红警示，且强制锁定正式候选发布（由 ``candidate_publication`` 配合闭锁）。
- L2 ``DEGRADED_NOTE``：辅助参考锚局部缺口（ETF 份额缺所、两融缺所、宏观指标陈旧、
  外围日K部分标的滞后）→ 允许生成报告，顶部挂降级提示横幅，局部锚单列降级不合成假值。
- ``READY``：所有门禁通过，正常出报。
"""

from __future__ import annotations

import logging
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional, Sequence, Tuple

from ..analysis.candidate_veto import lhb_published

logger = logging.getLogger(__name__)

#: L0 必齐核心宽基指数（缺失任一只即阻断）
CORE_INDICES: Tuple[str, ...] = (
    'sh.000001', 'sz.399001', 'sh.000300',
    'sh.000905', 'sh.000852', 'sh.932000',
)

#: 宏观指标日频代码（其余视作月频/低频）
MACRO_DAILY_CODES = frozenset({'SHIBOR_ON', 'SHIBOR_1W', 'SHIBOR_1M'})


class ReviewDataNotReadyError(ValueError):
    """L0 核心行情数据未就绪异常（继承 ValueError 以兼容既有 CLI 失败退出码）。"""

    def __init__(self, message: str, readiness: Optional[Dict[str, Any]] = None):
        super().__init__(message)
        self.readiness: Dict[str, Any] = readiness or {}


def _as_tuples(rows: Any) -> List[tuple]:
    """统一 DataReader._query（tuple 行）与 DatabaseConnection.execute_query（dict 行）。"""
    if not rows:
        return []
    first = rows[0]
    if isinstance(first, dict):
        return [tuple(r.values()) for r in rows]
    return [tuple(r) for r in rows]


def _days_between(d_old: str, d_new: str) -> Optional[int]:
    try:
        a = datetime.strptime(str(d_old).replace('-', '')[:8], '%Y%m%d').date()
        b = datetime.strptime(str(d_new).replace('-', '')[:8], '%Y%m%d').date()
        return (b - a).days
    except Exception:
        return None


class ReviewReadinessGate:
    """复盘报告前置数据就绪度体检器（只读）。"""

    def __init__(self, db_or_reader: Any, config: Optional[Dict[str, Any]] = None):
        self.db = db_or_reader
        self.config = config or {}

    def _query(self, sql: str, params: Sequence[Any] = ()) -> List[tuple]:
        if hasattr(self.db, '_query'):
            rows = self.db._query(sql, tuple(params) if params else None)
        elif hasattr(self.db, 'execute_query'):
            rows = self.db.execute_query(sql, tuple(params) if params else None)
        else:
            return []
        return _as_tuples(rows)

    def evaluate(
        self,
        as_of: str,
        now: Optional[datetime] = None,
        reconcile_missing_traded: Optional[int] = None,
    ) -> Dict[str, Any]:
        """评估锚定日 as_of 的数据就绪度等级与全部明细原因。"""
        as_of_s = str(as_of).replace('-', '')[:8]
        review_cfg = self.config.get('review') or {}
        gate_cfg = review_cfg.get('readiness_gate') or {}

        l0_min_kline = float(gate_cfg.get('l0_min_kline_coverage', 0.98))
        l0_max_missing = int(gate_cfg.get('l0_max_missing_traded', 0))
        core_indices = list(gate_cfg.get('l0_core_indices') or CORE_INDICES)
        l1_min_mf = float(gate_cfg.get('l1_min_money_flow_coverage', 0.95))
        l1_min_seal = float(gate_cfg.get('l1_min_seal_coverage', 0.90))
        l2_macro_daily_days = int(gate_cfg.get('l2_macro_daily_max_days', 5))
        l2_macro_monthly_days = int(gate_cfg.get('l2_macro_monthly_max_days', 50))

        blocked: List[str] = []
        provisional: List[str] = []
        degraded: List[str] = []
        metrics: Dict[str, Any] = {}

        # ---------------- L0：核心行情（缺则阻断） ----------------
        kline_rows = 0
        prev_kline_rows = 0
        try:
            r1 = self._query(
                "SELECT COUNT(*) FROM his_kline_day WHERE trade_date = %s",
                (as_of_s,),
            )
            kline_rows = int(r1[0][0] or 0) if r1 else 0
            r0 = self._query(
                "SELECT COUNT(*) FROM his_kline_day "
                "WHERE trade_date = (SELECT MAX(trade_date) FROM his_kline_day WHERE trade_date < %s)",
                (as_of_s,),
            )
            prev_kline_rows = int(r0[0][0] or 0) if r0 else 0
        except Exception as e:
            logger.warning('就绪门禁查询 his_kline_day 失败: %r', e)

        metrics['kline_rows'] = kline_rows
        metrics['kline_prev_rows'] = prev_kline_rows
        if kline_rows <= 0:
            blocked.append(f'当日日K his_kline_day({as_of_s}) 无记录')
        elif prev_kline_rows > 0:
            cov = kline_rows / prev_kline_rows
            metrics['kline_coverage_ratio'] = round(cov, 4)
            if cov < l0_min_kline:
                blocked.append(
                    f'日K覆盖率不足 {cov:.1%} < {l0_min_kline:.0%}'
                    f'（{kline_rows}/{prev_kline_rows}）'
                )

        if reconcile_missing_traded is not None:
            metrics['reconcile_missing_traded'] = int(reconcile_missing_traded)
            if int(reconcile_missing_traded) > l0_max_missing:
                blocked.append(
                    f'盘后包对账存在 {int(reconcile_missing_traded)} 只已成交个股缺失日K'
                    f'（阈值 ≤{l0_max_missing}）'
                )

        present_indices: set = set()
        try:
            idx_rows = self._query(
                "SELECT DISTINCT ts_code FROM trade_index_info "
                "WHERE trade_date = %s AND ts_code = ANY(%s)",
                (as_of_s, core_indices),
            )
            present_indices = {str(r[0]) for r in idx_rows}
        except Exception as e:
            logger.warning('就绪门禁查询 trade_index_info 失败: %r', e)
        missing_indices = [c for c in core_indices if c not in present_indices]
        metrics['missing_core_indices'] = missing_indices
        if missing_indices:
            blocked.append(f'核心宽基指数缺当日行情: {", ".join(missing_indices)}')

        # ---------------- L1：策略主层（缺则 PROVISIONAL 并锁定正式候选） ----------------
        try:
            mf_r = self._query(
                "SELECT COUNT(*) FROM money_flow_daily WHERE trade_date = %s",
                (as_of_s,),
            )
            mf_rows = int(mf_r[0][0] or 0) if mf_r else 0
            metrics['money_flow_rows'] = mf_rows
            if kline_rows > 0:
                mf_cov = mf_rows / kline_rows
                metrics['money_flow_coverage'] = round(mf_cov, 4)
                if mf_cov < l1_min_mf:
                    provisional.append(
                        f'分笔资金流覆盖率不足 {mf_cov:.1%} < {l1_min_mf:.0%}'
                        f'（{mf_rows}/{kline_rows}）'
                    )
        except Exception as e:
            logger.warning('就绪门禁查询 money_flow_daily 失败: %r', e)

        try:
            seal_r = self._query(
                "SELECT COUNT(*) FROM limit_seal_stats_daily WHERE trade_date = %s",
                (as_of_s,),
            )
            seal_rows = int(seal_r[0][0] or 0) if seal_r else 0
            metrics['seal_rows'] = seal_rows
            sent_r = self._query(
                "SELECT limit_up_count FROM sentiment_metrics_daily WHERE trade_date = %s",
                (as_of_s,),
            )
            lu_cnt = int(sent_r[0][0] or 0) if (sent_r and sent_r[0][0] is not None) else None
            metrics['limit_up_count'] = lu_cnt
            if lu_cnt and lu_cnt > 0:
                seal_cov = seal_rows / lu_cnt
                metrics['seal_coverage'] = round(seal_cov, 4)
                if seal_cov < l1_min_seal:
                    provisional.append(
                        f'涨停封板统计覆盖率不足 {seal_cov:.1%} < {l1_min_seal:.0%}'
                        f'（{seal_rows}/{lu_cnt}）'
                    )
            elif kline_rows > 0 and seal_rows == 0:
                provisional.append(f'涨停封板统计 limit_seal_stats_daily({as_of_s}) 为空')
        except Exception as e:
            logger.warning('就绪门禁查询 limit_seal_stats_daily 失败: %r', e)

        try:
            end_dt = datetime.strptime(as_of_s, '%Y%m%d')
            start_s = (end_dt - timedelta(days=2)).strftime('%Y%m%d')
            ann_r = self._query(
                "SELECT COUNT(*) FROM announcement_daily WHERE ann_date BETWEEN %s AND %s",
                (start_s, as_of_s),
            )
            ann_cnt = int(ann_r[0][0] or 0) if ann_r else 0
            metrics['announcement_3d_count'] = ann_cnt
            if ann_cnt <= 0:
                provisional.append(f'近 3 日公告表 announcement_daily({start_s}~{as_of_s}) 为空（减持 VETO 失效风险）')
        except Exception as e:
            logger.warning('就绪门禁查询 announcement_daily 失败: %r', e)

        lhb_due = lhb_published(as_of_s, now=now)
        metrics['lhb_published'] = lhb_due
        if lhb_due:
            try:
                lhb_r = self._query(
                    "SELECT COUNT(*) FROM lhb_detail WHERE trade_date = %s",
                    (as_of_s,),
                )
                lhb_cnt = int(lhb_r[0][0] or 0) if lhb_r else 0
                metrics['lhb_rows'] = lhb_cnt
                if lhb_cnt <= 0:
                    provisional.append(f'龙虎榜明细 lhb_detail({as_of_s}) 为空（卖一占比 VETO 失效风险）')
            except Exception as e:
                logger.warning('就绪门禁查询 lhb_detail 失败: %r', e)

        # ---------------- L2：辅助参考锚（缺则降级标注，不阻断出报） ----------------
        try:
            etf_r = self._query(
                "SELECT DISTINCT exchange FROM etf_scale_daily WHERE trade_date = %s",
                (as_of_s,),
            )
            etf_ex = sorted({str(r[0]).lower() for r in etf_r if r and r[0]})
            metrics['etf_exchanges'] = etf_ex
            missing_etf = [ex for ex in ('sse', 'szse') if ex not in etf_ex]
            if missing_etf:
                degraded.append(
                    f'ETF 份额当日缺交易所（缺 {",".join(missing_etf)}，已禁止单边相减）'
                )
        except Exception as e:
            logger.warning('就绪门禁查询 etf_scale_daily 失败: %r', e)

        try:
            m_r = self._query(
                "SELECT trade_date, "
                "SUM(CASE WHEN ts_code LIKE 'sh.%%' THEN 1 ELSE 0 END), "
                "SUM(CASE WHEN ts_code LIKE 'sz.%%' THEN 1 ELSE 0 END) "
                "FROM margin_trade_daily "
                "WHERE trade_date = (SELECT MAX(trade_date) FROM margin_trade_daily WHERE trade_date <= %s) "
                "GROUP BY trade_date",
                (as_of_s,),
            )
            if m_r:
                m_date, sh_n, sz_n = str(m_r[0][0]), int(m_r[0][1] or 0), int(m_r[0][2] or 0)
                metrics['margin_latest_date'] = m_date
                metrics['margin_counts'] = {'sse': sh_n, 'szse': sz_n}
                if sh_n == 0 or sz_n == 0:
                    miss_m = '沪市' if sh_n == 0 else '深市'
                    degraded.append(f'两融最新日 {m_date} 缺失{miss_m}明细（单所数据不合成双市合计）')
        except Exception as e:
            logger.warning('就绪门禁查询 margin_trade_daily 失败: %r', e)

        try:
            mac_r = self._query(
                "SELECT indicator_code, MAX(trade_date) FROM macro_indicator_daily "
                "WHERE trade_date <= %s GROUP BY indicator_code",
                (as_of_s,),
            )
            stale_macros = []
            for code, mdate in mac_r:
                c = str(code)
                gap = _days_between(str(mdate), as_of_s)
                limit_d = l2_macro_daily_days if c in MACRO_DAILY_CODES else l2_macro_monthly_days
                if gap is not None and gap > limit_d:
                    stale_macros.append(f'{c}({mdate})')
            metrics['macro_stale_codes'] = stale_macros
            if stale_macros:
                degraded.append(
                    f'宏观指标存在陈旧项（{", ".join(stale_macros[:4])}'
                    + (f' 等{len(stale_macros)}项' if len(stale_macros) > 4 else '') + '）'
                )
        except Exception as e:
            logger.warning('就绪门禁查询 macro_indicator_daily 失败: %r', e)

        try:
            hsi_r = self._query(
                "SELECT MAX(trade_date) FROM overseas_kline_day "
                "WHERE market_code = 'hkHSI' AND trade_date <= %s",
                (as_of_s,),
            )
            expected_hk = str(hsi_r[0][0]) if (hsi_r and hsi_r[0][0]) else None
            if expected_hk:
                hk_codes = [
                    e.get('code') for e in ((self.config.get('review_sync') or {})
                                            .get('overseas_kline_stocks') or [])
                    if e.get('code')
                ]
                if hk_codes:
                    ok_r = self._query(
                        "SELECT market_code, MAX(trade_date) FROM overseas_kline_day "
                        "WHERE market_code = ANY(%s) AND trade_date <= %s GROUP BY market_code",
                        (hk_codes, as_of_s),
                    )
                    by_c = {str(c): str(d) for c, d in ok_r if d}
                    lag_codes = [c for c in hk_codes if by_c.get(c, '') < expected_hk]
                    metrics['overseas_lag_codes'] = lag_codes
                    if lag_codes:
                        degraded.append(
                            f'港股日K存在 {len(lag_codes)} 只滞后于恒指({expected_hk})：'
                            + ', '.join(lag_codes[:5])
                        )
        except Exception as e:
            logger.warning('就绪门禁查询 overseas_kline_day 失败: %r', e)

        if blocked:
            level = 'BLOCKED'
        elif provisional:
            level = 'PROVISIONAL'
        elif degraded:
            level = 'DEGRADED_NOTE'
        else:
            level = 'READY'

        return {
            'as_of': as_of_s,
            'level': level,
            'blocked_reasons': blocked,
            'provisional_reasons': provisional,
            'degraded_notes': degraded,
            'metrics': metrics,
        }


def readiness_banner_blocks(readiness: Optional[Dict[str, Any]]) -> List[Dict[str, Any]]:
    """根据就绪度结果生成置顶数据质量横幅 blocks（READY 返回空，不增冗余噪音）。"""
    if not readiness:
        return []
    level = str(readiness.get('level') or 'READY')
    if level == 'READY':
        return []
    blocked = readiness.get('blocked_reasons') or []
    provisional = readiness.get('provisional_reasons') or []
    degraded = readiness.get('degraded_notes') or []

    if level == 'BLOCKED':
        title = '⛔ 数据质量门禁：BLOCKED（草稿模式——核心行情未就绪，禁止作为正式复盘结论，未写入缓存与预测表）'
        items = [f'L0阻断：{r}' for r in blocked] + [f'L1缺口：{r}' for r in provisional]
    elif level == 'PROVISIONAL':
        title = '⚠ 数据质量门禁：PROVISIONAL（暂定稿——策略主层或 VETO 数据未齐，正式右侧候选已锁定暂缓发布）'
        items = [f'L1暂定：{r}' for r in provisional] + [f'L2降级：{r}' for r in degraded]
    else:
        title = 'ℹ 数据质量提示：DEGRADED_NOTE（核心行情与候选过滤已齐，部分辅助锚存在局部滞后/单边降级）'
        items = [f'L2降级：{r}' for r in degraded]

    detail = '；'.join(items) if items else '存在未就绪项'
    return [{'type': 'note', 'text': f'{title}。明细：{detail}'}]
