"""财报五态安全指标引擎、跨年 TTM 四级裁定状态机与八大基本面分析计算（V1.3 §4.5.3 / §4.6.1）。

核心硬红线：
1. E06 缺失值传播：严禁在公式中对 source_missing / not_disclosed / extraction_failed / conflict
   使用 COALESCE(..., 0)；仅 reported、confirmed_absent（整表完整提取确认无此行）、not_applicable
   可按实际值/0 参与运算。
2. E01 跨年 TTM 四级分流：同期数值未变单独不足以证明全年同口径；同期偏移率不宣称为真实误差上界，
   严格使用 observed_comparative_drift_pct 与 ttm_drift_sensitivity_pct 并附 annual_error_unbounded=True。
3. E14 单季严格同年度相邻期差分：Q1=0331, Q2=0630-0331, Q3=0930-0630, Q4=1231-0930。
"""

from __future__ import annotations

from datetime import date
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .contracts import (
    NoteAvailability,
    PrecisionClass,
    SafeDecimalResult,
    TtmResult,
    TtmStatus,
    ValueStatus,
)
from .quality import dynamic_identity_tolerance, to_decimal
from .taxonomy import TaxonomyBundle, load_taxonomy_bundle


def _parse_status(raw: Any, val: Optional[Decimal]) -> ValueStatus:
    if isinstance(raw, ValueStatus):
        return raw
    if isinstance(raw, str):
        try:
            return ValueStatus(raw)
        except ValueError:
            pass
    return ValueStatus.REPORTED if val is not None else ValueStatus.SOURCE_MISSING


def resolve_component_value(
    metric_code: str,
    items: Dict[str, Any],
    statuses: Dict[str, Any],
    *,
    report_year: Optional[int] = None,
    effective_from_year: Optional[int] = None,
) -> Tuple[Optional[Decimal], ValueStatus]:
    """解析单个组成项的数值与五态状态（支持准则生效年前自动判 not_applicable）。"""
    val = to_decimal(items.get(metric_code))
    st = _parse_status(statuses.get(metric_code), val)
    if st == ValueStatus.REPORTED and val is not None:
        return val, ValueStatus.REPORTED
    if effective_from_year is not None and report_year is not None and report_year < effective_from_year:
        return Decimal('0'), ValueStatus.NOT_APPLICABLE
    if st.can_treat_as_zero():
        return Decimal('0'), st
    return None, st


def safe_sub(
    minuend_code: str,
    subtrahend_code: str,
    items: Dict[str, Any],
    statuses: Dict[str, Any],
    *,
    report_year: Optional[int] = None,
    subtrahend_effective_from_year: Optional[int] = None,
) -> SafeDecimalResult:
    """五态安全减法（核心用于 普通股归母权益 = equity_parent - other_equity_instruments）。

    一旦 subtrahend（如 other_equity_instruments）处于 source_missing / not_disclosed /
    extraction_failed / conflict，绝不当 0，直接返回 UNAVAILABLE！
    """
    m_val, m_st = resolve_component_value(minuend_code, items, statuses, report_year=report_year)
    s_val, s_st = resolve_component_value(
        subtrahend_code, items, statuses,
        report_year=report_year, effective_from_year=subtrahend_effective_from_year,
    )
    reasons: List[str] = []
    if m_val is None or m_st.is_blocking_unknown():
        reasons.append(f'{minuend_code}:{m_st.value}')
    if s_val is None or s_st.is_blocking_unknown():
        reasons.append(f'{subtrahend_code}:{s_st.value}')
    if reasons:
        return SafeDecimalResult(
            value=None, status='UNAVAILABLE', reason_codes=tuple(reasons),
            metadata={'minuend_status': m_st.value, 'subtrahend_status': s_st.value},
        )
    return SafeDecimalResult(
        value=m_val - s_val, status='VALID',
        metadata={'minuend_status': m_st.value, 'subtrahend_status': s_st.value},
    )


def safe_sum_components(
    components: Sequence[Dict[str, Any]],
    items: Dict[str, Any],
    statuses: Dict[str, Any],
    *,
    report_year: Optional[int] = None,
) -> SafeDecimalResult:
    """五态安全求和（用于广义预收、广义营业应收、全口径有息负债等跨准则合成列）。

    - 所有适用组成项均为 reported / confirmed_absent / not_applicable → 返回完整 VALID；
    - 存在任何 source_missing / not_disclosed / extraction_failed / conflict → 主结果 UNAVAILABLE，
      同时在 metadata['known_floor'] 中留存已知项下界供需要时以 PARTIAL 单独展示，严禁混充完整口径。
    """
    total = Decimal('0')
    known_floor = Decimal('0')
    reported_cnt = 0
    missing_reasons: List[str] = []
    comp_states: Dict[str, str] = {}

    for spec in components:
        code = spec['metric']
        eff_y = spec.get('effective_from_year')
        val, st = resolve_component_value(
            code, items, statuses, report_year=report_year, effective_from_year=eff_y,
        )
        comp_states[code] = st.value
        if val is not None and not st.is_blocking_unknown():
            total += val
            known_floor += val
            if st == ValueStatus.REPORTED:
                reported_cnt += 1
        else:
            missing_reasons.append(f'{code}:{st.value}')

    if missing_reasons:
        return SafeDecimalResult(
            value=None, status='UNAVAILABLE', reason_codes=tuple(missing_reasons),
            metadata={
                'component_statuses': comp_states,
                'known_floor': format(known_floor, 'f') if reported_cnt > 0 else None,
            },
        )
    return SafeDecimalResult(
        value=total, status='VALID',
        metadata={'component_statuses': comp_states, 'reported_count': reported_cnt},
    )


def compute_bridge_composites(
    items: Dict[str, Any],
    statuses: Dict[str, Any],
    *,
    industry_template: str = 'general',
    report_period: Optional[str] = None,
    taxonomy_bundle: Optional[TaxonomyBundle] = None,
) -> Dict[str, SafeDecimalResult]:
    """按 accounting_bridge_v1.yaml 计算全部跨十年准则合成指标（五态安全传播）。"""
    tb = taxonomy_bundle or load_taxonomy_bundle()
    report_year = int(str(report_period)[:4]) if report_period and len(str(report_period)) >= 4 else None
    composites_cfg = (tb.accounting_bridge or {}).get('composites') or {}
    out: Dict[str, SafeDecimalResult] = {}

    for comp_name, spec in composites_cfg.items():
        allowed = spec.get('applicable_templates') or []
        if allowed and industry_template not in allowed:
            out[comp_name] = SafeDecimalResult(
                value=None, status='NOT_APPLICABLE', reason_codes=(f'template:{industry_template}',)
            )
            continue
        op = spec.get('operation')
        if op == 'safe_sub':
            out[comp_name] = safe_sub(
                spec['minuend'], spec['subtrahend'], items, statuses, report_year=report_year,
            )
        elif op == 'safe_sum':
            out[comp_name] = safe_sum_components(
                spec.get('components') or [], items, statuses, report_year=report_year,
            )
    return out


# ---------- 严格同年度相邻累计期单季差分（E14 闭环） ----------

def compute_single_quarter_flow(
    cum_current: Any,
    stat_date: str,
    cum_prev_in_year: Any = None,
) -> SafeDecimalResult:
    """严格同年度单季流量差分（Q1=0331直取, Q2=0630-0331, Q3=0930-0630, Q4=1231-0930）。"""
    cur = to_decimal(cum_current)
    if cur is None:
        return SafeDecimalResult(None, 'UNAVAILABLE', ('CURRENT_MISSING',))
    md = str(stat_date).replace('-', '')[4:8]
    if md == '0331':
        return SafeDecimalResult(cur, 'VALID')
    if md not in ('0630', '0930', '1231'):
        return SafeDecimalResult(None, 'UNAVAILABLE', (f'INVALID_PERIOD:{stat_date}',))
    prev = to_decimal(cum_prev_in_year)
    if prev is None:
        return SafeDecimalResult(None, 'UNAVAILABLE', ('PREV_IN_YEAR_MISSING',))
    return SafeDecimalResult(cur - prev, 'VALID')


# ---------- 跨年 TTM 四级裁定状态机（V1.3 §4.5.3 / E01 闭环） ----------

def _sign(d: Decimal) -> int:
    if d > 0:
        return 1
    if d < 0:
        return -1
    return 0


def compute_ttm_four_tier(
    *,
    latest_period: str,
    latest_cum: Any,
    prev_annual_orig: Any = None,
    prev_annual_restated: Any = None,
    prev_same_orig: Any = None,
    prev_same_restated: Any = None,
    has_retrospective_restatement: Optional[bool] = None,
    precision_class: PrecisionClass = PrecisionClass.CENT_EXACT,
    comparative_drift_limit: Decimal = Decimal('0.01'),
    ttm_sensitivity_limit: Decimal = Decimal('0.02'),
) -> TtmResult:
    """跨年 TTM 四级状态机（V1.3 E01 严密实现）。

    绝不将同期偏移敏感度宣称为已证明的“真实全年误差上界”；
    严格 VALID 仅当：① 年报期；② 有同口径重述年报 A_r；③ |S_r - S_o| <= Tol 且已证实
    has_retrospective_restatement is False。
    """
    l_val = to_decimal(latest_cum)
    if l_val is None:
        return TtmResult(None, TtmStatus.UNAVAILABLE, reason_code='LATEST_MISSING')

    md = str(latest_period).replace('-', '')[4:8]
    if md == '1231':
        return TtmResult(
            value=l_val, status=TtmStatus.VALID,
            inputs_used={'latest_period': latest_period, 'latest_cum': str(l_val)},
        )

    a_r = to_decimal(prev_annual_restated)
    a_o = to_decimal(prev_annual_orig)
    s_r = to_decimal(prev_same_restated)
    s_o = to_decimal(prev_same_orig)

    # 路径 1：已取得同口径重述年报 A_r 及重述同期 S_r
    if a_r is not None and s_r is not None:
        return TtmResult(
            value=l_val + a_r - s_r,
            status=TtmStatus.VALID,
            reason_code='FULL_RESTATED_ANNUAL_SERIES',
            annual_error_unbounded=False,
            inputs_used={'L': str(l_val), 'A_r': str(a_r), 'S_r': str(s_r)},
        )

    if a_o is None:
        return TtmResult(None, TtmStatus.UNAVAILABLE, reason_code='PREV_ANNUAL_MISSING')
    if s_o is None and s_r is None:
        return TtmResult(None, TtmStatus.UNAVAILABLE, reason_code='PREV_SAME_MISSING')

    # 若缺失同期比较列 S_r，无法核验本期是否发生重述：
    # - 明确证实无追溯重述 → 严格 VALID；
    # - 否则输出 APPROX_UNVERIFIED_ANNUAL（as-of 严格模式 allow_approx_ttm=False 仍 100% 拒绝隔离，
    #   仅 latest 盘后诊断视图显式带角标参考使用，绝不伪装成严格 VALID）
    if s_r is None:
        if has_retrospective_restatement is False:
            return TtmResult(
                value=l_val + a_o - s_o,
                status=TtmStatus.VALID,
                reason_code='VERIFIED_NO_RESTATEMENT_WITHOUT_COMP_COL',
                annual_error_unbounded=False,
                inputs_used={'L': str(l_val), 'A_o': str(a_o), 'S_o': str(s_o)},
            )
        return TtmResult(
            value=l_val + a_o - s_o,
            status=TtmStatus.APPROX_UNVERIFIED_ANNUAL,
            reason_code='TTM_MISSING_COMPARATIVE_ANNUAL_UNVERIFIED',
            annual_error_unbounded=True,
            inputs_used={'L': str(l_val), 'A_o': str(a_o), 'S_o': str(s_o)},
        )

    if s_o is None:
        # 仅有 S_r 无 S_o（如历史原版缺失），无法比对偏移，拒绝标严格 VALID
        return TtmResult(
            value=None, status=TtmStatus.UNAVAILABLE,
            reason_code='TTM_MISSING_ORIG_PREV_SAME',
            annual_error_unbounded=True,
        )

    delta = abs(s_r - s_o)
    tol = dynamic_identity_tolerance([s_r, s_o], precision_class)
    ttm_approx = l_val + a_o - s_r

    # 路径 2：同期比较值在源精度内未变
    if delta <= tol:
        if has_retrospective_restatement is False:
            return TtmResult(
                value=l_val + a_o - s_o,
                status=TtmStatus.VALID,
                reason_code='COMPARATIVE_UNCHANGED_AND_NO_RESTATEMENT',
                observed_comparative_drift_pct=0.0,
                ttm_drift_sensitivity_pct=0.0,
                annual_error_unbounded=False,
                inputs_used={'L': str(l_val), 'A_o': str(a_o), 'S_o': str(s_o), 'S_r': str(s_r)},
            )
        # E01 闭环：同期虽未变，但存在追溯重述标记或未核实（下半年影响未知）→ 绝不标严格 VALID！
        return TtmResult(
            value=ttm_approx,
            status=TtmStatus.APPROX_UNVERIFIED_ANNUAL,
            reason_code=(
                'RETROSPECTIVE_FLAG_TRUE_H2_UNKNOWN'
                if has_retrospective_restatement is True
                else 'RETROSPECTIVE_FLAG_UNVERIFIED'
            ),
            observed_comparative_drift_pct=0.0,
            ttm_drift_sensitivity_pct=0.0,
            annual_error_unbounded=True,
            inputs_used={'L': str(l_val), 'A_o': str(a_o), 'S_o': str(s_o), 'S_r': str(s_r)},
        )

    # 路径 3：同期发生重述（delta > tol）→ 检查双筛选阈值与盈亏同号
    if s_o == 0 or ttm_approx == 0:
        return TtmResult(
            value=None, status=TtmStatus.UNAVAILABLE,
            reason_code='TTM_ZERO_DENOMINATOR_WITH_RESTATEMENT',
            annual_error_unbounded=True,
        )
    comp_drift = delta / abs(s_o)
    ttm_sens = delta / abs(ttm_approx)
    sign_same_s = (_sign(s_r) == _sign(s_o))
    sign_same_ttm = (
        _sign(ttm_approx - delta) == _sign(ttm_approx + delta)
        and _sign(ttm_approx) != 0
    )

    if comp_drift <= comparative_drift_limit and ttm_sens <= ttm_sensitivity_limit and sign_same_s and sign_same_ttm:
        return TtmResult(
            value=ttm_approx,
            status=TtmStatus.APPROX_MINOR_RESTATEMENT,
            reason_code='MINOR_COMPARATIVE_DRIFT_ANNUAL_UNVERIFIED',
            observed_comparative_drift_pct=round(float(comp_drift) * 100.0, 6),
            ttm_drift_sensitivity_pct=round(float(ttm_sens) * 100.0, 6),
            annual_error_unbounded=True,
            inputs_used={'L': str(l_val), 'A_o': str(a_o), 'S_o': str(s_o), 'S_r': str(s_r)},
        )

    reason = 'TTM_SIGN_FLIP' if (not sign_same_s or not sign_same_ttm) else 'TTM_BASIS_BREAK'
    return TtmResult(
        value=None,
        status=TtmStatus.UNAVAILABLE,
        reason_code=reason,
        observed_comparative_drift_pct=round(float(comp_drift) * 100.0, 6),
        ttm_drift_sensitivity_pct=round(float(ttm_sens) * 100.0, 6),
        annual_error_unbounded=True,
        inputs_used={'L': str(l_val), 'A_o': str(a_o), 'S_o': str(s_o), 'S_r': str(s_r)},
    )


def _period_days(stat_date: str) -> int:
    s = str(stat_date).replace('-', '')[:8]
    y, m, d = int(s[:4]), int(s[4:6]), int(s[6:8])
    return (date(y, m, d) - date(y, 1, 1)).days + 1


def _safe_ratio(num: Optional[Decimal], den: Optional[Decimal]) -> Optional[float]:
    if num is None or den is None or den == 0:
        return None
    return float(num / den)


def compute_eight_capabilities_v1_0(
    *,
    canonical_code: str,
    statements_by_period: Dict[str, Dict[str, Any]],
    comparatives_by_report: Optional[Dict[str, Dict[str, Any]]] = None,
    notes_by_topic: Optional[Dict[str, List[Dict[str, Any]]]] = None,
    market_quote: Optional[Dict[str, Any]] = None,
    restructure_break_date: Optional[str] = None,
    allow_approx_ttm: bool = False,
    taxonomy_bundle: Optional[TaxonomyBundle] = None,
) -> Dict[str, Any]:
    """V1.0 冻结公式实现：一次性计算八大基本面分析维度指标（纯函数，零 DB/网络访问）。"""
    tb = taxonomy_bundle or load_taxonomy_bundle()
    comparatives_by_report = comparatives_by_report or {}
    notes_by_topic = notes_by_topic or {}
    if not statements_by_period:
        return {'canonical_code': canonical_code, 'status': 'UNAVAILABLE', 'capabilities': {}}

    periods_desc = sorted(statements_by_period.keys(), reverse=True)
    latest_p = periods_desc[0]
    latest_row = statements_by_period[latest_p]
    items = latest_row.get('items') or {}
    statuses = latest_row.get('item_statuses') or {}
    template = latest_row.get('industry_template') or 'general'
    prec = PrecisionClass(latest_row.get('precision_class') or 'cent_exact')
    has_retro = latest_row.get('has_retrospective_restatement')

    # 跨十年会计准则五态安全合成列
    composites = compute_bridge_composites(
        items, statuses, industry_template=template, report_period=latest_p, taxonomy_bundle=tb,
    )

    def _d(code: str, row_items: Optional[Dict[str, Any]] = None) -> Optional[Decimal]:
        return to_decimal((row_items if row_items is not None else items).get(code))

    # 辅助：获取某科目 TTM（走四级状态机）
    def _ttm(metric_code: str) -> TtmResult:
        y = int(latest_p[:4])
        md = latest_p[4:8]
        prev_ann_row = statements_by_period.get(f'{y - 1}1231') or {}
        prev_same_row = statements_by_period.get(f'{y - 1}{md}') or {}
        comp_row = comparatives_by_report.get(latest_p) or {}
        return compute_ttm_four_tier(
            latest_period=latest_p,
            latest_cum=_d(metric_code),
            prev_annual_orig=_d(metric_code, prev_ann_row.get('items') or {}),
            prev_same_orig=_d(metric_code, prev_same_row.get('items') or {}),
            prev_same_restated=_d(metric_code, comp_row.get('items') or {}) if comp_row else None,
            has_retrospective_restatement=has_retro,
            precision_class=prec,
        )

    def _ttm_usable_val(res: TtmResult) -> Optional[Decimal]:
        if res.status == TtmStatus.VALID:
            return res.value
        if allow_approx_ttm and res.status in (
            TtmStatus.APPROX_MINOR_RESTATEMENT, TtmStatus.APPROX_UNVERIFIED_ANNUAL
        ):
            return res.value
        return None

    # 1. 成长性（Growth）：单季、累计同比、TTM、3年年报 CAGR（尊重借壳截断日）
    prev_in_year_map = {'0630': '0331', '0930': '0630', '1231': '0930'}
    prev_md = prev_in_year_map.get(latest_p[4:8])
    prev_in_year_items = (
        (statements_by_period.get(f'{latest_p[:4]}{prev_md}') or {}).get('items') or {}
        if prev_md else {}
    )
    sq_rev = compute_single_quarter_flow(_d('operating_revenue'), latest_p, _d('operating_revenue', prev_in_year_items))
    sq_np = compute_single_quarter_flow(_d('net_profit_parent'), latest_p, _d('net_profit_parent', prev_in_year_items))
    sq_ded = compute_single_quarter_flow(
        _d('net_profit_parent_deducted'), latest_p, _d('net_profit_parent_deducted', prev_in_year_items)
    )
    ttm_rev = _ttm('operating_revenue')
    ttm_np = _ttm('net_profit_parent')
    ttm_ded = _ttm('net_profit_parent_deducted')
    ttm_cfo = _ttm('cfo_net')

    # 3年年报归母净利 CAGR（严格防借壳跨期与负基数）
    annual_periods = sorted([p for p in statements_by_period if p.endswith('1231')], reverse=True)
    cagr_3y_val: Optional[float] = None
    cagr_3y_status = 'UNAVAILABLE'
    cagr_3y_reason = 'INSUFFICIENT_ANNUAL_PERIODS'
    if len(annual_periods) >= 4:
        end_p, start_p = annual_periods[0], annual_periods[3]
        if int(end_p[:4]) - int(start_p[:4]) == 3:
            if restructure_break_date and start_p < restructure_break_date <= end_p:
                cagr_3y_reason = 'BASIS_BREAK_RESTRUCTURE'
            else:
                v_end = _d('net_profit_parent', statements_by_period[end_p].get('items') or {})
                v_start = _d('net_profit_parent', statements_by_period[start_p].get('items') or {})
                if v_end is not None and v_start is not None and v_end > 0 and v_start > 0:
                    cagr_3y_val = float((v_end / v_start) ** (Decimal('1') / Decimal('3')) - Decimal('1'))
                    cagr_3y_status = 'VALID'
                    cagr_3y_reason = 'OK'
                else:
                    cagr_3y_reason = 'NON_POSITIVE_BASE_OR_END'

    # 2. 盈利能力（Profitability）
    rev = _d('operating_revenue')
    cost = _d('operating_cost')
    gross_margin = (
        None if template != 'general'
        else _safe_ratio(rev - cost, rev) if (rev is not None and cost is not None and rev > 0) else None
    )
    net_margin = _safe_ratio(_d('net_profit_total'), rev) if (rev and rev > 0) else None
    deducted_net_margin = _safe_ratio(_d('net_profit_parent_deducted'), rev) if (rev and rev > 0) else None
    rd_intensity = _safe_ratio(_d('rd_expense'), rev) if (template == 'general' and rev and rev > 0) else None

    # 简化 TTM-ROE（负权益保护：严禁 负净利/负净资产 = 正ROE！）
    np_ttm_val = _ttm_usable_val(ttm_np)
    eq_end = _d('equity_parent')
    prev_y_same_eq = _d(
        'equity_parent', (statements_by_period.get(f'{int(latest_p[:4]) - 1}{latest_p[4:8]}') or {}).get('items') or {}
    )
    roe_simple_ttm: Optional[float] = None
    roe_status = 'UNAVAILABLE'
    if np_ttm_val is not None and eq_end is not None:
        if eq_end <= 0:
            roe_status = 'NEGATIVE_EQUITY'
        else:
            avg_eq = ((eq_end + prev_y_same_eq) / Decimal('2')) if (prev_y_same_eq and prev_y_same_eq > 0) else eq_end
            if avg_eq > 0:
                roe_simple_ttm = float(np_ttm_val / avg_eq)
                roe_status = ttm_np.status.value

    # 3. 现金流质量（Cash Quality）
    cfo = _d('cfo_net')
    capex = _d('cash_capex')
    fcf_after_capex = (cfo - capex) if (cfo is not None and capex is not None) else None
    sales_cash_ratio = _safe_ratio(_d('cash_received_sales'), rev) if (template == 'general' and rev and rev > 0) else None
    cfo_to_np = _safe_ratio(cfo, _d('net_profit_total')) if (_d('net_profit_total') and _d('net_profit_total') > 0) else None

    # 4. 偿债压力（Solvency）
    ta, tl = _d('total_assets'), _d('total_liabilities')
    debt_ratio = _safe_ratio(tl, ta) if (ta and ta > 0) else None
    ibd_res = composites.get('interest_bearing_debt')
    cash_funds = _d('cash_funds')
    net_debt: Optional[Decimal] = None
    net_debt_status = 'NOT_APPLICABLE' if template != 'general' else 'UNAVAILABLE'
    if ibd_res and ibd_res.status == 'VALID' and ibd_res.value is not None and cash_funds is not None:
        net_debt = ibd_res.value - cash_funds
        net_debt_status = 'VALID'
    elif ibd_res:
        net_debt_status = ibd_res.status

    # 5. 营运周转（Working Capital & Turnover - 仅一般企业）
    days_in_p = Decimal(str(_period_days(latest_p)))
    ann_factor = Decimal('365') / days_in_p
    ar_res = composites.get('broad_operating_receivables')
    inv = _d('inventory')
    ar_days = (
        float(Decimal('365') / ((rev * ann_factor) / ar_res.value))
        if (template == 'general' and rev and rev > 0 and ar_res and ar_res.status == 'VALID' and ar_res.value and ar_res.value > 0)
        else None
    )
    inv_days = (
        float(Decimal('365') / ((cost * ann_factor) / inv))
        if (template == 'general' and cost and cost > 0 and inv and inv > 0)
        else None
    )

    # 6. 估值与回报（Valuation & Return —— 严格五态普通股权益扣除，严禁 other_equity_instruments 缺失当 0！）
    common_eq_res = composites.get('common_equity_parent')
    mv = to_decimal((market_quote or {}).get('total_mv'))
    pe_ttm: Optional[float] = None
    pe_ttm_status = ttm_np.status.value
    if mv is not None and mv > 0:
        if np_ttm_val is not None:
            if np_ttm_val > 0:
                pe_ttm = float(mv / np_ttm_val)
            else:
                pe_ttm_status = 'LOSS_OR_ZERO_PROFIT'
        elif ttm_np.status in (TtmStatus.APPROX_MINOR_RESTATEMENT, TtmStatus.APPROX_UNVERIFIED_ANNUAL):
            pe_ttm_status = f'BLOCKED_APPROX:{ttm_np.status.value}'

    ded_ttm_val = _ttm_usable_val(ttm_ded)
    pe_deducted_ttm: Optional[float] = (
        float(mv / ded_ttm_val) if (mv and mv > 0 and ded_ttm_val and ded_ttm_val > 0) else None
    )

    pb_common: Optional[float] = None
    pb_status = common_eq_res.status if common_eq_res else 'UNAVAILABLE'
    if mv is not None and mv > 0 and common_eq_res and common_eq_res.status == 'VALID' and common_eq_res.value is not None:
        if common_eq_res.value <= 0:
            pb_status = 'NEGATIVE_EQUITY'
        else:
            pb_common = float(mv / common_eq_res.value)

    # 7. 财务风险（Risk）
    gw = _d('goodwill')
    gw_to_equity = _safe_ratio(gw, eq_end) if (gw is not None and eq_end and eq_end > 0) else None
    audit_notes = notes_by_topic.get('audit_restatement') or []
    opinion_type = (
        (audit_notes[0].get('payload') or {}).get('opinion_type')
        if audit_notes else (latest_row.get('provenance') or {}).get('opinion_type')
    )
    is_non_standard_audit = (
        bool(opinion_type and '标准无保留' not in str(opinion_type))
        if opinion_type else None
    )
    restricted_notes = notes_by_topic.get('restricted_and_debt') or []
    restricted_status = (
        NoteAvailability.AVAILABLE.value if restricted_notes
        else (NoteAvailability.STATUTORY_EXEMPT.value if latest_p[4:8] in ('0331', '0930')
              else NoteAvailability.NOT_YET_COVERED.value)
    )

    # 8. 业务结构（Business Segment —— 严格按轴隔离，绝不跨轴相加）
    seg_notes = notes_by_topic.get('segment') or []
    seg_by_axis: Dict[str, List[Dict[str, Any]]] = {}
    for sn in seg_notes:
        if sn.get('fact_period') == latest_p:
            ax = str(sn.get('axis') or 'default')
            seg_by_axis.setdefault(ax, []).append({
                'item': sn.get('item_key'), **(sn.get('payload') or {}),
            })
    seg_status = (
        NoteAvailability.AVAILABLE.value if seg_by_axis
        else (NoteAvailability.STATUTORY_EXEMPT.value if latest_p[4:8] in ('0331', '0930')
              else NoteAvailability.NOT_YET_COVERED.value)
    )

    return {
        'canonical_code': canonical_code,
        'latest_period': latest_p,
        'industry_template': template,
        'precision_class': prec.value,
        'formula_version': 'fin_metrics_v1.0',
        'capabilities': {
            'growth': {
                'single_quarter_revenue': str(sq_rev.value) if sq_rev.value is not None else None,
                'single_quarter_net_profit_parent': str(sq_np.value) if sq_np.value is not None else None,
                'single_quarter_deducted_profit': str(sq_ded.value) if sq_ded.value is not None else None,
                'ttm_revenue': str(ttm_rev.value) if _ttm_usable_val(ttm_rev) is not None else None,
                'ttm_revenue_status': ttm_rev.status.value,
                'ttm_net_profit_parent': str(np_ttm_val) if np_ttm_val is not None else None,
                'ttm_net_profit_status': ttm_np.status.value,
                'ttm_drift_meta': {
                    'observed_comparative_drift_pct': ttm_np.observed_comparative_drift_pct,
                    'ttm_drift_sensitivity_pct': ttm_np.ttm_drift_sensitivity_pct,
                    'annual_error_unbounded': ttm_np.annual_error_unbounded,
                    'reason_code': ttm_np.reason_code,
                },
                'cagr_3y_net_profit': cagr_3y_val,
                'cagr_3y_status': cagr_3y_status,
                'cagr_3y_reason': cagr_3y_reason,
            },
            'profitability': {
                'gross_margin': gross_margin,
                'gross_margin_applicable': template == 'general',
                'net_margin': net_margin,
                'deducted_net_margin': deducted_net_margin,
                'rd_intensity': rd_intensity,
                'roe_weighted_disclosed': float(_d('roe_weighted_disclosed')) if _d('roe_weighted_disclosed') is not None else None,
                'roe_simple_ttm': roe_simple_ttm,
                'roe_simple_ttm_status': roe_status,
            },
            'cash_quality': {
                'cfo_net': str(cfo) if cfo is not None else None,
                'ttm_cfo_net': str(_ttm_usable_val(ttm_cfo)) if _ttm_usable_val(ttm_cfo) is not None else None,
                'cash_capex': str(capex) if capex is not None else None,
                'fcf_after_capex': str(fcf_after_capex) if fcf_after_capex is not None else None,
                'sales_cash_ratio': sales_cash_ratio,
                'cfo_to_net_profit': cfo_to_np,
            },
            'solvency': {
                'debt_to_asset_ratio': debt_ratio,
                'interest_bearing_debt': str(ibd_res.value) if (ibd_res and ibd_res.value is not None) else None,
                'interest_bearing_debt_status': ibd_res.status if ibd_res else 'UNAVAILABLE',
                'interest_bearing_debt_reasons': list(ibd_res.reason_codes) if ibd_res else [],
                'interest_bearing_debt_known_floor': (ibd_res.metadata.get('known_floor') if ibd_res else None),
                'net_debt': str(net_debt) if net_debt is not None else None,
                'net_debt_status': net_debt_status,
                'restricted_cash_note_status': restricted_status,
            },
            'working_capital': {
                'applicable': template == 'general',
                'broad_operating_receivables': str(ar_res.value) if (ar_res and ar_res.value is not None) else None,
                'broad_operating_receivables_status': ar_res.status if ar_res else 'UNAVAILABLE',
                'ar_turnover_days': ar_days,
                'inventory_turnover_days': inv_days,
                'broad_advances_received': (
                    str(composites['broad_advances_received'].value)
                    if ('broad_advances_received' in composites and composites['broad_advances_received'].value is not None)
                    else None
                ),
            },
            'valuation_return': {
                'pe_ttm': pe_ttm,
                'pe_ttm_status': pe_ttm_status,
                'pe_deducted_ttm': pe_deducted_ttm,
                'pb_common': pb_common,
                'pb_status': pb_status,
                'pb_reasons': list(common_eq_res.reason_codes) if common_eq_res else [],
                'common_equity_parent': str(common_eq_res.value) if (common_eq_res and common_eq_res.value is not None) else None,
            },
            'risk': {
                'goodwill_to_equity': gw_to_equity,
                'audit_opinion': opinion_type,
                'is_non_standard_audit': is_non_standard_audit,
                'restricted_debt_note_status': restricted_status,
                'governance_contingent_note_status': (
                    NoteAvailability.AVAILABLE.value
                    if notes_by_topic.get('governance_contingent')
                    else NoteAvailability.NOT_YET_COVERED.value
                ),
            },
            'segment': {
                'status': seg_status,
                'axes': seg_by_axis,
            },
        },
    }
