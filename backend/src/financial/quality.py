"""财报五级质量门禁、ulp(float32) 动态源精度勾稽、附注 topic×scope 校验矩阵与法定覆盖分母（V1.3 §4.3.2 / §4.7）。"""

from __future__ import annotations

import math
from dataclasses import dataclass, field
from datetime import date
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, List, Optional, Sequence, Tuple

from .contracts import (
    AnchorCheckStatus,
    PrecisionClass,
    QualityIssueDraft,
    ValidationProfile,
)


def to_decimal(val: Any) -> Optional[Decimal]:
    """安全十进制转换（优先按字符串精确解析，拦截 NaN/Infinity）。"""
    if val is None or isinstance(val, bool):
        return None
    try:
        d = val if isinstance(val, Decimal) else Decimal(str(val).strip())
    except (InvalidOperation, ValueError, TypeError):
        return None
    if not d.is_finite():
        return None
    return d


def dynamic_identity_tolerance(
    values: Sequence[Decimal], precision_class: PrecisionClass
) -> Decimal:
    """基于源真实精度等级与 IEEE 754 float32 ulp 计算会计恒等式容差（V1.3 §4.7.1 / T13）。

    - cent_exact: 0.05 元 × 参与项数 k（仅容忍分位四舍五入）
    - rounded_1e4: 100 元 × sqrt(k)
    - float32_7sig: max(500 元, 4.0 × sum(|x_i| × 2^-23))（适配万亿资产银行股单精度尾数量化上界）
    - legacy_low: max(1e6, 0.005 × sum(|x_i|))
    """
    k = max(1, len(values))
    if precision_class == PrecisionClass.CENT_EXACT:
        return Decimal('0.05') * Decimal(k)
    if precision_class == PrecisionClass.ROUNDED_1E4:
        return Decimal(str(round(100.0 * math.sqrt(k), 4)))
    if precision_class == PrecisionClass.FLOAT32_7SIG:
        # float32 有效尾数 24 bit，最小量化步长约 |x| * 2^-23 ≈ 1.19209e-7 * |x|
        ulp_sum = sum(abs(v) for v in values) * Decimal('0.00000011920928955078125')
        return max(Decimal('500.0'), Decimal('4.0') * ulp_sum)
    total_abs = sum(abs(v) for v in values)
    return max(Decimal('1000000.0'), total_abs * Decimal('0.005'))


def infer_reported_unit_quantum(items: Dict[str, Any]) -> Decimal:
    """从核心三表非零金额科目推断原法定财报的最小披露圆整单位（0.01/1/1000/10000/1000000）。

    仅在至少 6 个非零核心金额项（排除每股指标与比率）全部严格整除 10^n 时才认定为千元/万元/百万元报表，
    避免把普通分位精确报表误判为圆整报表。
    """
    core_amount_keys = (
        'total_assets', 'total_liabilities', 'equity_total', 'equity_parent',
        'cash_funds', 'operating_revenue', 'operating_cost', 'operating_profit',
        'total_profit', 'net_profit_total', 'net_profit_parent',
        'cfo_net', 'cfi_net', 'cff_net', 'cash_equivalent_close',
    )
    vals: List[Decimal] = []
    for k in core_amount_keys:
        d = to_decimal(items.get(k))
        if d is not None and d != 0:
            vals.append(abs(d))
    if len(vals) < 6:
        return Decimal('0.01')
    for quantum in (Decimal('1000000'), Decimal('10000'), Decimal('1000'), Decimal('1')):
        if all((v % quantum) == 0 for v in vals):
            return quantum
    return Decimal('0.01')


def check_statement_accounting_identities(
    canonical_code: str,
    report_period: str,
    items: Dict[str, Any],
    precision_class: PrecisionClass,
    scope: str = 'consolidated',
    *,
    unit_quantum: Optional[Decimal] = None,
    profit_other: Optional[Any] = None,
) -> List[QualityIssueDraft]:
    """核心三表会计勾稽校验（资产=负债+权益；归母+少数[+其他权益工具]=净利润；现金期末-期初=净增）。"""
    issues: List[QualityIssueDraft] = []

    def _d(code: str) -> Optional[Decimal]:
        return to_decimal(items.get(code))

    def _tol(vals: Sequence[Decimal]) -> Decimal:
        base = dynamic_identity_tolerance(vals, precision_class)
        # 若原表按千元/万元/百万元列报（如宁德时代千元表、工行/中石油百万元表），
        # 3 项加减单表四舍五入理论尾差上界为 1.5 × 披露量子（千元表 1,500 元、百万元表 150 万元）
        if unit_quantum is not None and unit_quantum >= Decimal('1000'):
            return max(base, unit_quantum * Decimal('1.5'))
        return base

    # 1. 资产总计 = 负债合计 + 所有者权益合计
    ta, tl, te = _d('total_assets'), _d('total_liabilities'), _d('equity_total')
    if ta is not None and tl is not None and te is not None:
        diff = abs(ta - (tl + te))
        tol = _tol([ta, tl, te])
        if diff > tol:
            issues.append(QualityIssueDraft(
                canonical_code=canonical_code, report_period=report_period,
                scope=scope, rule_code='BS_IMBALANCE', severity='BLOCKER',
                detail={
                    'formula': 'total_assets == total_liabilities + equity_total',
                    'total_assets': str(ta), 'total_liabilities': str(tl),
                    'equity_total': str(te), 'diff': str(diff),
                    'tolerance': str(tol), 'precision_class': precision_class.value,
                },
            ))

    # 2. 归母权益 + 少数股东权益 = 所有者权益合计（仅三项均披露时）
    ep, em = _d('equity_parent'), _d('equity_minority')
    if te is not None and ep is not None and em is not None:
        diff = abs(te - (ep + em))
        tol = _tol([te, ep, em])
        if diff > tol:
            issues.append(QualityIssueDraft(
                canonical_code=canonical_code, report_period=report_period,
                scope=scope, rule_code='EQUITY_SPLIT_IMBALANCE', severity='BLOCKER',
                detail={
                    'equity_total': str(te), 'equity_parent': str(ep),
                    'equity_minority': str(em), 'diff': str(diff), 'tolerance': str(tol),
                },
            ))

    # 3. 归母净利 + 少数股东损益 [+ 归属于其他权益工具持有者净利] = 净利润
    npt, npp, npm = _d('net_profit_total'), _d('net_profit_parent'), _d('net_profit_minority')
    npo = to_decimal(profit_other) if profit_other is not None else _d('net_profit_other')
    if npt is not None and npp is not None and npm is not None:
        rhs = npp + npm + (npo if npo is not None else Decimal('0'))
        diff = abs(npt - rhs)
        vals_p = [npt, npp, npm] + ([npo] if npo is not None else [])
        tol = _tol(vals_p)
        if diff > tol:
            issues.append(QualityIssueDraft(
                canonical_code=canonical_code, report_period=report_period,
                scope=scope, rule_code='PROFIT_SPLIT_IMBALANCE', severity='BLOCKER',
                detail={
                    'net_profit_total': str(npt), 'net_profit_parent': str(npp),
                    'net_profit_minority': str(npm),
                    'net_profit_other': str(npo) if npo is not None else None,
                    'diff': str(diff), 'tolerance': str(tol),
                },
            ))

    # 4. 期末现金等价物 - 期初现金等价物 = 现金等价物净增加额
    c_open, c_close, c_inc = (
        _d('cash_equivalent_open'), _d('cash_equivalent_close'), _d('cash_equivalent_net_increase')
    )
    if c_open is not None and c_close is not None and c_inc is not None:
        diff = abs((c_close - c_open) - c_inc)
        tol = _tol([c_open, c_close, c_inc])
        if diff > tol:
            issues.append(QualityIssueDraft(
                canonical_code=canonical_code, report_period=report_period,
                scope=scope, rule_code='CASHFLOW_CCE_IMBALANCE', severity='WARNING',
                detail={
                    'open': str(c_open), 'close': str(c_close),
                    'net_increase': str(c_inc), 'diff': str(diff), 'tolerance': str(tol),
                },
            ))

    return issues


def reconcile_cross_source_items(
    canonical_code: str,
    report_period: str,
    primary_items: Dict[str, Any],
    primary_precision: PrecisionClass,
    secondary_items: Dict[str, Any],
    secondary_precision: PrecisionClass,
    *,
    scope: str = 'consolidated',
    key_metrics: Sequence[str] = (
        'total_assets', 'total_liabilities', 'equity_parent', 'equity_total',
        'operating_revenue', 'net_profit_parent', 'net_profit_parent_deducted', 'cfo_net',
    ),
    rel_warn_threshold: Decimal = Decimal('0.001'),
) -> List[QualityIssueDraft]:
    """双源交叉对账（例如 eastmoney_f10 元级 vs tdx_gpcw float32）。"""
    # 使用较宽松的一侧源精度计算基础容差
    order = {
        PrecisionClass.CENT_EXACT: 1,
        PrecisionClass.ROUNDED_1E4: 2,
        PrecisionClass.FLOAT32_7SIG: 3,
        PrecisionClass.LEGACY_LOW: 4,
    }
    eff_prec = (
        primary_precision if order[primary_precision] >= order[secondary_precision]
        else secondary_precision
    )
    issues: List[QualityIssueDraft] = []
    for m in key_metrics:
        v1, v2 = to_decimal(primary_items.get(m)), to_decimal(secondary_items.get(m))
        if v1 is None or v2 is None:
            continue
        diff = abs(v1 - v2)
        tol = dynamic_identity_tolerance([v1, v2], eff_prec)
        denom = max(abs(v1), abs(v2), Decimal('1'))
        rel = diff / denom
        if diff > tol and rel > rel_warn_threshold:
            severity = 'BLOCKER' if rel > Decimal('0.02') else 'WARNING'
            issues.append(QualityIssueDraft(
                canonical_code=canonical_code, report_period=report_period,
                scope=scope, rule_code='CROSS_SOURCE_DIFF', severity=severity,
                detail={
                    'metric': m, 'primary': str(v1), 'secondary': str(v2),
                    'diff': str(diff), 'rel_diff_pct': round(float(rel) * 100, 4),
                    'tolerance': str(tol),
                },
            ))
    return issues


# ---------- V1.3 E05：附注 topic × scope 差异化校验适用矩阵 ----------

_NOTE_ANCHOR_TOPICS = {'restricted_and_debt', 'asset_quality', 'non_recurring'}
_MDNA_SEGMENT_TOPICS = {'segment', 'concentration_rd'}
_EVENT_GOVERNANCE_TOPICS = {'governance_contingent', 'shareholder_return', 'audit_restatement'}
_FIN_REG_TOPICS = {'financial_industry_note'}


def resolve_note_validation_profile(topic: str, scope: str) -> ValidationProfile:
    """按 topic × scope 确定附注适用校验档位（绝不拿合并注释规则误杀母公司或非注释合法主题）。"""
    if topic in _FIN_REG_TOPICS:
        return ValidationProfile.FINANCIAL_REGULATORY
    if topic in _EVENT_GOVERNANCE_TOPICS:
        return ValidationProfile.EVENT_GOVERNANCE_FACT
    if topic in _MDNA_SEGMENT_TOPICS:
        return ValidationProfile.MDNA_SEGMENT_CONDITIONAL
    if scope == 'parent':
        return ValidationProfile.PARENT_NOTE_ANCHORED
    return ValidationProfile.CONSOLIDATED_NOTE_ANCHORED


@dataclass(frozen=True)
class NoteValidationOutcome:
    passed: bool
    profile: ValidationProfile
    anchor_status: AnchorCheckStatus
    errors: List[str] = field(default_factory=list)


def validate_note_record(
    *,
    topic: str,
    scope: str,
    fact_period: str,
    payload: Dict[str, Any],
    evidence_ref: Dict[str, Any],
    same_scope_statement_items: Optional[Dict[str, Any]] = None,
    precision_class: PrecisionClass = PrecisionClass.CENT_EXACT,
) -> NoteValidationOutcome:
    """按 topic × scope 矩阵校验单条附注记录（V1.3 §4.3.2 / T06 闭环）。

    通用必检项：
    - 原件出处（artifact_sha256 或 source_loc）；
    - scope 一致性（evidence_ref 中的 detected_scope 不得与声明 scope 冲突）；
    - 期间列语义绑定（evidence_ref 中的 bound_period 若提供必须等于 fact_period，
      严防期初/期末总额碰巧相同时误取期初列！）。
    """
    profile = resolve_note_validation_profile(topic, scope)
    errors: List[str] = []

    if not evidence_ref.get('artifact_sha256') and not evidence_ref.get('source_url') and not evidence_ref.get('page'):
        errors.append('MISSING_EVIDENCE_LOC')

    detected_scope = evidence_ref.get('detected_scope')
    if detected_scope and detected_scope != scope:
        errors.append(f'SCOPE_MISMATCH:expected={scope},detected={detected_scope}')

    # 独立必检：表头列期间绑定（即使期初期末总额碰巧相同也能拦截错列！）
    bound_period = evidence_ref.get('bound_period')
    if bound_period and str(bound_period).replace('-', '')[:8] != str(fact_period)[:8]:
        errors.append(f'PERIOD_COLUMN_MISMATCH:expected={fact_period},bound={bound_period}')

    col_role = str(evidence_ref.get('col_role') or '').lower()
    if col_role in ('opening', 'prior_period', 'begin_balance'):
        errors.append(f'WRONG_COLUMN_ROLE:{col_role}')

    # 章节范围检查：仅对财报注释类按各自 scope 核验章节（绝不以合并章节规则拒收母公司或重要事项）
    section = str(evidence_ref.get('section_title') or '')
    if profile == ValidationProfile.CONSOLIDATED_NOTE_ANCHORED and section:
        if '母公司' in section and '合并' not in section:
            errors.append('CONSOLIDATED_NOTE_IN_PARENT_SECTION')
    elif profile == ValidationProfile.PARENT_NOTE_ANCHORED and section:
        if '合并' in section and '母公司' not in section:
            errors.append('PARENT_NOTE_IN_CONSOLIDATED_SECTION')

    # 表内合计校验（若存在分项与表内合计）
    if 'components' in payload and 'table_total' in payload:
        comp_vals = [to_decimal(x) for x in (payload.get('components') or [])]
        tbl_tot = to_decimal(payload.get('table_total'))
        if tbl_tot is not None and comp_vals and all(v is not None for v in comp_vals):
            s = sum(comp_vals, Decimal('0'))
            tol = dynamic_identity_tolerance([*comp_vals, tbl_tot], precision_class)
            if abs(s - tbl_tot) > tol:
                errors.append(f'TABLE_SUBTOTAL_MISMATCH:sum={s},total={tbl_tot}')

    # 跨表主表总额锚定（严格按校验档位区分）
    anchor_status = AnchorCheckStatus.ANCHOR_NOT_APPLICABLE
    anchor_metric = payload.get('anchor_metric')
    anchor_val = to_decimal(payload.get('anchor_total'))

    if profile in (ValidationProfile.CONSOLIDATED_NOTE_ANCHORED, ValidationProfile.PARENT_NOTE_ANCHORED):
        if anchor_metric and anchor_val is not None:
            stmt_val = to_decimal((same_scope_statement_items or {}).get(anchor_metric))
            if stmt_val is None:
                errors.append(f'ANCHOR_STATEMENT_METRIC_MISSING:{anchor_metric}')
                anchor_status = AnchorCheckStatus.MISMATCH
            else:
                tol = dynamic_identity_tolerance([anchor_val, stmt_val], precision_class)
                if abs(anchor_val - stmt_val) <= tol:
                    anchor_status = AnchorCheckStatus.RECONCILED
                else:
                    errors.append(f'CROSS_TABLE_ANCHOR_MISMATCH:{anchor_metric}:note={anchor_val},stmt={stmt_val}')
                    anchor_status = AnchorCheckStatus.MISMATCH
        elif anchor_metric:
            errors.append('ANCHOR_TOTAL_MISSING')
            anchor_status = AnchorCheckStatus.MISMATCH
    elif profile == ValidationProfile.MDNA_SEGMENT_CONDITIONAL:
        if payload.get('scope_diff_note'):
            anchor_status = AnchorCheckStatus.SCOPE_DIFF_EXPLAINED
        elif anchor_metric and anchor_val is not None and same_scope_statement_items:
            stmt_val = to_decimal(same_scope_statement_items.get(anchor_metric))
            if stmt_val is not None:
                rel = abs(anchor_val - stmt_val) / max(abs(stmt_val), Decimal('1'))
                if rel <= Decimal('0.02'):
                    anchor_status = AnchorCheckStatus.RECONCILED
                else:
                    anchor_status = AnchorCheckStatus.SCOPE_DIFF_EXPLAINED
    else:
        # EVENT_GOVERNANCE_FACT / FINANCIAL_REGULATORY：不强制要求主表等式锚定，显式标 ANCHOR_NOT_APPLICABLE
        anchor_status = AnchorCheckStatus.ANCHOR_NOT_APPLICABLE

    return NoteValidationOutcome(
        passed=(len(errors) == 0),
        profile=profile,
        anchor_status=anchor_status,
        errors=errors,
    )


# ---------- V1.3 §4.7.2：法定披露硬截止日独立覆盖率分母 ----------

def statutory_deadline_for_period(report_period: str) -> date:
    """《证券法》及交易所上市规则法定定期报告硬截止日：
    Q1(0331)→当年04-30, H1(0630)→当年08-31, Q3(0930)→当年10-31, FY(1231)→次年04-30。
    """
    rp = str(report_period).replace('-', '')[:8]
    year, md = int(rp[:4]), rp[4:8]
    if md == '0331':
        return date(year, 4, 30)
    if md == '0630':
        return date(year, 8, 31)
    if md == '0930':
        return date(year, 10, 31)
    if md == '1231':
        return date(year + 1, 4, 30)
    raise ValueError(f'非法报告期末日期: {report_period}')


def compute_statutory_coverage(
    stock_universe: Sequence[Dict[str, Any]],
    ready_codes: Sequence[str],
    report_period: str,
    as_of_date: date,
) -> Dict[str, Any]:
    """独立于公告抓取结果构建法定应到分母 D 与保守未知集 U（V1.3 §4.7.2 / T13）。

    stock_universe 每项: {'canonical_code', 'list_date'(YYYYMMDD|None), 'delist_date'(YYYYMMDD|None)}
    """
    deadline = statutory_deadline_for_period(report_period)
    rp_date = date(int(report_period[:4]), int(report_period[4:6]), int(report_period[6:8]))
    ready_set = set(ready_codes)

    due_codes: List[str] = []
    unknown_codes: List[str] = []
    excluded_codes: List[str] = []

    for s in stock_universe:
        code = str(s['canonical_code'])
        ld_raw = s.get('list_date')
        dd_raw = s.get('delist_date')
        if not ld_raw:
            unknown_codes.append(code)
            continue
        ld_s = str(ld_raw).replace('-', '')[:8]
        ld = date(int(ld_s[:4]), int(ld_s[4:6]), int(ld_s[6:8]))
        if ld > rp_date:
            excluded_codes.append(code)
            continue
        if dd_raw:
            dd_s = str(dd_raw).replace('-', '')[:8]
            dd = date(int(dd_s[:4]), int(dd_s[4:6]), int(dd_s[6:8]))
            if dd <= deadline:
                excluded_codes.append(code)
                continue
        if as_of_date >= deadline:
            due_codes.append(code)
        else:
            # 尚未到达法定截止日，仅已披露者计入当前应到集合
            if code in ready_set:
                due_codes.append(code)

    due_set = set(due_codes)
    ready_in_due = sorted(due_set & ready_set)
    missing_in_due = sorted(due_set - ready_set)
    d_cnt = len(due_codes)
    u_cnt = len(unknown_codes)
    strict_cov = (len(ready_in_due) / d_cnt) if d_cnt > 0 else None
    conservative_cov = (len(ready_in_due) / (d_cnt + u_cnt)) if (d_cnt + u_cnt) > 0 else None

    return {
        'report_period': report_period,
        'statutory_deadline': deadline.isoformat(),
        'as_of_date': as_of_date.isoformat(),
        'due_count_D': d_cnt,
        'unknown_count_U': u_cnt,
        'excluded_count': len(excluded_codes),
        'ready_count': len(ready_in_due),
        'missing_count': len(missing_in_due),
        'missing_codes': missing_in_due,
        'strict_coverage': round(strict_cov, 6) if strict_cov is not None else None,
        'conservative_coverage': round(conservative_cov, 6) if conservative_cov is not None else None,
        'meets_99pct_gate': bool(conservative_cov is not None and conservative_cov >= 0.99),
    }
