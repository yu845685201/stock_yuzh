"""财报结构化核心契约与枚举（V1.3 规格修订版）。

涵盖：
- 五态值语义 ValueStatus（严禁未知/缺失值在公式中盲目当 0）
- 跨年 TTM 四级状态机 TtmStatus（E01 闭环：绝不将同期偏移宣称为全年误差上界）
- 公告文档角色 DocRole（E5 / P0-5 闭环）
- 附注主题 × 范围校验档位 ValidationProfile & AnchorCheckStatus（E05 闭环）
- 三种可见性模式 VisibilityMode（E02 / E03 闭环）
"""

from __future__ import annotations

from dataclasses import dataclass, field
from decimal import Decimal
from enum import Enum
from typing import Any, Dict, List, Optional


class ValueStatus(str, Enum):
    """单个财务科目的五态语义（V1.3 §4.1.2 / E06）。"""

    REPORTED = 'reported'                      # 原文明确列示（含明确披露为 0）
    CONFIRMED_ABSENT = 'confirmed_absent'      # 整表 100% 完整解析且确认未列示，按准则贡献为 0
    NOT_APPLICABLE = 'not_applicable'          # 冻结行业/准则模板确认不适用，按规则贡献为 0
    NOT_DISCLOSED = 'not_disclosed'            # 未披露该明细（默认禁止当 0）
    SOURCE_MISSING = 'source_missing'          # 数据源缺失/未覆盖（绝对禁止当 0）
    EXTRACTION_FAILED = 'extraction_failed'    # 提取失败（绝对禁止当 0）
    CONFLICT = 'conflict'                      # 跨源或表内未解冲突（绝对禁止当 0）

    def can_treat_as_zero(self) -> bool:
        return self in (ValueStatus.CONFIRMED_ABSENT, ValueStatus.NOT_APPLICABLE)

    def is_blocking_unknown(self) -> bool:
        return self in (
            ValueStatus.NOT_DISCLOSED,
            ValueStatus.SOURCE_MISSING,
            ValueStatus.EXTRACTION_FAILED,
            ValueStatus.CONFLICT,
        )


class TtmStatus(str, Enum):
    """跨年 TTM 四级状态机（V1.3 §4.5.3 / E01 闭环）。"""

    VALID = 'VALID'
    APPROX_UNVERIFIED_ANNUAL = 'APPROX_UNVERIFIED_ANNUAL'
    APPROX_MINOR_RESTATEMENT = 'APPROX_MINOR_RESTATEMENT'
    UNAVAILABLE = 'UNAVAILABLE'


class VisibilityMode(str, Enum):
    """三种财报时点可见性模式（V1.3 §4.5.2 / E02 / E03）。"""

    LATEST = 'latest'
    DISCLOSURE_VERSION_ASOF = 'disclosure_version_asof'
    SYSTEM_OBSERVED_ASOF = 'system_observed_asof'


class PrecisionClass(str, Enum):
    """数据源数值精度等级（V1.3 §4.7.1）。"""

    CENT_EXACT = 'cent_exact'        # 元级精确到分（东财/PDF 元单位）
    ROUNDED_1E4 = 'rounded_1e4'      # 万元两位小数
    FLOAT32_7SIG = 'float32_7sig'    # 通达信 GPCW 单精度浮点（约 7.2 位有效数字）
    LEGACY_LOW = 'legacy_low'        # 旧摘要源截断精度（如"亿"两位小数）


class IndustryTemplate(str, Enum):
    """四类行业报表模板。"""

    GENERAL = 'general'
    BANK = 'bank'
    INSURANCE = 'insurance'
    SECURITIES = 'securities'


class DocRole(str, Enum):
    """巨潮公告文档角色分类。"""

    FULL_REPORT = 'FULL_REPORT'
    SUMMARY = 'SUMMARY'
    EXPRESS = 'EXPRESS'
    FORECAST = 'FORECAST'
    CORRECTION_NOTICE = 'CORRECTION_NOTICE'
    NON_REPORT = 'NON_REPORT'


class NoteAvailability(str, Enum):
    """附注能力状态枚举（V1.3 M3）。"""

    AVAILABLE = 'AVAILABLE'
    STATUTORY_EXEMPT = 'STATUTORY_EXEMPT'      # 一、三季报法定免披露
    NOT_YET_COVERED = 'NOT_YET_COVERED'        # 推迟至后续阶段尚未采集覆盖
    CONFIRMED_ZERO = 'CONFIRMED_ZERO'          # 已披露确认无该事项（如担保为 0）
    EXTRACTION_FAILED = 'EXTRACTION_FAILED'
    UNAVAILABLE = 'UNAVAILABLE'


class ValidationProfile(str, Enum):
    """附注 topic × scope 差异化校验档位（V1.3 §4.3.2 / E05）。"""

    CONSOLIDATED_NOTE_ANCHORED = 'consolidated_note_anchored'
    PARENT_NOTE_ANCHORED = 'parent_note_anchored'
    MDNA_SEGMENT_CONDITIONAL = 'mdna_segment_conditional'
    EVENT_GOVERNANCE_FACT = 'event_governance_fact'
    FINANCIAL_REGULATORY = 'financial_regulatory'


class AnchorCheckStatus(str, Enum):
    """附注跨表主表总额对账状态（E05 闭环：不适用严禁伪装为通过）。"""

    RECONCILED = 'RECONCILED'
    ANCHOR_NOT_APPLICABLE = 'ANCHOR_NOT_APPLICABLE'
    SCOPE_DIFF_EXPLAINED = 'SCOPE_DIFF_EXPLAINED'
    MISMATCH = 'MISMATCH'


# Hotfix / 兼容层旧主表源权威等级（E04.2 防低精度 THS 覆盖高精度修复值）
LEGACY_SOURCE_RANK: Dict[str, int] = {
    'ths_legacy': 1,
    'tdx_gpcw_pack': 2,
    'verified_disclosure': 3,
}


@dataclass(frozen=True)
class SafeDecimalResult:
    """五态安全算术运算输出（数值 + 状态 + 原因码）。"""

    value: Optional[Decimal]
    status: str                                 # VALID | PARTIAL | UNAVAILABLE
    reason_codes: tuple = ()
    metadata: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class TtmResult:
    """跨年 TTM 四级裁定输出（E01 闭环：绝不宣称未证实的真实误差上界）。"""

    value: Optional[Decimal]
    status: TtmStatus
    reason_code: Optional[str] = None
    observed_comparative_drift_pct: Optional[float] = None
    ttm_drift_sensitivity_pct: Optional[float] = None
    annual_error_unbounded: bool = False
    inputs_used: Dict[str, Any] = field(default_factory=dict)


@dataclass(frozen=True)
class ClassificationResult:
    """公告文档角色分类结果。"""

    role: DocRole
    sub_reason: str
    year: Optional[int] = None
    nn: Optional[str] = None                    # 01/02/03/04
    is_revision: bool = False
    period_end: Optional[str] = None            # YYYYMMDD
    content_verified: Optional[bool] = None
    pages: Optional[int] = None


@dataclass
class QualityIssueDraft:
    """质量异常草稿，供写入 financial_quality_issue。"""

    canonical_code: str
    report_period: str
    rule_code: str
    severity: str                               # BLOCKER | WARNING | INFO
    detail: Dict[str, Any]
    scope: str = 'consolidated'
    stmt_version_id: Optional[str] = None
    note_id: Optional[str] = None
    release_id: Optional[str] = None


# 41 个高频核心宽列白名单（与 DDL financial_statement_version 严格一致）
CORE_WIDE_COLUMNS: List[str] = [
    'total_operating_revenue', 'operating_revenue', 'operating_cost',
    'tax_surcharges', 'selling_expense', 'admin_expense', 'rd_expense',
    'finance_expense', 'interest_expense', 'credit_impairment_loss',
    'asset_impairment_loss', 'operating_profit', 'net_profit_total',
    'net_profit_parent', 'net_profit_parent_deducted', 'eps_basic',
    'cash_funds', 'notes_and_accounts_receivable', 'inventory',
    'contract_assets', 'fixed_assets', 'goodwill', 'total_assets',
    'short_term_borrowings', 'current_portion_noncurrent_debt',
    'long_term_borrowings', 'bonds_payable', 'lease_liabilities',
    'contract_liabilities', 'advances_from_customers', 'total_liabilities',
    'other_equity_instruments', 'equity_parent', 'equity_total',
    'cash_received_sales', 'cfo_net', 'cash_capex', 'cfi_net', 'cff_net',
    'roe_weighted_disclosed', 'gross_margin_disclosed',
]
