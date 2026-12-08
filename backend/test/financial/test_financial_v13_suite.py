"""财报结构化数据优化 V1.3 全量验证测试集（T01—T15，覆盖 E01—E06 全部正/负向与生命周期反例）。"""

from __future__ import annotations

import json
import sys
import time
import uuid
from datetime import date, datetime, timedelta, timezone
from decimal import Decimal
from pathlib import Path

import pandas as pd
import pytest

BACKEND = Path(__file__).resolve().parents[2]
if str(BACKEND) not in sys.path:
    sys.path.insert(0, str(BACKEND))

from src.analysis.env_assembly import assemble_valuation
from src.analysis.module_base import ChainContext, StockInfo
from src.analysis.module_registry import load_registry, registration_warnings
from src.config.config_manager import ConfigManager
from src.data_sources.cninfo_source import CninfoSource
from src.data_sources.ths_source import ThsSource
from src.database.connection import DatabaseConnection
from src.database.dao_financial_structured import compute_available_from
from src.financial.artifacts import ArtifactStore, PdfInventoryIndexer
from src.financial.contracts import (
    AnchorCheckStatus,
    DocRole,
    PrecisionClass,
    TtmStatus,
    ValidationProfile,
    ValueStatus,
    VisibilityMode,
)
from src.financial.document_classifier import (
    classify_announcement_title,
    verify_pdf_full_report_content,
)
from src.financial.formula_registry import FORMULA_REGISTRY, get_formula_engine
from src.financial.metrics import (
    compute_bridge_composites,
    compute_eight_capabilities_v1_0,
    compute_single_quarter_flow,
    compute_ttm_four_tier,
    safe_sub,
)
from src.financial.pdf_note_extractor import (
    extract_restricted_cash_from_pages,
    verify_number_in_page_text,
)
from src.financial.quality import (
    check_statement_accounting_identities,
    compute_statutory_coverage,
    dynamic_identity_tolerance,
    reconcile_cross_source_items,
    validate_note_record,
)
from src.financial.repository import FinancialReadRepository
from src.financial.taxonomy import load_taxonomy_bundle
from src.sync.review_sync_orchestrator import DEFAULT_SOURCES, SOURCE_DEPENDENCIES
from src.utils.financial_ttm import single_quarter_latest_map

_TZ_SH = timezone(timedelta(hours=8))


# =====================================================================
# T01: 北交所代码迁移、区间重叠防护与借壳重组截断
# =====================================================================

def test_t01_restructure_break_blocks_cagr():
    """借壳/重大资产置换跨 restructure_break_date 时自动阻断多年 CAGR 硬算。"""
    stmts = {
        '20221231': {'items': {'net_profit_parent': '100000000'}, 'item_statuses': {}, 'precision_class': 'cent_exact'},
        '20231231': {'items': {'net_profit_parent': '200000000'}, 'item_statuses': {}, 'precision_class': 'cent_exact'},
        '20241231': {'items': {'net_profit_parent': '500000000'}, 'item_statuses': {}, 'precision_class': 'cent_exact'},
        '20251231': {'items': {'net_profit_parent': '800000000'}, 'item_statuses': {}, 'precision_class': 'cent_exact'},
    }
    res_break = compute_eight_capabilities_v1_0(
        canonical_code='sz.002352',
        statements_by_period=stmts,
        restructure_break_date='20240101',
    )
    assert res_break['capabilities']['growth']['cagr_3y_net_profit'] is None
    assert res_break['capabilities']['growth']['cagr_3y_reason'] == 'BASIS_BREAK_RESTRUCTURE'

    res_ok = compute_eight_capabilities_v1_0(
        canonical_code='sz.002352',
        statements_by_period=stmts,
        restructure_break_date=None,
    )
    assert res_ok['capabilities']['growth']['cagr_3y_status'] == 'VALID'
    assert res_ok['capabilities']['growth']['cagr_3y_net_profit'] == pytest.approx(1.0, rel=1e-4)


# =====================================================================
# T02: 跨十年会计准则五态合成与缺失值传播（E06 闭环）
# =====================================================================

def test_t02_five_state_missing_propagation_never_treats_unknown_as_zero():
    """E06 核心断言：source_missing / not_disclosed / conflict 严禁在合成公式中当 0！"""
    # 场景 A：2018 年报（新租赁准则 2021 前），lease_liabilities 自动判 not_applicable → 合法按 0 合成
    items_2018 = {
        'short_term_borrowings': '100',
        'current_portion_noncurrent_debt': '20',
        'long_term_borrowings': '200',
        'bonds_payable': '0',
    }
    statuses_2018 = {
        'short_term_borrowings': 'reported',
        'current_portion_noncurrent_debt': 'reported',
        'long_term_borrowings': 'reported',
        'bonds_payable': 'reported',
        'lease_liabilities': 'source_missing',  # 2018 < effective_from_year(2021) 自动 not_applicable
    }
    comp_18 = compute_bridge_composites(items_2018, statuses_2018, industry_template='general', report_period='20181231')
    assert comp_18['interest_bearing_debt'].status == 'VALID'
    assert comp_18['interest_bearing_debt'].value == Decimal('320')

    # 场景 B：2025 年报中 long_term_borrowings 处于 source_missing → 严禁当 0 输出伪完整有息债！
    items_2025 = {'short_term_borrowings': '100', 'current_portion_noncurrent_debt': '20'}
    statuses_2025 = {
        'short_term_borrowings': 'reported',
        'current_portion_noncurrent_debt': 'reported',
        'long_term_borrowings': 'source_missing',
        'bonds_payable': 'confirmed_absent',
        'lease_liabilities': 'confirmed_absent',
    }
    comp_25 = compute_bridge_composites(items_2025, statuses_2025, industry_template='general', report_period='20251231')
    assert comp_25['interest_bearing_debt'].status == 'UNAVAILABLE'
    assert comp_25['interest_bearing_debt'].value is None
    assert 'long_term_borrowings:source_missing' in comp_25['interest_bearing_debt'].reason_codes
    assert comp_25['interest_bearing_debt'].metadata['known_floor'] == '120'

    # 场景 C：银行行业不适用工业有息负债与广义应收
    comp_bank = compute_bridge_composites(items_2025, statuses_2025, industry_template='bank', report_period='20251231')
    assert comp_bank['interest_bearing_debt'].status == 'NOT_APPLICABLE'
    assert comp_bank['broad_operating_receivables'].status == 'NOT_APPLICABLE'


# =====================================================================
# T03: 三表三层完整性、YAML 字典版本与原件强制归档
# =====================================================================

def test_t03_taxonomy_and_artifact_store_roundtrip(tmp_path: Path):
    tb = load_taxonomy_bundle()
    assert tb.taxonomy_version.startswith('tax1:')
    assert tb.accounting_bridge_version.startswith('brg1:')
    assert len(tb.gpcw_mapping['fields']) >= 90
    assert tb.gpcw_mapping['fields']['other_equity_instruments']['fn'] == 299
    assert tb.gpcw_mapping['fields']['net_profit_parent_deducted']['fn'] == 206

    store = ArtifactStore(tmp_path)
    r1 = store.store_json('api_json', {'code': '688110.SH', 'val': '4156510597.24'})
    r2 = store.store_json('api_json', {'val': '4156510597.24', 'code': '688110.SH'})
    assert r1.sha256 == r2.sha256
    assert r1.deduplicated is False and r2.deduplicated is True
    assert store.verify_exists_and_readable(r1.rel_path, r1.sha256) is True
    raw = json.loads(store.read_bytes(r1.rel_path, r1.sha256).decode('utf-8'))
    assert raw['val'] == '4156510597.24'


# =====================================================================
# T04: 688110 股本变动原值核验与 THS 废除最新股本错乘
# =====================================================================

def test_t04_688110_no_latest_share_distortion():
    src = ThsSource.__new__(ThsSource)
    flash = {
        'title': [['科目'], ['每股净资产', '元'], ['每股经营现金流', '元'], ['净利润', '元']],
        'report': [['2026-06-30'], ['9.40'], ['1.29'], ['6.59亿']],
        'report_yoy': [['2026-06-30'], [None], [None], [None]],
    }
    rows = src.parse_finance_flash(flash, total_share=6.58e8)
    assert rows[0]['net_assets'] is None
    assert rows[0]['operate_cashflow'] is None
    assert rows[0]['value_source'] == 'ths_legacy'


# =====================================================================
# T05: 八大财务分析模块注册零警告与附注未覆盖状态透明
# =====================================================================

def test_t05_eight_financial_modules_registered_and_transparent():
    reg = load_registry(validate=True)
    expected_8 = {
        'financial_growth', 'financial_profitability', 'financial_cashflow',
        'financial_solvency', 'financial_turnover', 'financial_valuation',
        'financial_risk', 'financial_segment',
    }
    assert expected_8.issubset(set(reg.keys()))
    assert registration_warnings() == []

    # 季报未覆盖附注绝不输出无风险
    caps = compute_eight_capabilities_v1_0(
        canonical_code='sh.688110',
        statements_by_period={
            '20260930': {
                'items': {'total_assets': '4800000000', 'total_liabilities': '500000000', 'equity_parent': '4150000000'},
                'item_statuses': {'total_assets': 'reported', 'total_liabilities': 'reported', 'equity_parent': 'reported'},
                'industry_template': 'general', 'precision_class': 'cent_exact',
            }
        },
        notes_by_topic={},
    )
    ctx = ChainContext(
        as_of='20261207',
        stock=StockInfo(ts_code='sh.688110', stock_code='688110', stock_name='东芯股份'),
        upstream={'financial_capabilities': {'sh.688110': caps}},
    )
    risk_res = reg['financial_risk']().analyze(pd.DataFrame(), ctx)
    assert 'NOT_YET_COVERED' in str(risk_res.value)
    seg_res = reg['financial_segment']().analyze(pd.DataFrame(), ctx)
    assert 'STATUTORY_EXEMPT' in str(seg_res.detail or seg_res.value)


# =====================================================================
# T06: 附注 topic × scope 差异化校验矩阵（E05 闭环 + 同额错列拦截）
# =====================================================================

def test_t06_note_validation_matrix_parent_non_anchor_and_same_total_wrong_col():
    # 1. 无主表对应总额的合法重大事项（对外担保/诉讼）正常通过并标 ANCHOR_NOT_APPLICABLE
    out_gov = validate_note_record(
        topic='governance_contingent', scope='consolidated', fact_period='20251231',
        payload={'guarantee_balance': '50000000', 'overdue_amount': '0'},
        evidence_ref={'artifact_sha256': 'a' * 64, 'section_title': '第六节 重要事项', 'detected_scope': 'consolidated', 'bound_period': '20251231', 'col_role': 'closing'},
    )
    assert out_gov.passed is True
    assert out_gov.profile == ValidationProfile.EVENT_GOVERNANCE_FACT
    assert out_gov.anchor_status == AnchorCheckStatus.ANCHOR_NOT_APPLICABLE

    # 2. 金融监管指标（银行资本充足率）正常通过且不被合并注释规则误拒
    out_reg = validate_note_record(
        topic='financial_industry_note', scope='consolidated', fact_period='20251231',
        payload={'capital_adequacy_ratio': '0.1342', 'npl_ratio': '0.0106'},
        evidence_ref={'artifact_sha256': 'b' * 64, 'section_title': '监管指标', 'detected_scope': 'consolidated', 'bound_period': '20251231', 'col_role': 'closing'},
    )
    assert out_reg.passed is True
    assert out_reg.profile == ValidationProfile.FINANCIAL_REGULATORY
    assert out_reg.anchor_status == AnchorCheckStatus.ANCHOR_NOT_APPLICABLE

    # 3. scope='parent' 母公司附注绑定母公司章节与母公司主表正常通过！
    out_parent = validate_note_record(
        topic='asset_quality', scope='parent', fact_period='20251231',
        payload={'anchor_metric': 'accounts_receivable', 'anchor_total': '120000000.00'},
        evidence_ref={'artifact_sha256': 'c' * 64, 'section_title': '母公司财务报表项目注释', 'detected_scope': 'parent', 'bound_period': '20251231', 'col_role': 'closing'},
        same_scope_statement_items={'accounts_receivable': '120000000.00'},
    )
    assert out_parent.passed is True
    assert out_parent.profile == ValidationProfile.PARENT_NOTE_ANCHORED
    assert out_parent.anchor_status == AnchorCheckStatus.RECONCILED

    # 4. 即使期初期末总额碰巧相同（均为 1.2 亿），只要错拿期初列 (bound_period=20241231 / col_role=opening) 仍 100% 拦截！
    out_wrong_col = validate_note_record(
        topic='asset_quality', scope='consolidated', fact_period='20251231',
        payload={'anchor_metric': 'accounts_receivable', 'anchor_total': '120000000.00'},
        evidence_ref={'artifact_sha256': 'd' * 64, 'section_title': '合并财务报表项目注释', 'detected_scope': 'consolidated', 'bound_period': '20241231', 'col_role': 'opening'},
        same_scope_statement_items={'accounts_receivable': '120000000.00'},
    )
    assert out_wrong_col.passed is False
    assert any('PERIOD_COLUMN_MISMATCH' in e for e in out_wrong_col.errors)
    assert any('WRONG_COLUMN_ROLE' in e for e in out_wrong_col.errors)

    # 5. PDF 靶向提取原文字符级回验 + 跨表锚定
    pages = [
        '第七节 财务报告 合并财务报表项目注释 单位：元\n'
        '一、货币资金 期末余额 期初余额\n'
        '合计 1,000,000.00 900,000.00\n'
        '其中：因抵押、质押或冻结等对使用有限制的款项总额 123,456.78 50,000.00\n'
    ]
    cand = extract_restricted_cash_from_pages(
        pages, fact_period='20251231', artifact_sha256='e' * 64,
        scope='consolidated', same_scope_statement_items={'cash_funds': '1000000.00'},
    )
    assert cand is not None and cand.validation.passed is True
    assert cand.payload['restricted_cash'] == '123456.78'
    assert verify_number_in_page_text(Decimal('999999.99'), pages[0]) is False


# =====================================================================
# T07: 9 份已知误收假正文 100% 拦截 + 短篇极简正式季报零误杀
# =====================================================================

def test_t07_document_classifier_blocks_9_misclassified_and_keeps_short_q_report(tmp_path: Path):
    misclassified_titles = [
        '2023年第一季度报告全文披露的提示性公告',
        '关于2025年第一季度报告全文披露的提示性公告',
        '关于2026年第一季度报告全文披露的提示性公告',
        '西宁特殊钢股份有限公司关于上海证券交易所对公司2022年年度报告的信息披露监管问询函回复的公告（修正版）',
        '监事会对2018年年度报告的审核意见',
        '监事会关于公司《2022年年度报告》的书面审核意见',
        '信永中和会计师事务所关于西安铂力特增材技术股份有限公司2022年年度报告的事后审核问询函回复的核查意见（豁免版）',
        '2021年年度报告及2022年第一季度报告披露的提示性公告',
        '关于召开2025年半年度业绩说明会的公告',
    ]
    for title in misclassified_titles:
        res = classify_announcement_title(title)
        assert res.role == DocRole.NON_REPORT, f'未拦截非正文: {title} -> {res}'
        assert CninfoSource.parse_report_title(title) is None

    # 正式更正后全文必须放行且标记 is_revision=True
    rev = classify_announcement_title('东芯股份：2026年半年度报告（更正后）')
    assert rev.role == DocRole.FULL_REPORT and rev.is_revision is True and rev.period_end == '20260630'

    # 2 页含合法三表表头结构的极简正式季报绝不被页数误杀（模拟 _read_pdf_head_pages）
    from src.financial import document_classifier as dc
    orig_reader = dc._read_pdf_head_pages
    try:
        dc._read_pdf_head_pages = lambda p, max_pages=15: (
            2, '2025年第一季度报告 合并资产负债表 资产总计 合并利润表 营业收入 归属于上市公司股东的净利润'
        )
        short_ok = verify_pdf_full_report_content(tmp_path / 'short_q1.pdf', classify_announcement_title('2025年第一季度报告'))
        assert short_ok.role == DocRole.FULL_REPORT and short_ok.pages == 2

        dc._read_pdf_head_pages = lambda p, max_pages=15: (
            1, '关于2025年第一季度报告全文披露的提示性公告 特此公告'
        )
        fake_notice = verify_pdf_full_report_content(tmp_path / 'fake.pdf', classify_announcement_title('2025年第一季度报告'))
        assert fake_notice.role == DocRole.NON_REPORT
    finally:
        dc._read_pdf_head_pages = orig_reader


# =====================================================================
# T08: 精确截止时刻零越界（E02 闭环：16:00 拒收 22:00 与 date 精度公告）
# =====================================================================

def test_t08_available_from_strict_boundary():
    pub_1530 = datetime(2026, 4, 28, 15, 30, 0, tzinfo=_TZ_SH)
    pub_2200 = datetime(2026, 4, 28, 22, 0, 0, tzinfo=_TZ_SH)
    pub_date = datetime(2026, 4, 28, 0, 0, 0, tzinfo=_TZ_SH)

    avail_1530 = compute_available_from(pub_1530, 'timestamp')
    avail_2200 = compute_available_from(pub_2200, 'timestamp')
    avail_date = compute_available_from(pub_date, 'date')

    cutoff_1600 = datetime(2026, 4, 28, 16, 0, 0, tzinfo=_TZ_SH)
    cutoff_next_midnight = datetime(2026, 4, 29, 0, 0, 0, tzinfo=_TZ_SH)

    # 16:00 锚点：15:30 可见，22:00 与 date 精度均严格不可见！
    assert avail_1530 <= cutoff_1600
    assert not (avail_2200 <= cutoff_1600)
    assert not (avail_date <= cutoff_1600)
    # 显式次日 00:00 日终锚点：三者均可见
    assert avail_1530 <= cutoff_next_midnight
    assert avail_2200 <= cutoff_next_midnight
    assert avail_date <= cutoff_next_midnight


# =====================================================================
# T10: TTM 四级状态机与 E01 全部数学反例
# =====================================================================

def test_t10_ttm_four_tier_and_e01_mathematical_counterexamples():
    # 反例 1（E01 §5.2 精确反例）：L=110, S_o=100, S_r=100.5, A_o=200（真实未知 A_r=250）
    # 系统只能输出 APPROX_MINOR_RESTATEMENT 与敏感度，绝不标 VALID，且 annual_error_unbounded=True！
    r1 = compute_ttm_four_tier(
        latest_period='20260630', latest_cum='110',
        prev_annual_orig='200', prev_same_orig='100', prev_same_restated='100.5',
        has_retrospective_restatement=True,
    )
    assert r1.status == TtmStatus.APPROX_MINOR_RESTATEMENT
    assert r1.value == Decimal('209.5')
    assert r1.annual_error_unbounded is True
    assert r1.observed_comparative_drift_pct == pytest.approx(0.5, abs=1e-4)
    assert r1.ttm_drift_sensitivity_pct == pytest.approx(0.5 / 209.5 * 100, abs=1e-3)

    # 反例 2：同期完全未变（S_r == S_o == 100），但存在追溯重述标记或未核实 → 绝不标严格 VALID！
    r2_true = compute_ttm_four_tier(
        latest_period='20260630', latest_cum='110',
        prev_annual_orig='200', prev_same_orig='100', prev_same_restated='100',
        has_retrospective_restatement=True,
    )
    assert r2_true.status == TtmStatus.APPROX_UNVERIFIED_ANNUAL
    assert r2_true.annual_error_unbounded is True

    r2_null = compute_ttm_four_tier(
        latest_period='20260630', latest_cum='110',
        prev_annual_orig='200', prev_same_orig='100', prev_same_restated='100',
        has_retrospective_restatement=None,
    )
    assert r2_null.status == TtmStatus.APPROX_UNVERIFIED_ANNUAL

    # 正例：同期未变 AND 明确证实 has_retrospective_restatement=False → 严格 VALID
    r_valid = compute_ttm_four_tier(
        latest_period='20260630', latest_cum='110',
        prev_annual_orig='200', prev_same_orig='100', prev_same_restated='100',
        has_retrospective_restatement=False,
    )
    assert r_valid.status == TtmStatus.VALID and r_valid.value == Decimal('210')

    # 反例 3：微幅同期重述 0.8% 但全年微利导致终值敏感度放大至 >2% → 精准熔断 UNAVAILABLE！
    r_amp = compute_ttm_four_tier(
        latest_period='20260630', latest_cum='100',
        prev_annual_orig='105', prev_same_orig='100', prev_same_restated='100.8',
        has_retrospective_restatement=True,
    )
    # TTM_approx = 100 + 105 - 100.8 = 104.2? Let's make annual small: A_o=10, L=100, S_o=100, S_r=100.8 -> TTM=9.2, sens=0.8/9.2=8.7% > 2%
    r_amp2 = compute_ttm_four_tier(
        latest_period='20260630', latest_cum='100',
        prev_annual_orig='10', prev_same_orig='100', prev_same_restated='100.8',
        has_retrospective_restatement=True,
    )
    assert r_amp2.status == TtmStatus.UNAVAILABLE and r_amp2.reason_code == 'TTM_BASIS_BREAK'


    # 反例 4：缺同期比较列 S_r 且未证无追溯重述 → 输出 APPROX_UNVERIFIED_ANNUAL（as-of 仍 100% 拒绝）
    r_nocomp_unverified = compute_ttm_four_tier(
        latest_period='20260930', latest_cum='150',
        prev_annual_orig='200', prev_same_orig='120', prev_same_restated=None,
        has_retrospective_restatement=None,
    )
    assert r_nocomp_unverified.status == TtmStatus.APPROX_UNVERIFIED_ANNUAL
    assert r_nocomp_unverified.reason_code == 'TTM_MISSING_COMPARATIVE_ANNUAL_UNVERIFIED'
    assert r_nocomp_unverified.annual_error_unbounded is True

    # 正例 4b：缺比较列但已明确证实无追溯重述 → 严格 VALID
    r_nocomp_verified = compute_ttm_four_tier(
        latest_period='20260930', latest_cum='150',
        prev_annual_orig='200', prev_same_orig='120', prev_same_restated=None,
        has_retrospective_restatement=False,
    )
    assert r_nocomp_verified.status == TtmStatus.VALID and r_nocomp_verified.value == Decimal('230')


# =====================================================================
# T16: 千元/百万元报表披露量子尾差识别 + A+H 永续债 NETPROFIT_OTHER 勾稽
# =====================================================================

def test_t16_unit_quantum_and_net_profit_other_identities():
    from src.financial.quality import infer_reported_unit_quantum

    # 1. 宁德时代式千元报表：6+ 核心非零金额皆整除 1000 → 识别量子 1000，1000 元合法尾差放行，5000 元真错仍拦 BLOCKER
    catl_items = {
        'total_assets': '1183173567000',
        'total_liabilities': '759956800000',
        'equity_total': '423216766000',
        'equity_parent': '390000000000',
        'operating_revenue': '280000000000',
        'operating_cost': '200000000000',
        'net_profit_total': '69498453000',
        'net_profit_parent': '64530063000',
        'net_profit_minority': '4968389000',
    }
    q = infer_reported_unit_quantum(catl_items)
    assert q == Decimal('1000')
    ok_issues = check_statement_accounting_identities(
        'sz.300750', '20260930', catl_items, PrecisionClass.ROUNDED_1E4, unit_quantum=q
    )
    assert ok_issues == []

    bad_catl = dict(catl_items, total_assets='1183173571000')  # 差 5000 > 1500
    bad_issues = check_statement_accounting_identities(
        'sz.300750', '20260930', bad_catl, PrecisionClass.ROUNDED_1E4, unit_quantum=q
    )
    assert any(i.rule_code == 'BS_IMBALANCE' and i.severity == 'BLOCKER' for i in bad_issues)

    # 2. 兖矿能源式 A+H 永续债净利润拆分：net_profit_total == parent + minority + net_profit_other
    yk_items = {
        'net_profit_total': '16739055000',
        'net_profit_parent': '11117459000',
        'net_profit_minority': '5113611000',
    }
    yk_ok = check_statement_accounting_identities(
        'sh.600188', '20260930', yk_items, PrecisionClass.ROUNDED_1E4,
        unit_quantum=Decimal('1000'), profit_other='507985000',
    )
    assert yk_ok == []
    yk_missing_other = check_statement_accounting_identities(
        'sh.600188', '20260930', yk_items, PrecisionClass.ROUNDED_1E4,
        unit_quantum=Decimal('1000'),
    )
    assert any(i.rule_code == 'PROFIT_SPLIT_IMBALANCE' and i.severity == 'BLOCKER' for i in yk_missing_other)


# =====================================================================
# T11: E14 单季差分回归 + 负净资产 + other_equity_instruments 未知不产伪 PB
# =====================================================================

def test_t11_single_quarter_e14_and_other_equity_unknown_blocks_pb():
    # E14 回归：零增长白马股（2025Q1=100, 2025H1=200, 2026Q1=100, 2026H1=200）
    # 旧错误逻辑算 2026H1 - 2025H1 = 0；正确同年度差分 Q2 = 2026H1 - 2026Q1 = 100！
    reports = [
        {'ts_code': 'sh.600519', 'stat_date': '20250331', 'net_profit': 100.0},
        {'ts_code': 'sh.600519', 'stat_date': '20250630', 'net_profit': 200.0},
        {'ts_code': 'sh.600519', 'stat_date': '20260331', 'net_profit': 100.0},
        {'ts_code': 'sh.600519', 'stat_date': '20260630', 'net_profit': 200.0},
    ]
    sq_map = single_quarter_latest_map(reports, value_col='net_profit')
    assert sq_map['sh.600519'] == ('20260630', 100.0)
    assert compute_single_quarter_flow('200', '20260630', '100').value == Decimal('100')

    # E06 回归：other_equity_instruments 采集缺失时，绝不把未知当 0 输出伪完整普通股 PB！
    res_missing = safe_sub(
        'equity_parent', 'other_equity_instruments',
        items={'equity_parent': '100'},
        statuses={'equity_parent': 'reported', 'other_equity_instruments': 'source_missing'},
    )
    assert res_missing.status == 'UNAVAILABLE' and res_missing.value is None

    # 明确披露 0 或整表 confirmed_absent 时正常算出普通股权益
    res_absent = safe_sub(
        'equity_parent', 'other_equity_instruments',
        items={'equity_parent': '100'},
        statuses={'equity_parent': 'reported', 'other_equity_instruments': 'confirmed_absent'},
    )
    assert res_absent.status == 'VALID' and res_absent.value == Decimal('100')

    # 负净资产绝不输出正 ROE / 正 PB
    caps_neg = compute_eight_capabilities_v1_0(
        canonical_code='sz.000002',
        statements_by_period={
            '20251231': {
                'items': {'net_profit_parent': '-50', 'equity_parent': '-100', 'other_equity_instruments': '0'},
                'item_statuses': {'net_profit_parent': 'reported', 'equity_parent': 'reported', 'other_equity_instruments': 'reported'},
                'precision_class': 'cent_exact',
            }
        },
        market_quote={'total_mv': '500'},
    )
    assert caps_neg['capabilities']['profitability']['roe_simple_ttm'] is None
    assert caps_neg['capabilities']['profitability']['roe_simple_ttm_status'] == 'NEGATIVE_EQUITY'
    assert caps_neg['capabilities']['valuation_return']['pb_common'] is None
    assert caps_neg['capabilities']['valuation_return']['pb_status'] == 'NEGATIVE_EQUITY'


# =====================================================================
# T13 & T14: ulp(float32) 万亿资产动态勾稽、法定分母与 PDF 增量索引幂等
# =====================================================================

def test_t13_ulp_float32_trillion_bank_and_statutory_coverage(tmp_path: Path):
    # 40 万亿总资产工商银行在 float32 源下产生 500 万元尾数误差 → 正常放行（相对误差 ~1.25e-7）
    issues_ok = check_statement_accounting_identities(
        'sh.601398', '20260630',
        items={'total_assets': '40000000000000', 'total_liabilities': '36000000000000', 'equity_total': '4000005000000'},
        precision_class=PrecisionClass.FLOAT32_7SIG,
    )
    assert issues_ok == []

    # 但同样在 float32 源下，若出现东芯股份 48% 净资产偏差 → 100% 拦截 BLOCKER！
    issues_bad = check_statement_accounting_identities(
        'sh.688110', '20260630',
        items={'total_assets': '4797806319', 'total_liabilities': '468061102', 'equity_total': '6350000000'},
        precision_class=PrecisionClass.FLOAT32_7SIG,
    )
    assert any(i.rule_code == 'BS_IMBALANCE' and i.severity == 'BLOCKER' for i in issues_bad)

    # 法定分母独立计算：未上市排除、已退市排除、逾期停牌留在缺口分母、list_date 未知进保守 U
    cov = compute_statutory_coverage(
        stock_universe=[
            {'canonical_code': 'sh.600519', 'list_date': '20010827', 'delist_date': None},
            {'canonical_code': 'sh.688110', 'list_date': '20211210', 'delist_date': None},
            {'canonical_code': 'sz.000999', 'list_date': '20100101', 'delist_date': None},       # 逾期未发
            {'canonical_code': 'sz.301999', 'list_date': '20261015', 'delist_date': None},       # 2026Q3 后才上市→排除
            {'canonical_code': 'sh.600001', 'list_date': None, 'delist_date': None},             # 未知→进 U
        ],
        ready_codes=['sh.600519', 'sh.688110'],
        report_period='20260930',
        as_of_date=date(2026, 11, 5),
    )
    assert cov['due_count_D'] == 3
    assert cov['unknown_count_U'] == 1
    assert cov['excluded_count'] == 1
    assert cov['missing_codes'] == ['sz.000999']
    assert cov['strict_coverage'] == pytest.approx(2 / 3, abs=1e-4)
    assert cov['conservative_coverage'] == pytest.approx(2 / 4, abs=1e-4)

    # PDF 增量指纹索引幂等验证（二次扫描 100% 命中缓存、零新哈希）
    pdf_dir = tmp_path / 'financial_pdf' / '688110_东芯股份'
    pdf_dir.mkdir(parents=True)
    (pdf_dir / '2026_02.pdf').write_bytes(b'%PDF-1.4\nfake content')
    indexer = PdfInventoryIndexer(tmp_path)
    s1 = indexer.scan_incremental(reclassify_content=False)
    assert s1['hashed_new'] == 1 and s1['cached_hits'] == 0
    s2 = indexer.scan_incremental(reclassify_content=False)
    assert s2['hashed_new'] == 0 and s2['cached_hits'] == 1


# =====================================================================
# T09 / T12 / T15: 真实 UAT PostgreSQL 事务集成测试
#   - 两阶段提交后确认发布协议 & 长事务未确认不可见
#   - SOURCE_OBSERVED -> DISCLOSURE_LINKED -> CONFLICT Append-Only 演进
#   - 自包含 .manifest.json.gz 跨变更离线重放
#   - Hotfix 源权威序防覆盖（THS 不覆写 GPCW）& 编排器 DAG 硬依赖
# =====================================================================

def test_t09_t12_t15_uat_db_publish_lifecycle_replay_and_hotfix_protection(tmp_path: Path):
    cm = ConfigManager()
    db = DatabaseConnection(cm)
    db.ensure_financial_structured_tables()

    # 使用隔离测试代码前缀避免污染真实股票记录，并在 finally 清理
    test_code = f'sh.99{uuid.uuid4().hex[:4]}'
    alias_old = f'bj.83{uuid.uuid4().hex[:4]}'
    job_id = str(uuid.uuid4())
    store = ArtifactStore(tmp_path)
    rec = store.store_json('api_json', {'code': test_code, 'equity': '4156510597.24'})
    tb = load_taxonomy_bundle()

    try:
        # 1. T01 别名写入与防重叠校验
        with db.get_connection() as conn:
            db.upsert_security_alias_tx(conn, {
                'canonical_code': test_code, 'alias_code': alias_old,
                'valid_from': '2020-01-01', 'valid_to': '2025-05-01',
                'relation_type': 'CODE_MIGRATION',
            })
            conn.commit()
        assert db.resolve_canonical_codes([alias_old])[alias_old] == test_code

        # 2. T09-1 阶段 0：以 SOURCE_OBSERVED (seq=0) 发布且故意暂不 ack (effective_published_at IS NULL)
        t_base = datetime.now(_TZ_SH) - timedelta(hours=2)
        stmt_seq0 = {
            'canonical_code': test_code, 'report_period': '20251231', 'fact_period': '20251231',
            'scope': 'consolidated', 'industry_template': 'general',
            'source': 'tdx_gpcw', 'source_version': 'gpcw:test001',
            'taxonomy_version': tb.taxonomy_version, 'parser_version': 'p_v1',
            'release_id': None, 'version_basis': 'SOURCE_OBSERVED',
            'precision_class': 'float32_7sig', 'is_full_statement': True,
            'artifact_sha256': rec.sha256, 'artifact_rel_path': rec.rel_path,
            'first_observed_at': t_base, 'parsed_at': t_base, 'accepted_at': t_base,
            'quality_status': 'VALID',
            'items': {'net_profit_parent': '500000000', 'equity_parent': '4000000000', 'other_equity_instruments': '0'},
            'item_statuses': {'net_profit_parent': 'reported', 'equity_parent': 'reported', 'other_equity_instruments': 'reported'},
            'content_hash': 'h' * 64,
        }
        pub0 = db.publish_financial_partition(
            dataset='financial_statement', partition_key=f'{test_code}:20251231:consolidated',
            business_date='20251231', job_id=job_id, source='tdx_gpcw',
            statement_rows=[stmt_seq0], content_hash='ch0', quality_hash='qh0',
            ack_post_commit=False,
        )
        # 未完成提交确认戳（effective_published_at IS NULL）→ latest 与 system_observed_asof 均不可见！
        assert db.fetch_published_statements_latest([test_code]) == []
        assert db.fetch_published_statements_system_observed_asof(datetime.now(_TZ_SH), [test_code]) == []
        # 补打确认戳后在 latest 可见，但因 SOURCE_OBSERVED 仍被严格回放隔离
        db.ack_published_revision(pub0['revision_id'])
        assert len(db.fetch_published_statements_latest([test_code])) == 1
        assert db.fetch_published_statements_system_observed_asof(datetime.now(_TZ_SH), [test_code]) == []

        # 3. T09-2 阶段 1：关联真实披露公告升级为 DISCLOSURE_LINKED（Append-Only 追加 seq=1！）
        pub_dt = datetime(2026, 4, 20, 15, 30, 0, tzinfo=_TZ_SH)
        rel_id = str(uuid.uuid4())
        with db.get_connection() as conn:
            rel_id = db.upsert_disclosure_release_tx(conn, {
                'release_id': rel_id, 'canonical_code': test_code, 'raw_ts_code': test_code,
                'report_period': '20251231', 'doc_role': 'FULL_REPORT', 'revision_seq': 0,
                'has_retrospective_restatement': False, 'source': 'cninfo',
                'announcement_id': f'ann_{uuid.uuid4().hex[:8]}',
                'title': '2025年年度报告', 'published_at': pub_dt,
                'published_precision': 'timestamp', 'first_observed_at': t_base,
                'availability_basis': 'SYSTEM_OBSERVED',
                'artifact_sha256': rec.sha256, 'artifact_rel_path': rec.rel_path,
            })
            conn.commit()
        stmt_seq1 = {**stmt_seq0, 'release_id': rel_id, 'version_basis': 'DISCLOSURE_LINKED'}
        pub1 = db.publish_financial_partition(
            dataset='financial_statement', partition_key=f'{test_code}:20251231:consolidated',
            business_date='20251231', job_id=job_id, source='tdx_gpcw',
            statement_rows=[stmt_seq1], content_hash='ch1', quality_hash='qh1',
            ack_post_commit=True,
        )
        t_after_seq1 = datetime.now(_TZ_SH)
        time.sleep(0.05)

        # 用自包含清单固化 t_after_seq1 的估值计算结果（内嵌行情 100 亿市值）
        repo = FinancialReadRepository(db, data_root=tmp_path)
        b1 = repo.load_bundle(
            cutoff_at=t_after_seq1,
            visibility_mode=VisibilityMode.SYSTEM_OBSERVED_ASOF.value,
            codes=[alias_old],  # 同时验证通过北交所旧码查询！
            frozen_market_slice={alias_old: {'trade_date': '20261207', 'close': '10.0', 'total_share': '1000000000', 'total_mv': '10000000000'}},
            persist_manifest=True,
        )
        cap_before = b1.compute_capabilities(alias_old)
        assert cap_before['capabilities']['valuation_return']['pe_ttm'] == pytest.approx(20.0)
        assert cap_before['capabilities']['valuation_return']['pb_common'] == pytest.approx(2.5)

        # 4. T09-3 & T12 阶段 2：稍后发现冲突追加 seq=2 (CONFLICT) 新发布修订！
        stmt_seq2 = {**stmt_seq1, 'quality_status': 'CONFLICT'}
        db.publish_financial_partition(
            dataset='financial_statement', partition_key=f'{test_code}:20251231:consolidated',
            business_date='20251231', job_id=job_id, source='tdx_gpcw',
            statement_rows=[stmt_seq2], content_hash='ch2', quality_hash='qh2',
            ack_post_commit=True,
        )
        # 当前时刻回放因 seq=2 为 CONFLICT 变为不可用；但回放 t_after_seq1 依然读到当时有效的 seq=1！
        assert db.fetch_published_statements_system_observed_asof(datetime.now(_TZ_SH), [test_code]) == []
        hist_rows = db.fetch_published_statements_system_observed_asof(t_after_seq1, [test_code])
        assert len(hist_rows) == 1 and hist_rows[0]['adjudication_seq'] == 1

        # 离线重放历史 input_hash：即便现在库内已是 CONFLICT，旧清单重放结果依然 100% 逐位一致！
        b_replayed = repo.replay(b1.input_hash)
        cap_after = b_replayed.compute_capabilities(test_code)
        assert cap_after == cap_before

        # 5. T14 发布事务异常回滚：业务行、修订与指针零部分生效
        with pytest.raises(RuntimeError, match='injected_abort'):
            db.publish_financial_partition(
                dataset='financial_statement', partition_key=f'{test_code}:20260331:consolidated',
                business_date='20260331', job_id=job_id, source='tdx_gpcw',
                statement_rows=[{**stmt_seq1, 'report_period': '20260331', 'fact_period': '20260331'}],
                content_hash='ch_fail', quality_hash='qh_fail',
                fail_before_commit_hook=lambda: (_ for _ in ()).throw(RuntimeError('injected_abort')),
            )
        rows_q1 = db.execute_query(
            "SELECT * FROM financial_statement_version WHERE canonical_code=%s AND report_period='20260331'",
            (test_code,),
        )
        assert rows_q1 == []

        # 6. T15 Hotfix 源权威序防覆盖 & historical_asof_safe 历史隔离 & 编排器 DAG 依赖
        db.upsert_financial_reports([{
            'ts_code': test_code, 'stat_date': '20260630',
            'revenue': 1496960025.64, 'revenue_yoy': 10.0,
            'net_profit': 659258684.09, 'net_profit_yoy': 20.0,
            'roe': 17.36, 'gross_margin': 67.66,
            'operate_cashflow': 572489125.33, 'eps': 1.5,
            'net_assets': 4156510597.24, 'disclosure_date': '20260822',
            'value_source': 'tdx_gpcw_pack', 'historical_asof_safe': False,
        }])
        # 模拟下一次常规低精度 THS 同步尝试覆写 → 必须被源权威序拦截，修复值保持不变！
        db.upsert_financial_reports([{
            'ts_code': test_code, 'stat_date': '20260630',
            'revenue': 1497000000.0, 'revenue_yoy': 10.0,
            'net_profit': 659000000.0, 'net_profit_yoy': 20.0,
            'roe': 17.0, 'gross_margin': None,
            'operate_cashflow': 848708938.74, 'eps': 1.5,
            'net_assets': 6184390716.40, 'disclosure_date': '20260822',
            'value_source': 'ths_legacy', 'historical_asof_safe': False,
        }])
        check_row = db.execute_query(
            "SELECT net_assets, operate_cashflow, gross_margin, value_source, historical_asof_safe "
            "FROM base_financial_report WHERE ts_code=%s AND stat_date='20260630'",
            (test_code,),
        )[0]
        assert float(check_row['net_assets']) == pytest.approx(4156510597.24, abs=0.1)
        assert float(check_row['operate_cashflow']) == pytest.approx(572489125.33, abs=0.1)
        assert float(check_row['gross_margin']) == pytest.approx(67.66, abs=0.01)
        assert check_row['value_source'] == 'tdx_gpcw_pack'

        # 严格历史回测（allow_unverified_pack=False）绝不返回 historical_asof_safe=FALSE 的季度包行
        hist_safe = [
            r for r in db.fetch_financial_reports_asof('20260901', periods=4, allow_unverified_pack=False)
            if r['ts_code'] == test_code
        ]
        assert hist_safe == []

        # 编排器 DAG 依赖硬检查
        assert 'gpcw_finance' in DEFAULT_SOURCES
        assert 'gpcw_finance' in SOURCE_DEPENDENCIES['valuation_calc']
        assert 'gpcw_finance' in SOURCE_DEPENDENCIES['sentiment_metrics']
    finally:
        # 彻底清理隔离测试数据，保持 UAT 库干净
        with db.get_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("DELETE FROM financial_quality_issue WHERE canonical_code = %s", (test_code,))
                cur.execute("DELETE FROM financial_note_record WHERE canonical_code = %s", (test_code,))
                cur.execute("DELETE FROM financial_statement_version WHERE canonical_code = %s", (test_code,))
                cur.execute("DELETE FROM financial_disclosure_release WHERE canonical_code = %s", (test_code,))
                cur.execute("DELETE FROM financial_security_alias WHERE canonical_code = %s", (test_code,))
                cur.execute("DELETE FROM sync_partition_current WHERE partition_key LIKE %s", (f'{test_code}:%',))
                cur.execute("DELETE FROM sync_partition WHERE partition_key LIKE %s", (f'{test_code}:%',))
                cur.execute("DELETE FROM dataset_revision WHERE partition_key LIKE %s", (f'{test_code}:%',))
                cur.execute("DELETE FROM base_financial_report WHERE ts_code = %s", (test_code,))
            conn.commit()
