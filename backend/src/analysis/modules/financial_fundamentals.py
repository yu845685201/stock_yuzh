"""八大财务基本面分析纯函数模块（V1.3 M6，接入 analysis 链注册表）。

全部 8 个模块严格遵守 analysis 模块纯函数红线（零数据库/零网络访问）：
数据由链级 env 装配（ctx.upstream['financial_capabilities'][ts_code]）提供，
若缺失或能力不足一律诚实返回「数据不足」并附明细原因，绝不将缺失推导为无风险。
"""

from __future__ import annotations

from typing import Any, ClassVar, Dict, List, Optional

import pandas as pd

from ..module_base import AnalysisModule, ChainContext, ModuleResult


def _get_cap(ctx: ChainContext, cap_key: str) -> Optional[Dict[str, Any]]:
    fin_map = (ctx.upstream or {}).get('financial_capabilities')
    if not fin_map:
        return None
    entry = fin_map.get(ctx.stock.ts_code)
    if not entry:
        return None
    return (entry.get('capabilities') or {}).get(cap_key)


class FinancialGrowthModule(AnalysisModule):
    name: ClassVar[str] = '财报成长性分析'
    name_en: ClassVar[str] = 'financial_growth'
    description: ClassVar[str] = (
        '基于结构化三表输出单季营收/归母/扣非净利、四级 TTM 状态及 3 年 CAGR（防借壳跨期与负基数）'
    )
    required_columns: ClassVar[List[str]] = []
    max_lookback: ClassVar[int] = 1
    hit_rule: ClassVar[str] = 'reason'

    def analyze(self, df: pd.DataFrame, ctx: ChainContext) -> ModuleResult:
        g = _get_cap(ctx, 'growth')
        if not g or g.get('ttm_net_profit_parent') is None:
            return ModuleResult.insufficient(
                f"成长性数据不足({(g or {}).get('ttm_net_profit_status', '未装配')})"
            )
        cagr = g.get('cagr_3y_net_profit')
        cagr_s = f"3年CAGR {cagr * 100:.1f}%" if cagr is not None else f"CAGR:{g.get('cagr_3y_reason')}"
        label = f"TTM归母[{g.get('ttm_net_profit_status')}]/{cagr_s}"
        return ModuleResult(label, detail=g)


class FinancialProfitabilityModule(AnalysisModule):
    name: ClassVar[str] = '财报盈利能力分析'
    name_en: ClassVar[str] = 'financial_profitability'
    description: ClassVar[str] = '毛利率（区分金融模板不适用）、净利率、研发强度及负权益保护后的简化 TTM-ROE'
    required_columns: ClassVar[List[str]] = []
    max_lookback: ClassVar[int] = 1
    hit_rule: ClassVar[str] = 'reason'

    def analyze(self, df: pd.DataFrame, ctx: ChainContext) -> ModuleResult:
        p = _get_cap(ctx, 'profitability')
        if not p:
            return ModuleResult.insufficient('盈利能力数据未装配')
        parts = []
        if p.get('gross_margin_applicable') and p.get('gross_margin') is not None:
            parts.append(f"毛利率{p['gross_margin'] * 100:.1f}%")
        elif not p.get('gross_margin_applicable'):
            parts.append('金融模板不适用毛利率')
        if p.get('net_margin') is not None:
            parts.append(f"净利率{p['net_margin'] * 100:.1f}%")
        if p.get('roe_simple_ttm') is not None:
            parts.append(f"TTM-ROE {p['roe_simple_ttm'] * 100:.1f}%")
        elif p.get('roe_simple_ttm_status') == 'NEGATIVE_EQUITY':
            parts.append('负净资产不计ROE')
        if not parts:
            return ModuleResult.insufficient('盈利核心输入缺失')
        return ModuleResult('/'.join(parts), detail=p)


class FinancialCashflowModule(AnalysisModule):
    name: ClassVar[str] = '财报现金流质量分析'
    name_en: ClassVar[str] = 'financial_cashflow'
    description: ClassVar[str] = '经营现金流净额、收现比、净现比、资本开支与资本开支后自由现金流'
    required_columns: ClassVar[List[str]] = []
    max_lookback: ClassVar[int] = 1
    hit_rule: ClassVar[str] = 'reason'

    def analyze(self, df: pd.DataFrame, ctx: ChainContext) -> ModuleResult:
        c = _get_cap(ctx, 'cash_quality')
        if not c or c.get('cfo_net') is None:
            return ModuleResult.insufficient('现金流数据不足')
        parts = []
        if c.get('sales_cash_ratio') is not None:
            parts.append(f"收现比{c['sales_cash_ratio']:.2f}")
        if c.get('cfo_to_net_profit') is not None:
            parts.append(f"净现比{c['cfo_to_net_profit']:.2f}")
        if c.get('fcf_after_capex') is not None:
            parts.append('FCF可算')
        return ModuleResult('/'.join(parts) if parts else 'CFO已取', detail=c)


class FinancialSolvencyModule(AnalysisModule):
    name: ClassVar[str] = '财报偿债压力分析'
    name_en: ClassVar[str] = 'financial_solvency'
    description: ClassVar[str] = '资产负债率、五态安全全口径有息负债、净债务及受限资金附注就绪状态'
    required_columns: ClassVar[List[str]] = []
    max_lookback: ClassVar[int] = 1
    hit_rule: ClassVar[str] = 'reason'

    def analyze(self, df: pd.DataFrame, ctx: ChainContext) -> ModuleResult:
        s = _get_cap(ctx, 'solvency')
        if not s or s.get('debt_to_asset_ratio') is None:
            return ModuleResult.insufficient('偿债数据不足')
        parts = [f"负债率{s['debt_to_asset_ratio'] * 100:.1f}%"]
        parts.append(f"有息债:{s.get('interest_bearing_debt_status')}")
        parts.append(f"受限资金:{s.get('restricted_cash_note_status')}")
        return ModuleResult('/'.join(parts), detail=s)


class FinancialTurnoverModule(AnalysisModule):
    name: ClassVar[str] = '财报营运周转分析'
    name_en: ClassVar[str] = 'financial_turnover'
    description: ClassVar[str] = '跨准则广义应收周转天数、存货周转天数与广义预收/合同负债（金融业免算）'
    required_columns: ClassVar[List[str]] = []
    max_lookback: ClassVar[int] = 1
    hit_rule: ClassVar[str] = 'reason'

    def analyze(self, df: pd.DataFrame, ctx: ChainContext) -> ModuleResult:
        w = _get_cap(ctx, 'working_capital')
        if not w:
            return ModuleResult.insufficient('营运周转数据未装配')
        if not w.get('applicable'):
            return ModuleResult('金融模板不适用工业周转', detail=w)
        parts = []
        if w.get('ar_turnover_days') is not None:
            parts.append(f"应收{w['ar_turnover_days']:.0f}天")
        if w.get('inventory_turnover_days') is not None:
            parts.append(f"存货{w['inventory_turnover_days']:.0f}天")
        if not parts:
            return ModuleResult.insufficient('周转核心输入不足')
        return ModuleResult('/'.join(parts), detail=w)


class FinancialValuationModule(AnalysisModule):
    name: ClassVar[str] = '财报估值回报分析'
    name_en: ClassVar[str] = 'financial_valuation'
    description: ClassVar[str] = '时点对齐 PE-TTM、扣非 PE-TTM 及五态严格扣除其他权益工具后的普通股 PB'
    required_columns: ClassVar[List[str]] = []
    max_lookback: ClassVar[int] = 1
    hit_rule: ClassVar[str] = 'reason'

    def analyze(self, df: pd.DataFrame, ctx: ChainContext) -> ModuleResult:
        v = _get_cap(ctx, 'valuation_return')
        if not v:
            return ModuleResult.insufficient('财报估值数据未装配')
        parts = []
        if v.get('pe_ttm') is not None:
            parts.append(f"PE {v['pe_ttm']:.1f}x[{v.get('pe_ttm_status')}]")
        else:
            parts.append(f"PE不可算({v.get('pe_ttm_status')})")
        if v.get('pb_common') is not None:
            parts.append(f"普通股PB {v['pb_common']:.2f}x")
        else:
            parts.append(f"普通股PB不可算({v.get('pb_status')})")
        return ModuleResult('/'.join(parts), detail=v)


class FinancialRiskModule(AnalysisModule):
    name: ClassVar[str] = '财报财务风险排雷'
    name_en: ClassVar[str] = 'financial_risk'
    description: ClassVar[str] = '商誉占净资产比、非标审计意见及未覆盖附注诚实标未知（绝不将缺失推导为安全）'
    required_columns: ClassVar[List[str]] = []
    max_lookback: ClassVar[int] = 1
    hit_rule: ClassVar[str] = 'reason'

    def analyze(self, df: pd.DataFrame, ctx: ChainContext) -> ModuleResult:
        r = _get_cap(ctx, 'risk')
        if not r:
            return ModuleResult.insufficient('风险数据未装配')
        flags = []
        if r.get('is_non_standard_audit') is True:
            flags.append(f"非标审计({r.get('audit_opinion')})")
        gw = r.get('goodwill_to_equity')
        if gw is not None and gw > 0.2:
            flags.append(f"商誉占比{gw * 100:.1f}%")
        flags.append(f"或有事项:{r.get('governance_contingent_note_status')}")
        return ModuleResult('/'.join(flags), detail=r)


class FinancialSegmentModule(AnalysisModule):
    name: ClassVar[str] = '财报主营业务结构分析'
    name_en: ClassVar[str] = 'financial_segment'
    description: ClassVar[str] = '按产品/行业/地区三轴隔离展示主营收入结构与毛利贡献（季报免披露显式标注）'
    required_columns: ClassVar[List[str]] = []
    max_lookback: ClassVar[int] = 1
    hit_rule: ClassVar[str] = 'reason'

    def analyze(self, df: pd.DataFrame, ctx: ChainContext) -> ModuleResult:
        seg = _get_cap(ctx, 'segment')
        if not seg:
            return ModuleResult.insufficient('主营分部未装配')
        if seg.get('status') != 'AVAILABLE':
            return ModuleResult.insufficient(f"分部:{seg.get('status')}")
        axes = seg.get('axes') or {}
        summary = ','.join(f"{ax}({len(items)}项)" for ax, items in sorted(axes.items()))
        return ModuleResult(f'分部可用:{summary}', detail=seg)
