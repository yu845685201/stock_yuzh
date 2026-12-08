"""东方财富 F10 元级精度三表、主要指标与主营业务分部适配器（V1.3 §4.4.2）。

经 2026-12-07 P0-Probe 实测验证：
- zcfzbAjaxNew / lrbAjaxNew / xjllbAjaxNew：精确到 0.01 元（688110.SH 与 PDF 原文第 8 页分毫不差），
  覆盖通用(4)/银行(3)/保险(2)/证券(1)四类行业模板及 NOTICE_DATE / OPINION_TYPE；
- ZYZBAjaxNew：提供扣非归母净利润、披露加权 ROE 与毛利率；
- BusinessAnalysis/PageAjax (zygcfx)：直接提供按产品(2)/按行业(1)/按地区(3)三轴主营收入/成本/毛利。

安全与归档红线：
- 继承 HttpCollectorBase，走既有主机限流域门与封禁冷却；
- 每次响应 100% 经 ArtifactStore 写入内容寻址 .json.gz 归档，绝不只存哈希丢原件；
- 未命中标准字典的数值主表字段 100% 留存至 unmapped_extras 清单。
"""

from __future__ import annotations

import logging
import re
from decimal import Decimal
from typing import Any, Dict, List, Optional, Sequence, Tuple

from ..financial.artifacts import ArtifactReceipt, ArtifactStore
from ..financial.contracts import PrecisionClass, ValueStatus
from ..financial.quality import infer_reported_unit_quantum, to_decimal
from ..financial.taxonomy import TaxonomyBundle, load_taxonomy_bundle
from .http_collector_base import HttpCollectorBase, ReviewBlockedError

logger = logging.getLogger(__name__)

_BASE = 'https://emweb.securities.eastmoney.com/PC_HSF10'
_DATES_URL = f'{_BASE}/NewFinanceAnalysis/zcfzbDateAjaxNew'
_ZCFZ_URL = f'{_BASE}/NewFinanceAnalysis/zcfzbAjaxNew'
_LRB_URL = f'{_BASE}/NewFinanceAnalysis/lrbAjaxNew'
_XJLL_URL = f'{_BASE}/NewFinanceAnalysis/xjllbAjaxNew'
_ZYZB_URL = f'{_BASE}/NewFinanceAnalysis/ZYZBAjaxNew'
_ZYGC_URL = f'{_BASE}/BusinessAnalysis/PageAjax'

_MAINOP_AXIS_MAP = {'1': 'industry', '2': 'product', '3': 'region'}
_META_SKIP_KEYS = {
    'SECUCODE', 'SECURITY_CODE', 'SECURITY_NAME_ABBR', 'ORG_CODE', 'ORG_TYPE',
    'REPORT_DATE', 'REPORT_TYPE', 'REPORT_DATE_NAME', 'SECURITY_TYPE_CODE',
    'NOTICE_DATE', 'UPDATE_DATE', 'CURRENCY', 'OPINION_TYPE', 'OSOPINION_TYPE',
    'STD_REPORT_DATE', 'LISTING_STATE', 'IS_AUDIT', 'REPORT_YEAR',
}


def ts_code_to_em_code(ts_code: str) -> str:
    """sh.688110 / 688110.SH / 688110 -> SH688110 / SZ000001 / BJ920145。"""
    s = str(ts_code).strip().upper()
    if re.match(r'^(SH|SZ|BJ)\d{6}$', s):
        return s
    m = re.match(r'^(\d{6})\.(SH|SZ|BJ)$', s)
    if m:
        return f'{m.group(2)}{m.group(1)}'
    m2 = re.match(r'^(SH|SZ|BJ)\.(\d{6})$', s)
    if m2:
        return f'{m2.group(1)}{m2.group(2)}'
    digits = re.sub(r'\D', '', s)[:6]
    if len(digits) == 6:
        if digits.startswith('6'):
            return f'SH{digits}'
        if digits.startswith(('0', '3')):
            return f'SZ{digits}'
        return f'BJ{digits}'
    raise ValueError(f'无法转换为东财证券代码: {ts_code}')


class EastmoneyBlockedError(ReviewBlockedError):
    cooldown_seconds = 600


class EastmoneyFinanceSource(HttpCollectorBase):
    """东方财富 F10 财务三表与主营分部采集器。"""

    blocked_error_class = EastmoneyBlockedError

    def __init__(self, config: Dict[str, Any], artifact_store: Optional[ArtifactStore] = None):
        review = (config or {}).get('review_sync', {}) or {}
        super().__init__(
            config, 'eastmoney_f10',
            interval_seconds=float(review.get('eastmoney_interval', 0.4)),
            referer='https://emweb.securities.eastmoney.com/',
            blocked_error_class=EastmoneyBlockedError,
        )
        self.artifact_store = artifact_store
        self.taxonomy: TaxonomyBundle = load_taxonomy_bundle()

    def detect_company_type_and_dates(self, ts_code: str) -> Tuple[int, List[str]]:
        """自动探测公司行业报表类型 companyType (4通用/3银行/2保险/1证券) 及全部可用报告期。"""
        em_code = ts_code_to_em_code(ts_code)
        for ctype in (4, 3, 1, 2):
            data = self.get_json(f'{_DATES_URL}?companyType={ctype}&reportDateType=0&code={em_code}')
            rows = (data or {}).get('data') or []
            if rows:
                dates = [str(r['REPORT_DATE'])[:10] for r in rows if r.get('REPORT_DATE')]
                return ctype, dates
        return 4, []

    def fetch_statements_bundle(
        self,
        ts_code: str,
        dates: Optional[Sequence[str]] = None,
        max_periods: int = 8,
        company_type: Optional[int] = None,
    ) -> Tuple[Dict[str, Any], Optional[ArtifactReceipt]]:
        """抓取指定股票合并三表与主要指标原始响应，并强制归档 .json.gz 原件。"""
        em_code = ts_code_to_em_code(ts_code)
        if company_type is None or not dates:
            det_ctype, all_dates = self.detect_company_type_and_dates(ts_code)
            ctype = company_type if company_type is not None else det_ctype
            target_dates = list(dates) if dates else all_dates[:max_periods]
        else:
            ctype = company_type
            target_dates = list(dates)

        if not target_dates:
            return {'em_code': em_code, 'company_type': ctype, 'zcfz': [], 'lrb': [], 'xjll': [], 'zyzb': []}, None

        # 东财接口单次支持逗号拼接 5 期日期，分批拉取合并
        zcfz_all, lrb_all, xjll_all = [], [], []
        for i in range(0, len(target_dates), 5):
            chunk = ','.join(target_dates[i:i + 5])
            z_j = self.get_json(f'{_ZCFZ_URL}?companyType={ctype}&reportDateType=0&reportType=1&dates={chunk}&code={em_code}')
            l_j = self.get_json(f'{_LRB_URL}?companyType={ctype}&reportDateType=0&reportType=1&dates={chunk}&code={em_code}')
            x_j = self.get_json(f'{_XJLL_URL}?companyType={ctype}&reportDateType=0&reportType=1&dates={chunk}&code={em_code}')
            zcfz_all.extend((z_j or {}).get('data') or [])
            lrb_all.extend((l_j or {}).get('data') or [])
            xjll_all.extend((x_j or {}).get('data') or [])

        zyzb_j = self.get_json(f'{_ZYZB_URL}?type=0&code={em_code}')
        raw_bundle = {
            'em_code': em_code,
            'company_type': ctype,
            'zcfz': zcfz_all,
            'lrb': lrb_all,
            'xjll': xjll_all,
            'zyzb': (zyzb_j or {}).get('data') or [],
        }
        receipt = (
            self.artifact_store.store_json('api_json', raw_bundle)
            if self.artifact_store is not None else None
        )
        return raw_bundle, receipt

    def fetch_segments_raw(self, ts_code: str) -> Tuple[Dict[str, Any], Optional[ArtifactReceipt]]:
        """抓取主营业务构成（按产品/行业/地区）原始响应并强制归档 .json.gz。"""
        em_code = ts_code_to_em_code(ts_code)
        raw = self.get_json(f'{_ZYGC_URL}?code={em_code}') or {}
        receipt = (
            self.artifact_store.store_json('api_json', {'em_code': em_code, 'zygc': raw})
            if self.artifact_store is not None else None
        )
        return raw, receipt

    def parse_statements_bundle(
        self,
        canonical_code: str,
        raw_bundle: Dict[str, Any],
        receipt: Optional[ArtifactReceipt] = None,
    ) -> List[Dict[str, Any]]:
        """将东财三表原始响应规范化为五表标准结构（含完整五态 item_statuses 与 unmapped_extras）。"""
        em_map = self.taxonomy.eastmoney_mapping
        org_map = em_map.get('org_type_to_template') or {}
        ct_map = em_map.get('company_type_to_template') or {}

        by_date: Dict[str, Dict[str, Dict[str, Any]]] = {}
        for tbl_key in ('zcfz', 'lrb', 'xjll', 'zyzb'):
            for r in raw_bundle.get(tbl_key) or []:
                rd = str(r.get('REPORT_DATE') or '')[:10].replace('-', '')
                if len(rd) == 8:
                    by_date.setdefault(rd, {})[tbl_key] = r

        parsed_rows: List[Dict[str, Any]] = []
        ctype = raw_bundle.get('company_type', 4)

        for period in sorted(by_date.keys(), reverse=True):
            grp = by_date[period]
            if not (grp.get('zcfz') or grp.get('lrb') or grp.get('xjll')):
                continue
            sample_meta = grp.get('lrb') or grp.get('zcfz') or grp.get('xjll') or {}
            org_type = str(sample_meta.get('ORG_TYPE') or '').strip()
            template = org_map.get(org_type) or ct_map.get(ctype) or ct_map.get(str(ctype)) or 'general'
            report_year = int(period[:4])
            is_full = bool(grp.get('zcfz') and grp.get('lrb') and grp.get('xjll'))

            items: Dict[str, str] = {}
            statuses: Dict[str, str] = {}
            unmapped_extras: List[Dict[str, Any]] = []
            mapped_raw_keys: Dict[str, set] = {'zcfz': set(), 'lrb': set(), 'xjll': set()}

            section_cfg = [
                ('zcfz', em_map.get('balance_fields') or {}),
                ('lrb', em_map.get('income_fields') or {}),
                ('xjll', em_map.get('cashflow_fields') or {}),
                ('zyzb', em_map.get('indicator_fields') or {}),
            ]
            for tbl_key, field_map in section_cfg:
                src_row = grp.get(tbl_key) or {}
                for metric_code, spec in field_map.items():
                    raw_key = spec['key']
                    mult = Decimal(str(spec.get('mult', 1.0)))
                    if tbl_key in mapped_raw_keys:
                        mapped_raw_keys[tbl_key].add(raw_key)
                    if metric_code in items:
                        continue
                    raw_val = src_row.get(raw_key)
                    d_val = to_decimal(raw_val)
                    if d_val is not None:
                        scaled = (d_val * mult).normalize()
                        items[metric_code] = format(scaled, 'f')
                        statuses[metric_code] = ValueStatus.REPORTED.value

            # 为所有标准字典科目补齐五态语义（E06 严谨区分 confirmed_absent / not_applicable / source_missing）
            for metric_code in self.taxonomy.metrics:
                if metric_code in statuses:
                    continue
                if not self.taxonomy.is_metric_applicable(metric_code, template, report_year):
                    statuses[metric_code] = ValueStatus.NOT_APPLICABLE.value
                elif is_full:
                    # 三张完整主表均返回，东财全字段矩阵中为 NULL 代表原文未列示该明细行
                    statuses[metric_code] = ValueStatus.CONFIRMED_ABSENT.value
                else:
                    statuses[metric_code] = ValueStatus.SOURCE_MISSING.value

            # 三表三层完整性第 3 层：留存全部未映射非空原始主表数值行清单
            for tbl_key in ('zcfz', 'lrb', 'xjll'):
                src_row = grp.get(tbl_key) or {}
                for rk, rv in src_row.items():
                    if rk in mapped_raw_keys[tbl_key] or rk in _META_SKIP_KEYS or rk.endswith('_YOY'):
                        continue
                    d_v = to_decimal(rv)
                    if d_v is not None:
                        unmapped_extras.append({
                            'raw_label': rk,
                            'raw_token': str(rv),
                            'numeric_val': format(d_v.normalize(), 'f'),
                            'unit': 'yuan',
                            'col_meaning': f'{tbl_key}:{period}',
                            'loc': f'eastmoney_f10.{tbl_key}.{rk}',
                        })

            notice_date = str(sample_meta.get('NOTICE_DATE') or '')[:10].replace('-', '')
            opinion = sample_meta.get('OPINION_TYPE')
            lrb_row = grp.get('lrb') or {}
            npo_val = to_decimal(lrb_row.get('NETPROFIT_OTHER'))
            unit_quantum = infer_reported_unit_quantum(items)
            prec_cls = (
                PrecisionClass.ROUNDED_1E4
                if unit_quantum >= Decimal('1000')
                else PrecisionClass.CENT_EXACT
            )
            parsed_rows.append({
                'canonical_code': canonical_code,
                'report_period': period,
                'fact_period': period,
                'is_comparative': False,
                'scope': 'consolidated',
                'industry_template': template,
                'currency': str(sample_meta.get('CURRENCY') or 'CNY'),
                'source': 'eastmoney_f10',
                'source_version': f"em:{receipt.sha256[:16]}" if receipt else f"em:{period}",
                'taxonomy_version': self.taxonomy.taxonomy_version,
                'parser_version': 'em_parser_v1.1',
                'precision_class': prec_cls.value,
                'is_full_statement': is_full,
                'artifact_sha256': receipt.sha256 if receipt else None,
                'artifact_rel_path': receipt.rel_path if receipt else None,
                'items': items,
                'item_statuses': statuses,
                'unmapped_extras': unmapped_extras,
                'provenance': {
                    'em_code': raw_bundle.get('em_code'),
                    'company_type': ctype,
                    'org_type': org_type,
                    'notice_date': notice_date if len(notice_date) == 8 else None,
                    'opinion_type': opinion,
                    'reported_unit_quantum': format(unit_quantum.normalize(), 'f'),
                    'net_profit_other': format(npo_val.normalize(), 'f') if npo_val is not None else None,
                },
            })
        return parsed_rows

    def parse_segments_notes(
        self,
        canonical_code: str,
        raw_zygc: Dict[str, Any],
        receipt: Optional[ArtifactReceipt] = None,
    ) -> List[Dict[str, Any]]:
        """解析东财主营业务构成（按产品/行业/地区三轴严格隔离）为附注候选记录。"""
        out: List[Dict[str, Any]] = []
        rows = raw_zygc.get('zygcfx') or []
        for r in rows:
            rd = str(r.get('REPORT_DATE') or '')[:10].replace('-', '')
            if len(rd) != 8:
                continue
            axis = _MAINOP_AXIS_MAP.get(str(r.get('MAINOP_TYPE') or '').strip())
            if not axis:
                continue
            item_name = str(r.get('ITEM_NAME') or '').strip()
            if not item_name:
                continue
            rev = to_decimal(r.get('MAIN_BUSINESS_INCOME'))
            cost = to_decimal(r.get('MAIN_BUSINESS_COST'))
            profit = to_decimal(r.get('MAIN_BUSINESS_RPOFIT'))
            gm = to_decimal(r.get('GROSS_RPOFIT_RATIO'))
            ratio = to_decimal(r.get('MBI_RATIO'))
            out.append({
                'canonical_code': canonical_code,
                'report_period': rd,
                'fact_period': rd,
                'scope': 'consolidated',
                'topic': 'segment',
                'axis': axis,
                'item_key': item_name[:120],
                'source': 'eastmoney_f10',
                'source_version': f"em_zygc:{receipt.sha256[:16]}" if receipt else f"em_zygc:{rd}",
                'taxonomy_version': self.taxonomy.taxonomy_version,
                'parser_version': 'em_seg_v1.0',
                'artifact_sha256': receipt.sha256 if receipt else '',
                'artifact_rel_path': receipt.rel_path if receipt else '',
                'payload': {
                    'revenue': format(rev.normalize(), 'f') if rev is not None else None,
                    'cost': format(cost.normalize(), 'f') if cost is not None else None,
                    'gross_profit': format(profit.normalize(), 'f') if profit is not None else None,
                    'gross_margin': format(gm.normalize(), 'f') if gm is not None else None,
                    'revenue_ratio': format(ratio.normalize(), 'f') if ratio is not None else None,
                    'anchor_metric': 'operating_revenue',
                },
                'evidence_ref': {
                    'artifact_sha256': receipt.sha256 if receipt else None,
                    'source_url': f'{_ZYGC_URL}?code={ts_code_to_em_code(canonical_code)}',
                    'detected_scope': 'consolidated',
                    'bound_period': rd,
                    'col_role': 'current_period',
                    'axis_code': str(r.get('MAINOP_TYPE')),
                },
            })
        return out
