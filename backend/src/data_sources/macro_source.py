"""宏观指标数据源（第三阶段-1；东财 datacenter + 金十数据中心，直连 HTTP 采集）。

不依赖 akshare 库——接口事实经 2026-10-23 curl/requests 实测锁定（本文件即
接口文档；如上游变更，先实测再改，禁照抄记忆）。

已接入指标族（config review_sync.macro.indicators 控制）：
- ``LPR_*``：贷款市场报价利率（东财 RPTA_WEB_RATE；LPR1Y/LPR5Y）
- ``SHIBOR_*``：银行间同业拆放（金十 CDN il_1.json；8 档期限定价）
- ``PMI_*``：制造业/非制造业 PMI（东财 RPT_ECONOMY_PMI；MAKE_INDEX/NMAKE_INDEX）
- ``M1_YOY``：货币同比（东财 RPT_ECONOMY_CURRENCY_SUPPLY 的 CURRENCY_SAME）
- ``M2_YOY``：M2 同比（金十 reports/list_v2 attr_id=59——东财该报表无 M2 列；
  金十免费 tier 滞后约一年，报告层按发布日如实展示）
- ``SOCIAL_FINANCING``：社融新增人民币贷款（东财 RPT_ECONOMY_RMB_LOAN）
- ``CPI_YOY``：居民消费价格同比（东财 RPT_ECONOMY_CPI；NATIONAL_SAME=全国当月
  同比，实测更新至 2026-09）
- ``PPI_YOY``：工业品价格同比（金十 reports/list_v2 attr_id=60——东财无发布同比
  报表，其 RPT_ECONOMY_PPI 为定基指数不可直接用；金十免费 tier 数据滞后约一年，
  报告层按发布日如实展示，禁当最新值解读）

**已知缺口（如实记录）**：中债国债收益率曲线（chinabond yield 站有 JS 反爬，
GET/POST 均返回挑战页；新浪债券接口已下线）——本版不采，指标表留待后续
可访问时按 config 增补（indicator 注册表模式，加一行即可）。

口径注记：
- 东财 datacenter 返回 ``result.data``（分页）；金十 CDN 返回 ``values``
  按日期聚合；金十 reports/list_v2 返回 ``data.values``（[日期,今值,预测,前值]）；
- 宏观指标是**低频发布**（日/月频），采集器逐指标拉全量后按发布日过滤，
  不做逐日轮询（禁把月频指标当日频拉——浪费且无意义）；
- 发布日为指标自身日期列（非采集日），upsert 按 (trade_date, indicator_code)
  幂等；失败按两态契约分流（确实没有数据 = no_data；接口异常 = error）。

安全红线（同全部外网源）：串行限速、正常 UA/Referer、不破解任何技术措施、
风控识别即退避冷却、仅自用不分发。
"""

from __future__ import annotations

import calendar
import json
import logging
import time
from typing import Any, Dict, List, Optional

from .http_collector_base import HttpCollectorBase

logger = logging.getLogger(__name__)

EM_DATACENTER_URL = 'https://datacenter-web.eastmoney.com/api/data/v1/get'
JIN10_CDN_SHIBOR = 'https://cdn.jin10.com/data_center/reports/il_1.json'
CHINAMONEY_SHIBOR_URL = 'https://www.chinamoney.com.cn/r/cms/www/chinamoney/data/shibor/shibor.json'
JIN10_REPORTS_URL = 'https://datacenter-api.jin10.com/reports/list_v2'
# T-07：国家统计局公开月度 JSON API（hgyd），替代滞后 15 个月的金十免费 tier（M2_YOY / PPI_YOY）
NBS_EASYQUERY_URL = 'https://data.stats.gov.cn/easyquery.htm'
#: 国家统计局指标映射：code -> (zb_code, 变换方式: raw=直接同比 / minus100=上年同月=100 减 100)
NBS_INDICATORS: Dict[str, tuple] = {
    'M2_YOY': ('A0D0102', 'raw'),
    'PPI_YOY': ('A01080101', 'minus100'),
}
#: 东财 LPR 报表 token（页面公开 token，实测 2026-10-23 可用）
_EM_TOKEN = '894050c76af8597a853f5b408b759f5d'
#: 金十 reports/list_v2 必需头（实测）
_JIN10_HEADERS = {
    'x-app-id': 'rU6QIu7JHe2gOUeR',
    'x-csrf-token': 'x-csrf-token',
    'x-version': '1.0.0',
}

#: 金十 attr_id 注册表（PPI/M2 年率；CPI 已切东财更新源）
#: 注：金十免费 tier 数据滞后约一年（实测 2026-10 仅到 2025-08/09），
#: 东财无发布同比报表（RPT_ECONOMY_PPI 为定基指数；货币供应报表无 M2 列）
JIN10_ATTR: Dict[str, int] = {'PPI_YOY': 60, 'M2_YOY': 59}

#: 指标元数据注册表（code → (中文名, 单位, 发布频率)）
INDICATOR_META: Dict[str, tuple] = {
    'LPR_1Y': ('LPR 1年期', '%', '月'),
    'LPR_5Y': ('LPR 5年期', '%', '月'),
    'SHIBOR_ON': ('SHIBOR 隔夜', '%', '日'),
    'SHIBOR_1W': ('SHIBOR 1周', '%', '日'),
    'SHIBOR_2W': ('SHIBOR 2周', '%', '日'),
    'SHIBOR_1M': ('SHIBOR 1月', '%', '日'),
    'SHIBOR_3M': ('SHIBOR 3月', '%', '日'),
    'SHIBOR_6M': ('SHIBOR 6月', '%', '日'),
    'SHIBOR_9M': ('SHIBOR 9月', '%', '日'),
    'SHIBOR_1Y': ('SHIBOR 1年', '%', '日'),
    'PMI_MFG': ('制造业PMI', '', '月'),
    'PMI_NONMFG': ('非制造业PMI', '', '月'),
    'M1_YOY': ('M1同比', '%', '月'),
    'M2_YOY': ('M2同比', '%', '月'),
    'SOCIAL_FINANCING': ('社融新增人民币贷款', '亿元', '月'),
    'CPI_YOY': ('CPI同比', '%', '月'),  # 东财源（更新快）
    'PPI_YOY': ('PPI同比', '%', '月'),
}

#: 默认指标集（config review_sync.macro.indicators 可覆盖）
DEFAULT_INDICATORS = list(INDICATOR_META)


class MacroSource(HttpCollectorBase):
    """宏观指标采集（东财 + 金十）。"""

    def __init__(self, config: Dict[str, Any]):
        review = (config or {}).get('review_sync', {}) or {}
        macro_cfg = review.get('macro') or {}
        super().__init__(
            config, source_name='macro',
            interval_seconds=float(macro_cfg.get('interval_seconds', 1.5)),
            referer='https://data.eastmoney.com/')
        # 单次会话多指标共享缓存（LPR 2 档 / PMI 2 档 / SHIBOR 8 档各只发一次 HTTP）
        self._cache: Dict[str, List[Dict[str, Any]]] = {}

    # ---------- 东财 datacenter 通用 ----------

    def _em_fetch(self, report_name: str, *, sort_columns: str = 'REPORT_DATE',
                  sort_types: str = '-1', page_size: int = 500,
                  columns: str = 'ALL', extra_params: Optional[Dict[str, Any]] = None
                  ) -> List[Dict[str, Any]]:
        """东财 datacenter 拉取（单报表）；result.data 为空 → []"""
        params: Dict[str, Any] = {
            'reportName': report_name, 'columns': columns,
            'sortColumns': sort_columns, 'sortTypes': sort_types,
            'token': _EM_TOKEN, 'pageNumber': '1', 'pageSize': str(page_size),
            'source': 'WEB', 'client': 'WEB',
        }
        if extra_params:
            params.update(extra_params)
        try:
            j = self.get_json(EM_DATACENTER_URL, params=params)
        except Exception as e:
            logger.warning('东财 %s 请求失败: %r', report_name, e)
            return []
        result = (j or {}).get('result') if isinstance(j, dict) else None
        if not result or not result.get('data'):
            return []
        return list(result['data'])

    # ---------- 指标族拉取（返回 [{indicator_code, trade_date, value}]） ----------

    def fetch_lpr(self) -> List[Dict[str, Any]]:
        if 'lpr' in self._cache:
            return list(self._cache['lpr'])
        rows = self._em_fetch('RPTA_WEB_RATE', sort_columns='TRADE_DATE')
        out = []
        for r in rows:
            d = str(r.get('TRADE_DATE') or '')[:10].replace('-', '')
            if not d:
                continue
            for code, col in (('LPR_1Y', 'LPR1Y'), ('LPR_5Y', 'LPR5Y')):
                v = _num(r.get(col))
                if v is not None:
                    out.append({'indicator_code': code, 'trade_date': d, 'value': v})
        self._cache['lpr'] = out
        return list(out)

    def fetch_pmi(self) -> List[Dict[str, Any]]:
        if 'pmi' in self._cache:
            return list(self._cache['pmi'])
        rows = self._em_fetch('RPT_ECONOMY_PMI')
        out = []
        for r in rows:
            d = str(r.get('REPORT_DATE') or '')[:10].replace('-', '')
            if not d:
                continue
            for code, col in (('PMI_MFG', 'MAKE_INDEX'), ('PMI_NONMFG', 'NMAKE_INDEX')):
                v = _num(r.get(col))
                if v is not None:
                    out.append({'indicator_code': code, 'trade_date': d, 'value': v})
        self._cache['pmi'] = out
        return list(out)

    def fetch_money_supply(self) -> List[Dict[str, Any]]:
        """东财货币供应（RPT_ECONOMY_CURRENCY_SUPPLY；CURRENCY_SAME=货币 M1 同比）。

        **该报表无 M2 列**（实测字段仅 基础货币/货币/流通中现金及各自同比）——
        M2 同比走金十 attr_id=59（口径正确但免费 tier 滞后约一年）。
        """
        rows = self._em_fetch('RPT_ECONOMY_CURRENCY_SUPPLY')
        out = []
        for r in rows:
            d = str(r.get('REPORT_DATE') or '')[:10].replace('-', '')
            v = _num(r.get('CURRENCY_SAME'))
            if d and v is not None:
                out.append({'indicator_code': 'M1_YOY', 'trade_date': d,
                            'value': v})
        return out

    def fetch_social_financing(self) -> List[Dict[str, Any]]:
        rows = self._em_fetch('RPT_ECONOMY_RMB_LOAN')
        out = []
        for r in rows:
            d = str(r.get('REPORT_DATE') or '')[:10].replace('-', '')
            v = _num(r.get('RMB_LOAN'))
            if d and v is not None:
                out.append({'indicator_code': 'SOCIAL_FINANCING',
                            'trade_date': d, 'value': v})
        return out

    def fetch_chinamoney_shibor(self) -> List[Dict[str, Any]]:
        """中国外汇交易中心官网（chinamoney.com.cn）最新 SHIBOR 官方发布（全 8 档）。

        弥补金十 CDN il_1.json 偶发停更（实测停在 2026-11-13），确保日频 SHIBOR 实时跟进。
        """
        try:
            j = self.get_json(
                CHINAMONEY_SHIBOR_URL,
                headers={'Referer': 'https://www.chinamoney.com.cn/chinese/bkshibor/'})
        except Exception as e:
            logger.warning('中国货币网 SHIBOR 请求失败（将回退金十历史源）: %r', e)
            return []
        if not isinstance(j, dict):
            return []
        show_date = str((j.get('data') or {}).get('showDateCN') or '')[:10].replace('-', '')
        if len(show_date) != 8 or not show_date.isdigit():
            return []
        out: List[Dict[str, Any]] = []
        for rec in j.get('records') or []:
            if not isinstance(rec, dict):
                continue
            term = str(rec.get('termCode') or '').strip().replace('/', '')
            code = f'SHIBOR_{term}'
            if code not in INDICATOR_META:
                continue
            v = _num(rec.get('shibor'))
            if v is not None:
                out.append({'indicator_code': code, 'trade_date': show_date, 'value': v})
        return out

    def fetch_shibor(self, tenor: Optional[str] = None) -> List[Dict[str, Any]]:
        """SHIBOR 全档位：金十 CDN 历史序列 + 中国外汇交易中心官网当日官方值合并去重。

        单次会话缓存合并结果，避免 8 个档位重复发 8 次请求；传 ``tenor`` 时按档位过滤。
        """
        if 'shibor_all' not in self._cache:
            merged: Dict[tuple, Dict[str, Any]] = {}
            try:
                j = self.get_json(JIN10_CDN_SHIBOR,
                                  headers={'Referer': 'https://www.jin10.com/'})
                values = (j or {}).get('values') if isinstance(j, dict) else None
                for date_str, tenors in (values or {}).items():
                    d = str(date_str).replace('-', '')
                    for t, pair in (tenors or {}).items():
                        code = f'SHIBOR_{t.replace("/", "")}'
                        if code not in INDICATOR_META:
                            continue
                        v = _num((pair or [None])[0] if isinstance(pair, list) else pair)
                        if v is not None:
                            merged[(code, d)] = {
                                'indicator_code': code, 'trade_date': d, 'value': v}
            except Exception as e:
                logger.warning('金十 SHIBOR 历史请求失败: %r', e)
            # 官方中国货币网当日最新值覆盖/追加（同日以官方源为准）
            for row in self.fetch_chinamoney_shibor():
                merged[(row['indicator_code'], row['trade_date'])] = row
            self._cache['shibor_all'] = list(merged.values())

        all_rows = self._cache['shibor_all']
        if not tenor:
            return list(all_rows)
        want = f'SHIBOR_{tenor}'
        return [r for r in all_rows if r['indicator_code'] == want]

    def fetch_cpi(self) -> List[Dict[str, Any]]:
        """东财 CPI（RPT_ECONOMY_CPI；NATIONAL_SAME=全国当月同比，全量历史）"""
        rows = self._em_fetch('RPT_ECONOMY_CPI')
        out = []
        for r in rows:
            d = str(r.get('REPORT_DATE') or '')[:10].replace('-', '')
            v = _num(r.get('NATIONAL_SAME'))
            if d and v is not None:
                out.append({'indicator_code': 'CPI_YOY', 'trade_date': d,
                            'value': v})
        return out

    def fetch_jin10_indicator(self, code: str) -> List[Dict[str, Any]]:
        """金十 reports/list_v2（PPI/M2 年率；values: [[日期,今值,预测,前值]]）"""
        attr_id = JIN10_ATTR.get(code)
        if attr_id is None:
            return []
        out: List[Dict[str, Any]] = []
        max_date = ''
        # 金十 cursor 分页：max_date = 上一页最早日期 - 1 天，直到空页
        for _ in range(50):
            try:
                j = self.get_json(JIN10_REPORTS_URL,
                                  params={'max_date': max_date, 'category': 'ec',
                                          'attr_id': str(attr_id),
                                          '_': str(_now_ms())},
                                  headers=dict(_JIN10_HEADERS,
                                               Referer='https://datacenter.jin10.com/'))
            except Exception as e:
                logger.warning('金十 %s 分页请求失败: %r', code, e)
                break
            data = (j or {}).get('data') if isinstance(j, dict) else None
            rows = (data or {}).get('values') if data else None
            if not rows:
                break
            for row in rows:
                if not row or len(row) < 2:
                    continue
                d = str(row[0])[:10].replace('-', '')
                v = _num(row[1])
                if d and v is not None:
                    out.append({'indicator_code': code, 'trade_date': d,
                                'value': v})
            # 下一页 cursor：本页最早日期退一日
            dates = sorted(str(r[0])[:10] for r in rows if r and r[0])
            if not dates:
                break
            from datetime import datetime as _dt, timedelta as _td
            try:
                nxt = (_dt.strptime(dates[0], '%Y-%m-%d') - _td(days=1)
                       ).strftime('%Y-%m-%d')
            except ValueError:
                break
            if nxt == max_date:
                break
            max_date = nxt
        return out

    # ---------- 国家统计局 hgyd 公开接口（T-07：M2_YOY / PPI_YOY 主源） ----------

    def fetch_nbs_indicator(self, code: str, last_n: int = 36) -> List[Dict[str, Any]]:
        """国家统计局月度数据库（data.stats.gov.cn/easyquery.htm, dbcode=hgyd）。

        M2_YOY (A0D0102)：货币和准货币(M2)供应量同比增长(%)；
        PPI_YOY (A01080101)：工业生产者出厂价格指数(上年同月=100) 减 100 得同比(%)。
        请求失败或解析为空返回 []（调用方自动降级回金十源）。
        """
        meta = NBS_INDICATORS.get(code)
        if not meta:
            return []
        zb_code, transform = meta
        params = {
            'm': 'QueryData',
            'dbcode': 'hgyd',
            'rowcode': 'zb',
            'colcode': 'sj',
            'wds': '[]',
            'dfwds': json.dumps([
                {'wdcode': 'zb', 'valuecode': zb_code},
                {'wdcode': 'sj', 'valuecode': f'LAST{int(last_n)}'},
            ], separators=(',', ':')),
            'k1': str(_now_ms()),
        }
        try:
            j = self.get_json(
                NBS_EASYQUERY_URL,
                params=params,
                headers={'Referer': 'https://data.stats.gov.cn/easyquery.htm?cn=A01'},
            )
        except Exception as e:
            logger.warning('国家统计局 %s(%s) 请求失败（将回退金十源）: %r', code, zb_code, e)
            return []
        return self.parse_nbs_response(j, code, transform=transform)

    @staticmethod
    def parse_nbs_response(payload: Any, code: str,
                           transform: str = 'raw') -> List[Dict[str, Any]]:
        """解析国家统计局 easyquery JSON → [{indicator_code, trade_date, value, source}]。"""
        if not isinstance(payload, dict):
            return []
        rd = payload.get('returndata') or {}
        nodes = rd.get('datanodes') or []
        out: List[Dict[str, Any]] = []
        for node in nodes:
            if not isinstance(node, dict):
                continue
            data_obj = node.get('data') or {}
            if not data_obj.get('hasdata'):
                continue
            val = _num(data_obj.get('data'))
            if val is None:
                continue
            sj = None
            for wd in node.get('wds') or []:
                if isinstance(wd, dict) and wd.get('wdcode') == 'sj':
                    sj = str(wd.get('valuecode') or '').strip()
                    break
            if not sj or len(sj) != 6 or not sj.isdigit():
                continue
            year, month = int(sj[:4]), int(sj[4:6])
            if not (1 <= month <= 12):
                continue
            last_day = calendar.monthrange(year, month)[1]
            trade_date = f'{year:04d}{month:02d}{last_day:02d}'
            if transform == 'minus100':
                val = round(val - 100.0, 2)
            else:
                val = round(val, 4)
            out.append({
                'indicator_code': code,
                'trade_date': trade_date,
                'value': val,
                'source': 'nbs_hgyd',
            })
        out.sort(key=lambda r: r['trade_date'])
        return out

    # ---------- 汇总入口 ----------

    def fetch_indicator(self, code: str) -> List[Dict[str, Any]]:
        """单指标全量历史（管理器的拉取单元；失败/无数据 → []，两态由上层判定）"""
        if code.startswith('LPR_'):
            return self.fetch_lpr()
        if code.startswith('SHIBOR_'):
            return self.fetch_shibor(tenor=code[len('SHIBOR_'):])
        if code in ('PMI_MFG', 'PMI_NONMFG'):
            return self.fetch_pmi()
        if code == 'M1_YOY':
            return self.fetch_money_supply()
        if code in NBS_INDICATORS:
            rows = self.fetch_nbs_indicator(code)
            if rows:
                return rows
            logger.warning('国家统计局 %s 无返回，降级回金十源（注意免费 tier 可能滞后）', code)
            return self.fetch_jin10_indicator(code)
        if code == 'SOCIAL_FINANCING':
            return self.fetch_social_financing()
        if code == 'CPI_YOY':
            return self.fetch_cpi()
        if code in JIN10_ATTR:
            return self.fetch_jin10_indicator(code)
        logger.warning('未知指标 code: %s', code)
        return []


def _num(value: Any) -> Optional[float]:
    """数值清洗：'1.2612' → 1.2612；None/'--'/'' → None；禁字符串硬转。"""
    if value is None:
        return None
    if isinstance(value, (int, float)):
        return float(value)
    s = str(value).replace(',', '').strip()
    if s in ('', '--', '-', 'None', 'nan'):
        return None
    try:
        return float(s)
    except ValueError:
        return None


def _now_ms() -> int:
    return int(time.time() * 1000)
