"""P3 ETF 份额采集（量价资金方案 V1.1 §5.2）：沪深两所官方 API → etf_scale_daily。

- 上交所：query.sse.com.cn/commonQuery.do
  sqlId=COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L&STAT_DATE=YYYY-MM-DD
  （**按日查历史**，实测回溯 2020-01；920 只全量单次拉取）；
- 深交所：szse.cn/api/report/ShowReport/data?CATALOGID=1945&PAGENO=n
  （749 只，**仅当日快照**，历史靠每日增量积累）；
- 份额单位两所一致 = **万份**（已用 159915≈206 亿份 / 510300≈241 亿份 /
  510050≈69 亿份定标验证）；份额日变化 = 申赎方向代理。
"""

from __future__ import annotations

import logging
import re
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

from ..data_sources.http_collector_base import HttpCollectorBase, ReviewBlockedError
from ..database.connection import DatabaseConnection
from ..config.config_manager import ConfigManager
from ..sync.review_common import mark_blocked, write_review_report

logger = logging.getLogger(__name__)

_SSE_URL = 'https://query.sse.com.cn/commonQuery.do'
_SSE_SQL_ID = 'COMMON_SSE_ZQPZ_ETFZL_XXPL_ETFGM_SEARCH_L'
_SZSE_URL = 'https://www.szse.cn/api/report/ShowReport/data'

_SSE_PAGE_PARAMS = {
    'isPagination': 'true',
    'pageHelp.pageSize': '2000',
    'pageHelp.pageNo': '1',
    'pageHelp.beginPage': '1',
    'pageHelp.cacheSize': '1',
    'pageHelp.endPage': '1',
}


def parse_sse_rows(payload: Dict[str, Any], stat_date: str) -> List[Dict[str, Any]]:
    """上交所响应 → etf_scale_daily 行（纯函数；TOT_VOL 万份）"""
    out: List[Dict[str, Any]] = []
    for r in payload.get('result') or []:
        code = str(r.get('SEC_CODE') or '').strip()
        if not code:
            continue
        out.append({
            'trade_date': stat_date.replace('-', ''),
            'exchange': 'sse',
            'fund_code': code,
            'fund_name': (str(r.get('SEC_NAME') or '').strip() or None),
            'etf_type': (str(r.get('ETF_TYPE') or '').strip() or None),
            'shares_wan': _to_f(r.get('TOT_VOL')),
            'source': 'sse_commonquery',
        })
    return out


def parse_szse_rows(rows: List[Dict[str, Any]], stat_date: str) -> List[Dict[str, Any]]:
    """深交所 ShowReport 行 → etf_scale_daily 行（dqgm 万份；HTML 包裹字段剥壳）"""
    out: List[Dict[str, Any]] = []
    for r in rows:
        code_m = re.search(r'>(\d{6})<', str(r.get('sys_key') or ''))
        if not code_m:
            continue
        name_m = re.search(r"name=([^&']+)", str(r.get('kzjcurl') or ''))
        out.append({
            'trade_date': stat_date.replace('-', ''),
            'exchange': 'szse',
            'fund_code': code_m.group(1),
            'fund_name': name_m.group(1) if name_m else None,
            'etf_type': None,
            'shares_wan': _to_f(r.get('dqgm')),
            'source': 'szse_1945',
        })
    return out


def _to_f(v: Any) -> Optional[float]:
    if v is None:
        return None
    t = str(v).strip().replace(',', '')
    try:
        return float(t)
    except ValueError:
        return None


class EtfScaleManager:
    """ETF 份额日度（沪深两所）→ etf_scale_daily"""

    def __init__(self, config_manager: ConfigManager):
        self.config_manager = config_manager
        self.config = config_manager.load_config()
        self.db = DatabaseConnection(config_manager)
        self.db.ensure_review_tables()
        review = self.config.get('review_sync', {}) or {}
        ec = review.get('etf_scale', {}) or {}
        self.backfill_days = int(ec.get('backfill_days', 250))
        self.type_filter = [str(x) for x in (ec.get('stock_type_filter') or [])]
        # v1.2 §4.3：覆盖度基线（可配置；深市快照 781/沪市 941 量级，历史早期日期
        # 绝对阈值由库内先查库判定豁免——不回补远古深市历史）
        self.expected_min_szse_etfs = int(ec.get('expected_min_szse_etfs', 600))
        self.expected_min_sse_etfs = int(ec.get('expected_min_sse_etfs', 700))
        self.sse = HttpCollectorBase(
            self.config, 'sse_etf', interval_seconds=1.0,
            referer='https://www.sse.com.cn/')
        self.szse = HttpCollectorBase(
            self.config, 'szse_etf', interval_seconds=1.0,
            referer='https://www.szse.cn/')

    # ---------- 上交所（STAT_DATE 幂等，可回补历史） ----------

    def fetch_sse(self, stat_date: str) -> List[Dict[str, Any]]:
        params = dict(_SSE_PAGE_PARAMS)
        params['sqlId'] = _SSE_SQL_ID
        params['STAT_DATE'] = f'{stat_date[:4]}-{stat_date[4:6]}-{stat_date[6:]}'
        payload = self.sse.get_json(_SSE_URL, params=params)
        # v1.2 §4.3-2：沪市分页闭合证据（pageHelp.total vs 实际唯一基金数）
        total = 0
        try:
            total = int((payload.get('pageHelp') or {}).get('total') or 0)
        except (TypeError, ValueError):
            total = 0
        rows = parse_sse_rows(payload, stat_date)
        if self.type_filter:
            rows = [r for r in rows if r['etf_type'] in self.type_filter]
        unique_funds = len({r['fund_code'] for r in rows})
        self._last_sse_evidence = {
            'date_verified': bool(rows),            # STAT_DATE 显式参数即日期证据
            'pagination_closed': bool(rows) and (total <= 0 or unique_funds >= total),
            'source_business_date': stat_date,
            'recordcount': total, 'unique_funds': unique_funds,
        }
        return rows

    # ---------- 深交所（当日快照，PAGENO 翻页） ----------

    def fetch_szse(self, stat_date: str) -> List[Dict[str, Any]]:
        """深市快照抓取 + 严格验收证据（技术方案 v1.2 §4.3-1，闭合 F5）。

        - 每一页均提取 metadata.subname 真实报表日；不再预设为请求日——
          提取不到 → date_verified=False（行不落库，绝不冒充请求日）；
        - 跨页日期不一致（翻页期间源端跨零点刷新）→ 立即中止本轮，防两日混装；
        - 分页闭合证明：recordcount vs (唯一基金数 + 拒收行数)，中途空页不闭合。

        返回行列表保持兼容；验收证据在 ``self._last_szse_evidence``。
        """
        all_rows: List[Dict[str, Any]] = []
        page = 1
        resolved_date: Optional[str] = None      # v1.2：不再预设 stat_date！
        cross_page_mismatch = False
        empty_page_midway = False
        recordcount = 0
        pagesize = 10
        raw_seen = 0
        while page <= 100:  # 防失控上限（781 只 / 每页 10 ≈ 79 页）
            payload = self.szse.get_json(
                _SZSE_URL, params={'SHOWTYPE': 'JSON', 'CATALOGID': '1945',
                                   'TABKEY': 'tab1', 'PAGENO': page,
                                   f'random{page}': '0.1'})
            data = payload[0] if isinstance(payload, list) and payload else None
            if not data:
                if page > 1:
                    empty_page_midway = True     # 中途空页：断页，不闭合
                break
            meta = data.get('metadata') or {}
            # v1.2：每一页都提取 subname 真实日期并校验跨页一致（原仅第 1 页）
            m_dt = re.search(r'(\d{4})-(\d{2})-(\d{2})',
                             str(meta.get('subname') or ''))
            if m_dt:
                page_date = f'{m_dt.group(1)}{m_dt.group(2)}{m_dt.group(3)}'
                if resolved_date is None:
                    resolved_date = page_date
                elif page_date != resolved_date:
                    cross_page_mismatch = True   # 翻页期间源端刷新，两日数据混装风险
                    break
            if recordcount == 0:
                recordcount = int(meta.get('recordcount') or 0)
                pagesize = int(meta.get('pagesize') or 10)
            page_rows_raw = data.get('data') or []
            raw_seen += len(page_rows_raw)
            # 行 trade_date 只用源响应真实报表日；提取不到时留空（不落库）
            rows = parse_szse_rows(page_rows_raw, resolved_date or '')
            all_rows.extend(rows)
            fetched = page * pagesize
            if not page_rows_raw or (recordcount and fetched >= recordcount):
                break
            page += 1
        unique_funds = len({r['fund_code'] for r in all_rows})
        invalid_rows = max(0, raw_seen - len(all_rows))
        date_verified = resolved_date is not None
        pagination_closed = bool(
            recordcount > 0 and date_verified
            and not empty_page_midway and not cross_page_mismatch
            and unique_funds + invalid_rows >= recordcount)
        self._last_szse_evidence = {
            'resolved_date': resolved_date,
            'date_verified': date_verified,
            'pagination_closed': pagination_closed,
            'cross_page_mismatch': cross_page_mismatch,
            'empty_page_midway': empty_page_midway,
            'recordcount': recordcount,
            'unique_funds': unique_funds,
            'invalid_rows': invalid_rows,
            'pages': page,
            'source_business_date': resolved_date,
        }
        return all_rows

    def _szse_db_complete(self, target: str) -> tuple:
        """库内深市目标日是否已达完整阈值（v1.2 §4.3-3 历史先查库）。

        Returns:
            (是否完整, 库内唯一基金数)
        """
        try:
            rows = self.db.execute_query(
                "SELECT COUNT(DISTINCT fund_code) AS n FROM etf_scale_daily "
                "WHERE exchange='szse' AND trade_date=%s", (target,))
            n = int(rows[0]['n']) if rows and rows[0].get('n') is not None else 0
        except Exception:
            n = 0
        return (n >= self.expected_min_szse_etfs, n)

    # ---------- 主流程 ----------

    def execute(self, start_date: Optional[str] = None,
                end_date: Optional[str] = None,
                write_report: bool = True,
                exchanges: Optional[List[str]] = None) -> Dict[str, Any]:
        """上交所按区间逐日（STAT_DATE 幂等）；深交所仅抓最新快照（当日/最近交易日）。

        v1.2 §4.3-4 单所隔离：``exchanges=['sse']`` 仅请求沪市且仅输出沪市子项
        证据（sub_counts 不含 szse 键——编排器/待办零触碰深市分区）。
        """
        started = datetime.now()
        wanted = [str(x).lower() for x in (exchanges or ['sse', 'szse'])]
        end = (datetime.strptime(end_date, '%Y%m%d').date() if end_date
               else datetime.now().date())
        if start_date:
            start = datetime.strptime(start_date, '%Y%m%d').date()
        else:
            # P0-3 首跑修正：DatabaseConnection 无 _query，用 execute_query（dict 行）
            rows = self.db.execute_query(
                "SELECT MAX(trade_date) AS max_date FROM etf_scale_daily "
                "WHERE exchange='sse'")
            last = (rows[0]['max_date'] if rows and rows[0]['max_date']
                    else None)
            start = ((datetime.strptime(str(last), '%Y%m%d').date() + timedelta(days=1))
                     if last else end - timedelta(days=self.backfill_days))
        stats: Dict[str, Any] = {
            'start': start.strftime('%Y%m%d'), 'end': end.strftime('%Y%m%d'),
            'sse_days': 0, 'sse_rows': 0, 'szse_rows': 0, 'rows': 0, 'errors': [],
        }
        result: Dict[str, Any] = {'success': True, 'stats': stats, 'errors': stats['errors']}
        try:
            # 上交所逐日回补/增量（限流方案 §1：明确被拒即停止后续请求——
            # 2026-11-19 实测曾逐日吞风控、以 1s 间隔继续打满剩余日期）
            if 'sse' in wanted:
                day = start
                while day <= end:
                    ymd = day.strftime('%Y%m%d')
                    try:
                        rows = self.fetch_sse(ymd)
                        ev = getattr(self, '_last_sse_evidence', {}) or {}
                        # v1.2 §4.3-2：仅当分页闭合证据**显式 False**（total>0 且唯一数
                        # 不足）才拦截——证据缺失时保守放行（保留既有入库语义）
                        if rows and ev.get('pagination_closed') is not False:
                            self.db.upsert_etf_scale(rows)
                            stats['sse_days'] += 1
                            stats['sse_rows'] += len(rows)
                        elif rows:
                            stats['errors'].append(
                                f'sse {ymd}: 分页闭合未过（total={ev.get("recordcount")}, '
                                f'unique={ev.get("unique_funds")}），{len(rows)} 行暂存不落库')
                        stats['sse_status'] = '成功' if stats['sse_rows'] else '待补'
                        stats['sse_date_verified'] = True
                        stats['sse_pagination_closed'] = bool(ev.get('pagination_closed'))
                        stats['sse_source_business_date'] = ymd
                    except ReviewBlockedError as e:
                        mark_blocked(result, e, f'官网风控急停（sse {ymd} 起 {stats["sse_days"]} 日'
                                                f'已入库，余下区间待补）: {e}')
                        stats['sse_status'] = '待补'
                        stats['sse_source_business_date'] = ymd
                        break
                    except Exception as e:
                        stats['errors'].append(f'sse {ymd}: {e}')
                        stats['sse_status'] = '失败'
                        stats['sse_source_business_date'] = ymd
                    day += timedelta(days=1)
            if 'szse' in wanted and not result.get('blocked'):
                # 深交所最新快照（仅当日；历史靠日常增量积累）
                # v1.2 §4.3-3：历史补采先查库——库内目标日已完整则不发外网请求，
                # 绝不因实时接口返回今日快照而把库内完整历史误判为不可恢复
                szse_target = end.strftime('%Y%m%d')
                try:
                    db_complete, db_n = self._szse_db_complete(szse_target)
                    if db_complete:
                        stats['szse_rows'] = db_n
                        stats['szse_status'] = '成功'
                        stats['szse_date_verified'] = True
                        stats['szse_pagination_closed'] = True
                        stats['szse_source_business_date'] = szse_target
                        stats['szse_note'] = f'库内历史日已完整（{db_n} 只），跳过外网快照'
                    else:
                        szse_rows = self.fetch_szse(szse_target)
                        ev = getattr(self, '_last_szse_evidence', {}) or {}
                        resolved = ev.get('resolved_date')
                        stats['szse_date_verified'] = bool(ev.get('date_verified'))
                        stats['szse_pagination_closed'] = bool(ev.get('pagination_closed'))
                        stats['szse_source_business_date'] = resolved or ''
                        if ev.get('date_verified') and ev.get('pagination_closed') \
                                and szse_rows:
                            if resolved and resolved > szse_target:
                                # 实时快照比目标历史日新且库内不完整 → 历史缺口不可恢复
                                stats['szse_status'] = '待补'
                                result['szse_unrecoverable'] = True
                                stats['errors'].append(
                                    f'szse {szse_target}: 库内不完整（{db_n} 只）且实时快照'
                                    f'已是 {resolved}（源仅保留当日）——历史缺口不可恢复，'
                                    f'保持待补不落今日快照')
                            else:
                                self.db.upsert_etf_scale(szse_rows)
                                stats['szse_rows'] = len(szse_rows)
                                stats['szse_status'] = '成功'
                        else:
                            stats['szse_status'] = '待补'
                            stats['errors'].append(
                                f'szse {szse_target}: 快照验收未过'
                                f'（date_verified={ev.get("date_verified")}, '
                                f'pagination_closed={ev.get("pagination_closed")}, '
                                f'recordcount={ev.get("recordcount")}, '
                                f'unique={ev.get("unique_funds")}, '
                                f'invalid={ev.get("invalid_rows")}）——'
                                f'{len(szse_rows)} 行暂存不落库')
                except ReviewBlockedError as e:
                    mark_blocked(result, e, f'官网风控急停（szse 快照，已入库数据保留）: {e}')
                    stats['szse_status'] = '待补'
                except Exception as e:
                    stats['errors'].append(f'szse: {e}')
                    stats['szse_status'] = '失败'
            # F2 + T-04：分交易所查最新日期，消除沪市掩盖深市断连的假绿灯
            sse_max = szse_max = None
            try:
                by_ex = self.db.execute_query(
                    'SELECT exchange, MAX(trade_date) AS mx FROM etf_scale_daily GROUP BY exchange')
                ex_map = {str(x.get('exchange') or '').lower(): str(x.get('mx'))
                          for x in (by_ex or []) if x.get('mx')}
                sse_max = ex_map.get('sse')
                szse_max = ex_map.get('szse')
                stats['sse_max_date'] = sse_max
                stats['szse_max_date'] = szse_max
                if sse_max and szse_max:
                    stats['data_date_max'] = min(sse_max, szse_max)
                else:
                    r = self.db.execute_query('SELECT MAX(trade_date) AS mx FROM etf_scale_daily')
                    stats['data_date_max'] = str(r[0]['mx']) if r and r[0].get('mx') else None
            except Exception:
                stats['data_date_max'] = None
        except ReviewBlockedError as e:
            mark_blocked(result, e, f'风控急停: {e}')
        finally:
            stats['rows'] = int(stats.get('sse_rows') or 0) + int(stats.get('szse_rows') or 0)
            stats['duration'] = round((datetime.now() - started).total_seconds(), 1)
            if result.get('blocked'):
                result['success'] = False  # 急停轮不视为成功（已入库分区保留，余下待补）
            elif stats['errors']:
                # T-04：任一交易所（如深市 3 次 RemoteDisconnected）报错不得报完全成功
                result['partial'] = stats['rows'] > 0
                result['success'] = False
            if write_report:
                lines = [
                    f"- 区间：{stats['start']} ~ {stats['end']}；上交所 {stats['sse_days']} 日"
                    f" {stats['sse_rows']} 行（最新 {stats.get('sse_max_date') or '—'}）；"
                    f"深交所快照 {stats['szse_rows']} 行（最新 {stats.get('szse_max_date') or '—'}）",
                    '- 口径：份额单位万份；上交所 STAT_DATE 幂等可回补；深交所仅当日'
                    '快照（历史靠每日增量积累）；份额日变化=申赎方向代理',
                    f"- 验收范围：{'/'.join(wanted)}（v1.2 单所隔离：未指定交易所零请求零触碰）",
                ]
                if stats.get('szse_note'):
                    lines.append(f"- 深市：{stats['szse_note']}")
                lines.extend(f"- 错误：{e}" for e in stats['errors'][:5])
                report_status = (
                    '成功' if result['success']
                    else ('部分完成（有交易所失败待补）' if result.get('partial') else '失败')
                )
                result['report_path'] = write_review_report(
                    'ETF 份额同步报告', 'etf_scale_sync_report',
                    report_status, lines,
                    duration_seconds=stats['duration'])
        return result
