"""市场要闻采集（复盘闭环与赚钱效应四期优化方案 §4）：新浪 7x24 快讯 → news_telegraph。

源：``https://zhibo.sina.com.cn/api/zhibo/feed?zhibo_id=152&page=N&page_size=50``
（新浪财经 7x24 全球直播公开 JSON 接口，长期稳定、无签名；2026-10-07 curl 实测
200/0.2s，字段 id/create_time/rich_text/tag 齐全）。

选型记录（调研清单逐项实测结论）：
- 财联社电报（cls.cn）：全部数据端点要求签名参数（公开页为客户端渲染无内嵌数据）——
  按**项目合规红线"不破解任何技术措施"**不实现签名，不采；
- 同花顺热榜：hexin-v 反爬，同一红线不采；
- 东财人气榜/互动易：数据源红线（东方财富禁用）不采；
- Anspire/SerpAPI/Tavily 等：需 API key，无 key 不采。

口径：
- news_id 唯一（幂等 upsert，可中断重跑）；增量游标 = 已入库最大 id（sync_cursor）；
- title 取 rich_text 的【】前缀，无则截断前 60 字；content = rich_text 全文；
- importance = 焦点 tag 或 is_focus（1=重点）；trade_date 由 create_time（北京时间）取日；
- 报告消费口径：新闻归因是市场叙事，不是核验过的因果。
"""

from __future__ import annotations

import logging
import re
from datetime import datetime
from typing import Any, Dict, List, Optional

from ..data_sources.http_collector_base import HttpCollectorBase
from ..database.connection import DatabaseConnection
from ..config.config_manager import ConfigManager
from .review_common import write_review_report

logger = logging.getLogger(__name__)

_FEED_URL = 'https://zhibo.sina.com.cn/api/zhibo/feed'
_FEED_PARAMS = {'zhibo_id': '152', 'tag_id': '0', 'dire': 'f', 'dpc': 1}
_SOURCE_NAME = 'sina_7x24'
_CURSOR_KEY = 'news_telegraph'

_TITLE_RE = re.compile(r'【([^】]{1,60})】')


def parse_feed(payload: Dict[str, Any]) -> List[Dict[str, Any]]:
    """快讯接口响应 → news_telegraph 行（纯函数，单测覆盖）。

    无 rich_text / 无 id 的行丢弃；解析失败抛 ValueError（页面结构变更）。
    """
    try:
        items = payload['result']['data']['feed']['list']
    except (KeyError, TypeError) as e:
        raise ValueError(f'快讯响应结构变更: {e}') from e
    rows: List[Dict[str, Any]] = []
    for it in items or []:
        news_id = str(it.get('id') or '').strip()
        text = str(it.get('rich_text') or '').strip()
        if not news_id or not text:
            continue
        create_time = str(it.get('create_time') or '').strip()
        trade_date = create_time[:10].replace('-', '') if len(create_time) >= 10 else None
        m = _TITLE_RE.search(text)
        title = m.group(1) if m else text[:60]
        tags = '/'.join(str(t.get('name') or '') for t in (it.get('tag') or [])
                        if t.get('name')) or None
        importance = 1 if (str(it.get('is_focus') or '') in ('1', 'True', 'true')
                           or (tags and '焦点' in tags)) else 0
        rows.append({
            'news_id': news_id, 'publish_time': create_time or None,
            'trade_date': trade_date, 'title': title, 'content': text,
            'subject': tags, 'importance': importance,
            'source': _SOURCE_NAME,
        })
    return rows


class NewsTelegraphManager:
    """市场要闻采集器：新浪 7x24 快讯 → news_telegraph（增量游标 + 幂等 upsert）"""

    def __init__(self, config_manager: ConfigManager):
        self.config_manager = config_manager
        self.config = config_manager.load_config()
        self.db = DatabaseConnection(config_manager)
        self.db.ensure_review_tables()
        review = self.config.get('review_sync') or {}
        news_cfg = review.get('news') or {}
        self.page_size = int(news_cfg.get('page_size', 50))
        self.default_pages = int(news_cfg.get('max_pages', 5))
        self.catchup_max_pages = int(news_cfg.get('catchup_max_pages', 20))
        self.collector = HttpCollectorBase(
            self.config, source_name=_SOURCE_NAME,
            interval_seconds=float(news_cfg.get('interval',
                                                review.get('sina_interval', 1.0))),
            referer='https://finance.sina.com.cn/7x24/')

    def _record_news_gap(self, low_exclusive: int, high_exclusive: int,
                         job_id: Optional[str] = None) -> Optional[int]:
        """T-03/v1.2 §4.2：断档区间持久化到独立表 sync_news_gap（闭合 F3——
        废除 VARCHAR(200) 游标存储，超 195 字符裁剪旧断档的缺陷不再存在）。"""
        try:
            self.db.ensure_news_gap_table()
        except Exception as e:
            logger.warning(f'sync_news_gap 建表兜底失败: {e}')
        gap_id = None
        with self.db.get_connection() as conn:
            gap_id = self.db.register_news_gap_tx(
                conn, _SOURCE_NAME, int(low_exclusive), int(high_exclusive),
                job_id=job_id)
            conn.commit()
        return gap_id

    def _fetch_page(self, page: int) -> List[Dict[str, Any]]:
        """拉取单页快讯（追赶专用；异常上抛由调用方分类结算）"""
        payload = self.collector.get_json(
            _FEED_URL, params={**_FEED_PARAMS, 'page': max(1, int(page)),
                               'page_size': self.page_size})
        return parse_feed(payload)

    # ---------- 断档追赶（技术方案 v1.2 §4.2.2，闭合 F3） ----------

    def recover_gaps(self, max_gaps: int = 3) -> Dict[str, Any]:
        """追赶未闭合历史断档（OPEN/RECOVERING；本轮预算内逐段执行）。

        每段独立结算（VERIFIED/PROGRESS/退避/UNRECOVERABLE），
        追赶写入与 gap 状态推进同事务（upsert_news_telegraph_tx）。
        """
        out: Dict[str, Any] = {'attempted': 0, 'verified': 0, 'progress': [],
                               'backoff': [], 'unrecoverable': []}
        try:
            gaps = self.db.list_news_gaps(_SOURCE_NAME)
        except Exception as e:
            out['error'] = f'断档区间读取失败: {e}'
            return out
        for gap in gaps[:max(1, max_gaps)]:
            out['attempted'] += 1
            try:
                kind, info = self._recover_one_gap(gap)
            except Exception as e:
                kind, info = 'TRANSIENT_ERROR', {'error': repr(e)[:200]}
                self.db.update_news_gap_progress(
                    int(gap['gap_id']), int(gap['current_upper_exclusive']),
                    int(gap['last_page_hint'] or 1), 0, status='RECOVERING',
                    error=info['error'])
            if kind == 'VERIFIED':
                out['verified'] += 1
                out['progress'].append({'gap_id': gap['gap_id'], **info})
            elif kind == 'PROGRESS':
                out['progress'].append({'gap_id': gap['gap_id'], **info})
            elif kind == 'UNRECOVERABLE':
                out['unrecoverable'].append({'gap_id': gap['gap_id'], **info})
            else:
                out['backoff'].append({'gap_id': gap['gap_id'], 'kind': kind, **info})
        return out

    def _recover_one_gap(self, gap: Dict[str, Any]) -> tuple:
        """单段断档追赶：上界锚点证明 → 连续向下覆盖 → 审慎不可恢复判定。

        Returns:
            (kind, info)：kind ∈ VERIFIED / PROGRESS / NO_PROGRESS /
            TRANSIENT_ERROR / UNRECOVERABLE
        """
        from_ex = int(gap['from_exclusive'])          # 下界（更老 id，不含）
        upper_ex = int(gap['current_upper_exclusive']
                       or gap['to_exclusive'])        # 当前已确认上界（不含）
        page_budget = max(5, int(getattr(self, 'catchup_max_pages', 20)))
        anchor_search_max = 10
        page_size = self.page_size

        # ---- 阶段 1：寻址并证明上界衔接（Upper-Bound Anchor Proof） ----
        # 只支持 page 参数（新浪接口无 id 锚定）：从 hint-2 起双向校正页码，
        # 必须先找到 page_max_id >= upper_ex 的页（锚点），未接上上界绝不向下翻页！
        cur = max(1, int(gap['last_page_hint'] or 1) - 2)
        anchor_page: Optional[int] = None
        last_full_rows: List[Dict[str, Any]] = []
        searches = 0
        while searches < anchor_search_max:
            searches += 1
            rows = self._fetch_page(cur)
            if not rows:
                return 'NO_PROGRESS', {'reason': f'寻址页 {cur} 为空', 'page': cur}
            ids = [int(r['news_id']) for r in rows if int(r['news_id']) > 0]
            if not ids:
                return 'NO_PROGRESS', {'reason': f'寻址页 {cur} 无有效 ID', 'page': cur}
            pmax, pmin = max(ids), min(ids)
            if pmax >= upper_ex:
                anchor_page = cur          # 正式建立上界锚点
                last_full_rows = rows
                break
            if pmin > upper_ex:
                # 整页比上界还新：页码太浅，向更大页码推进
                cur = cur + 1
                continue
            # pmax < upper_ex：页估算偏深，跳过了 (pmax, upper_ex)——禁止向下翻页，
            # 必须向更小页码回退找锚点（方案 §4.2.2 阶段 1 硬约束）
            if cur <= 1:
                return 'NO_PROGRESS', {
                    'reason': f'已回退至第 1 页仍未接上上界 {upper_ex}'
                              f'（全流最新 {pmax}，疑似上界越顶异常）', 'page': 1}
            cur = cur - 1
        if anchor_page is None:
            return 'NO_PROGRESS', {'reason': f'{searches} 次寻址未建立上界锚点',
                                   'page': cur}

        # ---- 阶段 2：连续向下覆盖（Contiguous Downward Walk） ----
        staged: Dict[str, Dict[str, Any]] = {}
        new_upper = upper_ex
        prev_min = upper_ex
        prev_ids: Optional[List[int]] = None
        p = anchor_page
        reached_floor = False
        closed = False
        for step in range(page_budget):
            if step == 0 and last_full_rows:
                rows = last_full_rows       # 锚点页已抓取，直接复用
            else:
                rows = self._fetch_page(p)
            if not rows:
                reached_floor = True        # 空页：可能已到流末
                break
            ids = [int(r['news_id']) for r in rows if int(r['news_id']) > 0]
            if not ids:
                reached_floor = True
                break
            pmax, pmin = max(ids), min(ids)
            # 连续性校验：顺序翻页响应中下一页 max 必须 < 上一页 min
            # （实时插入导致的顶部重叠允许——靠 news_id 幂等去重吸收；
            #   若 next_max > 上一页 min 且两页 ID 完全相同 → 异常重复页中止）
            if prev_ids is not None and sorted(ids) == sorted(prev_ids):
                return 'NO_PROGRESS', {'reason': f'第 {p} 页与上一页完全相同（源异常重复页）',
                                       'page': p}
            if prev_min is not None and pmax > prev_min and p != anchor_page:
                return 'NO_PROGRESS', {
                    'reason': f'第 {p} 页出现正向断层（max {pmax} > 上页 min {prev_min}）',
                    'page': p}
            # 暂存 (from_ex, upper_ex) 开区间内记录；推进候选上界
            for r in rows:
                nid = int(r['news_id'])
                if from_ex < nid < upper_ex and r['news_id'] not in staged:
                    staged[r['news_id']] = r
            new_upper = min(new_upper, pmin)
            if pmin <= from_ex:
                closed = True               # 覆盖链闭合：区间完整覆盖
                break
            if len(rows) < page_size:
                # 未闭合但已到本页流末（源端最老可见页）
                reached_floor = True
                break
            prev_min, prev_ids = pmin, ids
            p += 1

        # ---- 结算：单事务写入暂存新闻 + gap 状态推进（§4.2.2 finalize 要求） ----
        recovered = list(staged.values())
        with self.db.get_connection() as conn:
            try:
                if recovered:
                    self.db.upsert_news_telegraph_tx(conn, recovered)
                if closed:
                    # 区间闭合 → VERIFIED（待办由整源结算侧按 DONE 处理）
                    with conn.cursor() as cursor:
                        cursor.execute(
                            "UPDATE sync_news_gap SET status = 'VERIFIED', "
                            "recovered_rows = recovered_rows + %s, last_page_hint = %s, "
                            "no_progress_rounds = 0, last_error = NULL, updated_at = NOW() "
                            "WHERE gap_id = %s",
                            (len(recovered), p, int(gap['gap_id'])))
                    conn.commit()
                    return 'VERIFIED', {'recovered': len(recovered),
                                        'covered_to': new_upper}
                if reached_floor and new_upper > from_ex:
                    # 翻至源端流末仍未闭合：记录 floor，跨退避周期确认后才判不可恢复
                    with conn.cursor() as cursor:
                        cursor.execute(
                            "UPDATE sync_news_gap SET status = 'RECOVERING', "
                            "current_upper_exclusive = GREATEST(current_upper_exclusive, %s), "
                            "last_page_hint = %s, recovered_rows = recovered_rows + %s, "
                            "retention_floor_seen = %s, "
                            "retention_confirm_count = retention_confirm_count + 1, "
                            "no_progress_rounds = no_progress_rounds + 1, "
                            "updated_at = NOW() WHERE gap_id = %s RETURNING retention_confirm_count",
                            (new_upper, p, len(recovered), new_upper, int(gap['gap_id'])))
                        row = cursor.fetchone()
                    conn.commit()
                    confirms = int(row[0]) if row else 1
                    if confirms >= 2:
                        # ≥2 次独立探测确认源保留窗口已滑过断档 → UNRECOVERABLE
                        # （停止自动重试；历史连续性缺口持续展示，§4.2.3）
                        self.db.mark_news_gap(
                            int(gap['gap_id']), 'UNRECOVERABLE',
                            error=f'源端保留期滑过断档（floor={new_upper} > '
                                  f'from={from_ex}，{confirms} 次确认）')
                        return 'UNRECOVERABLE', {'floor_id': new_upper,
                                                 'recovered': len(recovered),
                                                 'confirms': confirms}
                    return 'NO_PROGRESS', {
                        'reason': f'已到源端最老可见页（floor {new_upper}），'
                                  f'第 {confirms}/2 次确认', 'recovered': len(recovered)}
                if new_upper > upper_ex and new_upper > from_ex:
                    # 有实质推进但未闭合 → PROGRESS（不扣错误额度，续排下一轮）
                    with conn.cursor() as cursor:
                        cursor.execute(
                            "UPDATE sync_news_gap SET status = 'RECOVERING', "
                            "current_upper_exclusive = GREATEST(current_upper_exclusive, %s), "
                            "last_page_hint = %s, recovered_rows = recovered_rows + %s, "
                            "no_progress_rounds = 0, updated_at = NOW() WHERE gap_id = %s",
                            (new_upper, p, len(recovered), int(gap['gap_id'])))
                    conn.commit()
                    return 'PROGRESS', {'new_upper': new_upper,
                                        'recovered': len(recovered), 'page': p}
                # 无进展 → 退避重试（不立即标 UNRECOVERABLE）
                with conn.cursor() as cursor:
                    cursor.execute(
                        "UPDATE sync_news_gap SET status = 'RECOVERING', "
                        "no_progress_rounds = no_progress_rounds + 1, "
                        "last_error = %s, updated_at = NOW() WHERE gap_id = %s",
                        (f'本轮无进展（page={p}，recovered={len(recovered)}）',
                         int(gap['gap_id'])))
                conn.commit()
                return 'NO_PROGRESS', {'reason': '本轮无进展（空页/重复页/页估算漂移）',
                                       'page': p, 'recovered': len(recovered)}
            except Exception:
                conn.rollback()
                raise

    def execute(self, pages: Optional[int] = None, dry_run: bool = False,
                write_report: bool = True) -> Dict[str, Any]:
        """增量采集（T-03 游标安全水闸：有旧游标时自动扩展追赶至 catchup_max_pages，
        若仍未追平则持久化断档区间并标 partial，避免静默跳段丢数）。"""
        started = datetime.now()
        explicit_pages = pages is not None
        base_pages = max(1, int(pages or self.default_pages))
        catchup_limit = max(base_pages, int(getattr(self, 'catchup_max_pages', 20)))
        last_id = self.db.get_cursor(_SOURCE_NAME, _CURSOR_KEY)
        max_pages = base_pages if (explicit_pages or last_id is None) else catchup_limit
        stats: Dict[str, Any] = {'pages': 0, 'items': 0, 'rows': 0,
                                 'cursor_before': last_id, 'cursor_after': None,
                                 'latest_time': None, 'caught_up': last_id is None,
                                 'gap_unclosed': None}
        result: Dict[str, Any] = {'success': True, 'partial': False, 'stats': stats,
                                  'errors': [], 'dry_run': dry_run}
        newest_id: Optional[int] = None
        oldest_id_seen: Optional[int] = None
        caught_up = last_id is None
        if dry_run:
            result['duration'] = (datetime.now() - started).total_seconds()
            return result
        try:
            for page in range(1, max_pages + 1):
                stats['pages'] = page
                payload = self.collector.get_json(
                    _FEED_URL, params={**_FEED_PARAMS, 'page': page,
                                       'page_size': self.page_size})
                rows = parse_feed(payload)
                if not rows:
                    caught_up = True
                    break
                stats['items'] += len(rows)
                # 只入比游标新的行（id 数值递增；历史行幂等 upsert 亦无害）
                fresh = [r for r in rows
                         if last_id is None or _safe_int(r['news_id']) > int(last_id)]
                if fresh:
                    self.db.upsert_news_telegraph(fresh)
                    stats['rows'] += len(fresh)
                page_ids: List[int] = []
                for r in rows:
                    nid = _safe_int(r['news_id'])
                    if nid <= 0:
                        continue
                    page_ids.append(nid)
                    newest_id = nid if newest_id is None else max(newest_id, nid)
                    oldest_id_seen = nid if oldest_id_seen is None else min(oldest_id_seen, nid)
                    stats['latest_time'] = max(stats['latest_time'] or '',
                                               r.get('publish_time') or '')
                # 翻页终止：本页最老一行已不新于旧游标（增量连续追平）
                if last_id is not None and page_ids and min(page_ids) <= int(last_id):
                    caught_up = True
                    break
            stats['caught_up'] = caught_up
            if newest_id is not None:
                self.db.set_cursor(_SOURCE_NAME, _CURSOR_KEY, str(newest_id))
                stats['cursor_after'] = str(newest_id)
            if last_id is not None and not caught_up and oldest_id_seen is not None and oldest_id_seen > int(last_id):
                self._record_news_gap(int(last_id), oldest_id_seen)
                stats['gap_unclosed'] = {
                    'from_exclusive': int(last_id),
                    'to_exclusive': oldest_id_seen,
                }
                result['partial'] = True
                result['errors'].append(
                    f'快讯翻满 {stats["pages"]} 页仍未追平旧游标 {last_id}'
                    f'（最老仅到 {oldest_id_seen}），断档区间已登记待追赶')
            # v1.2 §4.2：本轮预算内触发断档追赶（上界锚点 + 连续向下覆盖）
            try:
                stats['gap_recover'] = self.recover_gaps()
            except Exception as ge:
                result['errors'].append(f'断档追赶异常: {ge}')
        except Exception as e:
            result['success'] = False
            result['errors'].append(repr(e))
        # v1.2 §4.2.3：断档状态汇总——"停止自动重试"与"历史连续性展示"解耦
        try:
            summary = self.db.news_gap_summary(_SOURCE_NAME)
            stats['gap_summary'] = summary
            open_cnt = (summary.get('OPEN', {}).get('count', 0)
                        + summary.get('RECOVERING', {}).get('count', 0))
            unrec = summary.get('UNRECOVERABLE', {})
            if open_cnt:
                # OPEN/RECOVERING 存在 → 本轮任务未完全完成（partial 驱动编排
                # '待补' → 登记补采 → 下轮 execute 内继续追赶，闭合闭环）
                result['partial'] = True
                result['success'] = False
                result['errors'].append(
                    f'存在 {open_cnt} 段未闭合历史断档（追赶进行中/续排待办）')
            if unrec.get('count'):
                stats['has_unrecoverable_gap'] = True
                result['has_unrecoverable_gap'] = True
                result['errors'].append(
                    f"存在 {unrec['count']} 段历史不可恢复断档"
                    f"（边界 ID {unrec.get('min_from')}~{unrec.get('max_to')}）——"
                    "当日最新快讯已同步，历史连续性缺口持续展示")
        except Exception as e:
            logger.warning(f'断档汇总失败（不影响采集结果）: {e}')
        result['duration'] = (datetime.now() - started).total_seconds()
        if write_report:
            result['report_path'] = self._write_report(result)
        return result

    def _write_report(self, result: Dict[str, Any]) -> Optional[str]:
        stats = result['stats']
        lines = [
            f"- 页数 {stats['pages']}，条目 {stats['items']}，新入库 {stats['rows']}；"
            f"游标 {stats['cursor_before'] or '—'} → {stats['cursor_after'] or '—'}",
            f"- 最新条目时间：{stats['latest_time'] or '—'}（北京时间）",
            "- 源：新浪 7x24 快讯（公开接口无签名）；财联社签名接口按合规红线不采",
            "- 口径：新闻归因是市场叙事，不是核验过的因果",
        ]
        # v1.2 §4.2.3：断档追赶进度与永久缺口持久展示（替代旧"失败"一刀切）
        gr = stats.get('gap_recover') or {}
        if gr:
            lines.append(f"- 断档追赶：尝试 {gr.get('attempted', 0)} 段，闭合 {gr.get('verified', 0)} 段，"
                         f"推进 {len(gr.get('progress') or [])} 段，退避 {len(gr.get('backoff') or [])} 段，"
                         f"永久缺口 {len(gr.get('unrecoverable') or [])} 段")
        gs = stats.get('gap_summary') or {}
        if gs:
            parts = [f"{k}={v.get('count')}" for k, v in gs.items()]
            lines.append(f"- 断档台账：{'，'.join(parts)}（sync_news_gap）")
        if stats.get('has_unrecoverable_gap'):
            lines.append("- ⚠ 存在历史不可恢复断档：源保留期已滑过缺口边界，自动重试停止，"
                         "缺口边界持续展示")
        if result['errors']:
            lines.append(f"- 错误：{result['errors']}")
        if not result['success']:
            status = '待补' if result.get('partial') else '失败'
        else:
            status = '成功'
        return write_review_report('市场要闻采集报告', 'news_telegraph_report',
                                   status, lines, result.get('duration'))


def _safe_int(v: Any) -> int:
    try:
        return int(v)
    except (TypeError, ValueError):
        return -1
