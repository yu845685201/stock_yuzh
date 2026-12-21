"""
盘后编排器 sync-review-data（方案 2.5，每日复盘数据采集总入口）

- **依赖驱动调度**（2026-11-01，替代波次 barrier）：每源声明依赖（SOURCE_DEPENDENCIES），
  依赖完成后立即提交线程池（parallel_workers 槽位）——消除"长尾源阻塞无依赖源"的
  波级等待。典型：ths_finance 只依赖公告/披露（~4 分钟），不必等全市场日K（~15 分钟），
  两者并行；factor/money_flow 等 kline 完成即启动，不与 THS 串行。各源内部仍按各自
  限速执行，不违反每源风控约束（用户决策 2026-09-27 语义保留）。
- 单源 try/except 隔离，失败不阻塞后续源；
- 前置校验：日K依赖源（factor/money_flow/valuation_calc）要求当日 his_kline_day
  已同步（行数 vs base_stock_info 股数），未同步则中止并提示先跑 sync-kline-day
  （分笔子集、涨跌幅筛选都依赖日K；不自动触发，与现有流程正交）
- **一键模式**（execute(include_kline=True)，供 sync-review-all 使用）：全市场日K当日
  增量作为内置伪源参与依赖调度；kline 完成后按其结果+行数阈值门控（未通过则日K
  依赖源标"跳过"）；缺省源集在 weekly_refresh_weekday（0=周一）当天自动并入周频源
  concept/unlock
- 风控急停：ReviewBlockedError → 该源冷却 sleep 后重试 1 次（可配置）→ 仍失败标"待补"
- 幂等重跑：upsert + 游标设计，晚间子集补抓（如 --sources=lhb,announcement）安全
- 汇总报告：源名/状态(成功|失败|待补|跳过)/行数/耗时/失败摘要 → data/reports/
"""

import logging
import time
from concurrent.futures import ThreadPoolExecutor, FIRST_COMPLETED, wait as wait_futures
from datetime import date, datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional

from ..config.config_manager import ConfigManager
from ..database.connection import DatabaseConnection
from .review_common import write_review_report

# D01（每日复盘采集与分析闭环技术方案 V1.0 §3/§6.1）：作业/分区记账与源期望
from .collection_contracts import (
    PartitionStatus,
    RunContext,
    RunMode,
    entry_to_partition_result,
    new_id,
)
from .source_expectations import (
    DATASET_REGISTRY,
    expected_partition,
    should_include_margin_target_day,
)
# 批次3（数据采集链路耗时优化技术方案 V1.1 §5.1）：补采待办/域冷却
from ..database.dao_collection_retry import domain_for_source
# 限流方案 20261120 §1/§2：拒绝分类常量与主机级域映射
from ..data_sources.domain_gate import domain_for_host
from ..data_sources.errors import KIND_BAD_REQUEST

logger = logging.getLogger(__name__)

# 默认每日盘后全流程（方案 2.5 顺序 + 行业分类日更——全量仅 ~150 请求、2s 限速约 4 分钟，
# 日更顺带覆盖当日新股的行业归属，避免新股最多缺席一周行业榜）。列表序同时是依赖
# 调度的提交优先序（就绪扫描按此序，先提交快源腾槽）。
DEFAULT_SOURCES = [
    'index', 'factor', 'overseas', 'overseas_kline', 'valuation_idx', 'announcement',
    'disclosure', 'lhb', 'margin', 'ths_finance', 'gpcw_finance', 'money_flow', 'valuation_calc',
    'sentiment_metrics', 'industry', 'bj_kline',     'news',
    # 资金锚两源（B7）： runners/波次/labels 早已就绪，仅默认集漏配导致
    # sync-review-all 永不执行、--sources 显式指定报"未知源名"
    'hkex_connect', 'etf_scale',
    # F15（方案 V1.0 §F15，2026-11-18 用户拍板）：macro（~20 请求/日）与 option
    # （日频，T 日盘后）入盘后编排，消除 26 天/2 日静默停更；north_flow_detail
    # 源侧 2024-08 停披露，不入编排（F1 巡检豁免 + CLI 标注退役）
    'macro', 'option',
]
# 周频任务（周末执行，--sources 显式指定；ths_l2=申万二级增量，N3 2026-10-04 挂载）
WEEKLY_SOURCES = ['concept', 'unlock', 'ths_l2']
ALL_SOURCES = DEFAULT_SOURCES + WEEKLY_SOURCES
# 依赖当日全市场日K的源（kline gate 未通过时整类标"跳过"）
KLINE_DEPENDENT_SOURCES = {'factor', 'money_flow', 'valuation_calc', 'sentiment_metrics'}
# F4（数据采集链路风险修复方案 V1.0）：依赖 tdx-api 中间件的源——请求集命中任一
# 即在调度前做中间件健康预检（/api/health），失败直接返回并明示 Docker 容器
TDX_DEPENDENT_SOURCES = {'kline', 'index', 'factor', 'money_flow', 'sentiment_metrics',
                         'valuation_calc', 'shares_xdxr'}
# 一键模式内置的全市场日K伪源（仅 include_kline=True 时参与调度，不接受 --sources 指定）
KLINE_SOURCE = 'kline'

# 源依赖声明（2026-11-01 依赖驱动调度）：
# - ths_finance 只等 announcement/disclosure（其当日披露清单的来源），与日K并行；
# - kline 可选等待 shares_xdxr：一键模式显式编入股本时维持"股本先于日K"约束
#   （除权/增发当日生效的股本须在日K入库读股本映射前落库，否则事件股当日
#   turnover_rate 用前一日股本）；股本不在请求集时不等待；
# - 不在本次请求集内的依赖视为外部已满足（单源补跑语义，日K前置校验兜底）。
# - 交易所系源串行化（2026-11-17）：disclosure→lhb→margin 链式依赖，同一时刻
#   仅一个流请求交易所官网域（三源共用同一出口 IP，同波并发曾触发 403 风控
#   急停：2026-11-17 19:02 披露日历翻页突发打热 IP，龙虎榜/两融首请求即 403）。
#   依赖语义"完成即放行（无论成败）"（见 _run_parallel 调度说明），故披露日历
#   失败不阻塞龙虎榜/两融，仅保证不与它们并发打同一域。
SOURCE_DEPENDENCIES = {
    'ths_finance': {'announcement', 'disclosure'},
    # V1.3 P0-Hotfix (E04.2 / E6)：gpcw_finance 接通季度包日增与旧主表兼容投射，
    # 排在 announcement/disclosure 之后，作为 valuation_calc / sentiment_metrics 前置硬依赖
    'gpcw_finance': {'announcement', 'disclosure'},
    'kline': {'shares_xdxr'},
    'factor': {'kline'},
    'money_flow': {'kline'},
    'valuation_calc': {'kline', 'ths_finance', 'gpcw_finance'},
    'sentiment_metrics': {'kline', 'ths_finance', 'gpcw_finance'},
    'lhb': {'disclosure'},
    'margin': {'lhb'},
    # F13（方案 V1.0 §F13）：etf_scale 走 query.sse.com.cn+szse.cn，与交易所域三源
    # 同域串行（排在 margin 之后，避免并发触发风控）
    'etf_scale': {'margin'},
}
# 并行模式下的长尾优先提交序（仅 parallel_sources=True 生效，不改变 DEFAULT_SOURCES
# 展示序与串行拓扑序）：T-06 将周频最长源 concept（~1020s）置于 t=0 最高优占槽，
# 消除 338s 晚提交长尾，同时优先提交 money_flow/industry/disclosure
_PARALLEL_PRIORITY: Dict[str, int] = {
    'concept': 0,
    'money_flow': 1,
    'industry': 2,
    'disclosure': 3,
    'kline': 4,
    'factor': 5,
}

# T-06 多日追赶会话去重分类：前序历史日仅跑日期参数化源，末日统一跑全量/快照源与情绪重算
DATE_SENSITIVE_CATCHUP_SOURCES = [
    'factor', 'money_flow', 'announcement', 'lhb', 'margin',
    'ths_finance', 'valuation_calc', 'bj_kline', 'option',
]

# 兼容保留（历史波次结构，仅作文档与旧测试参照，不再参与调度）
SOURCE_WAVES = [
    ['index', 'factor', 'overseas', 'overseas_kline', 'valuation_idx', 'announcement',
     'disclosure', 'lhb', 'margin', 'money_flow', 'industry', 'concept', 'unlock',
     'hkex_connect', 'etf_scale', 'news', 'shares_xdxr',
     'ths_l2', 'bj_kline'],
    ['ths_finance', 'gpcw_finance'],          # 依赖 announcement/disclosure 的当日披露清单
    ['valuation_calc', 'sentiment_metrics'],   # 依赖 ths_finance + gpcw_finance 财报 + 日K
]

SOURCE_LABELS = {
    'kline': '全市场日K',
    'index': '指数日K', 'factor': '复权因子', 'overseas': '外围市场',
    'overseas_kline': '外围日K',
    'valuation_idx': '指数估值', 'announcement': '公告清单+业绩预告',
    'disclosure': '披露日历', 'lhb': '龙虎榜', 'margin': '两融',
    'ths_finance': 'THS财报', 'gpcw_finance': '通达信季度财务包', 'money_flow': '分笔资金流', 'valuation_calc': 'PE/PB自算',
    'hkex_connect': '互联互通(北向+南向)', 'etf_scale': 'ETF份额',
    'sentiment_metrics': '情绪指标日频',
    'industry': '行业分类', 'concept': '概念板块', 'unlock': '解禁日历',
    'news': '市场要闻(新浪7x24)',
    'shares_xdxr': '股本(XDXR)',
    'ths_l2': '申万二级行业',
    'bj_kline': '北交所日K',
    'macro': '宏观指标（F15 入编排）',
    'option': 'ETF期权（F15 入编排）',
}




def _announcement_with_versions(cm, as_of, dry):
    """公告同步 + 财报版本行回填（§7.3 批次 C 挂接：公告证据行日增；
    版本行失败不阻塞公告主源——影子路径）。"""
    from .announcement_manager import AnnouncementManager
    from .financial_version_manager import FinancialVersionManager
    m = AnnouncementManager(cm)
    r = m.execute(as_of=as_of, dry_run=dry)
    try:
        v = FinancialVersionManager(cm).build_announcement_versions(
            days_back=10, dry_run=dry)
        r['stats']['fin_versions'] = v.get('stats')
        if not v.get('success'):
            r.setdefault('errors', []).append('fin_versions 回填失败')
    except Exception as e:
        r.setdefault('errors', []).append(f'fin_versions: {e}')
    return r


def _gpcw_finance_with_v13(cm, as_of, dry):
    """通达信季度财务包同步 + V1.3 五表最新期增量 + 当年新公告清洗入披露版本表。

    - 先跑 P0-Hotfix（gpcw → financial_report_version → 受控投射 base_financial_report → 披露日回填）；
    - 再轻量联动 V1.3 五表（仅最新 2 期，无变动时 100% 幂等跳过）与当年公告前置分类清洗入
      financial_disclosure_release；V1.3 扩展步异常隔离，绝不阻塞旧路与下游估值。
    """
    from .financial_version_manager import FinancialVersionManager
    r = FinancialVersionManager(cm).run_gpcw_hotfix_sync(dry_run=dry)
    if dry or not r.get('success'):
        return r
    try:
        from ..data_sources.tdx_reference_files import fetch_pack_list
        from .financial_structured_manager import FinancialStructuredManager

        sm = FinancialStructuredManager(cm)
        entries = fetch_pack_list()
        cutoff_ymd = str(as_of).replace('-', '')[:8] if as_of else datetime.now().strftime('%Y%m%d')
        recent_periods = [
            e['name'][4:12] for e in entries
            if str(e.get('name') or '').startswith('gpcw') and len(str(e.get('name'))) >= 12
            and str(e.get('name'))[4:12] <= cutoff_ymd
        ][:2]
        v13_periods: Dict[str, Any] = {}
        for p in recent_periods:
            try:
                st = sm.ingest_gpcw_period(p, dry_run=False)
                v13_periods[p] = {
                    'processed': st.get('processed', 0),
                    'published': st.get('published', 0),
                    'unchanged': st.get('unchanged', 0),
                    'conflicts': st.get('conflicts', 0),
                }
            except Exception as pe:
                logger.warning(f'V1.3 五表期别 {p} 增量同步异常: {pe}')
                v13_periods[p] = {'error': str(pe)}
                r.setdefault('errors', []).append(f'v13_gpcw[{p}]: {pe}')
        start_yr = int(str(as_of)[:4]) if as_of and str(as_of)[:4].isdigit() else datetime.now().year
        rel_st = sm.sync_announcement_releases_from_daily(start_year=start_yr)
        r.setdefault('stats', {})['v13_structured'] = {
            'periods': v13_periods,
            'releases': rel_st,
        }
    except Exception as e:
        logger.warning(f'V1.3 五表增量联动异常（不阻塞旧路）: {e}')
        r.setdefault('errors', []).append(f'v13_structured: {e}')
    return r


def _industry_with_cnindex(cm, as_of, dry):
    """行业同步 + 国证一级快照（§6 批次 B 挂接：独立于新浪，待补不阻塞主源）。

    v1.2 §4.4（闭合 F11 状态吞没）：国证异常不再仅拼入文本摘要——独立标记
    ``cnindex_gap=True``，由 _expand_sub_entries 的 industry 分支拆出独立
    cnindex 子项记账（独立指针/独立待办，不与新浪主口径混排）。
    """
    from .industry_manager import IndustryManager
    m = IndustryManager(cm)
    r = m.execute(dry_run=dry)
    try:
        r2 = m.execute_cnindex(trade_date=as_of, dry_run=dry)
        r['stats']['cnindex'] = r2.get('stats')
        cn_stats = r2.get('stats') or {}
        if not r2.get('success'):
            r['stats']['cnindex_gap'] = True
            verdict = ((cn_stats.get('cnindex_404_diagnosis') or {}).get('verdict'))
            if verdict:
                r['stats']['cnindex_404_verdict'] = verdict
            r.setdefault('errors', []).append(
                'cnindex 待补: ' + ';'.join((r2.get('errors') or [])[:1])
                + (f'（诊断 {verdict}）' if verdict else ''))
        else:
            r['stats']['cnindex_gap'] = False
            r['stats']['cnindex_codes'] = cn_stats.get('unique_codes') or 0
    except Exception as e:
        r['stats']['cnindex_gap'] = True
        r.setdefault('errors', []).append(f'cnindex: {e}')
    return r


class ReviewSyncOrchestrator:
    """每日复盘数据采集编排器（波次并行，单源隔离）"""

    def __init__(self, config_manager: ConfigManager):
        self.config_manager = config_manager
        self.config = config_manager.load_config()
        self.db = DatabaseConnection(config_manager)
        review = self.config.get('review_sync', {}) or {}
        self.cooldown_seconds = int(review.get('blocked_cooldown_seconds', 600))
        self.retry_once = bool(review.get('blocked_retry_once', True))
        # 批次3（方案 V1.1 §5.1）：持久化待补交接开关——true（默认）时风控急停不再原地
        # sleep（每晚龙虎榜/两融各等 1800s 的痛点），登记补采任务后释放工作线程；
        # false 保留"冷却 sleep + 重试一次"旧行为供回退（§6 回滚：消费者不可用时先恢复）
        self.pending_handoff_enabled = bool(review.get('pending_handoff_enabled', True))
        # 持久化待补的重试间隔：急停/失败 → blocked_cooldown_seconds；数据日滞后 → 该值
        self.lag_retry_delay_seconds = int(review.get('pending_lag_retry_seconds', 300))
        self.parallel_workers = max(1, int(review.get('parallel_workers', 4)))
        self.parallel_enabled = bool(review.get('parallel_sources', True))

    def execute(self, sources: Optional[str] = None, as_of: Optional[str] = None,
                dry_run: bool = False, include_kline: bool = False) -> Dict[str, Any]:
        started = datetime.now(timezone.utc)
        requested = self._parse_sources(sources)
        as_of_date = self._parse_as_of(as_of)
        as_of_str = as_of_date.strftime('%Y%m%d')

        result: Dict[str, Any] = {
            'success': False, 'as_of': as_of_str, 'sources': requested, 'summary': [],
            'errors': [], 'kline_check': None, 'duration': 0.0, 'report_path': None,
            # D01 作业记账（技术方案 §6.1：编排结果输出 job_id 与分层状态）
            'job_id': None, 'execution_status': None, 'data_readiness': None,
        }

        # T10（技术方案 §6.1）：调度启动前检查依赖图循环，删除死锁时强行提交
        # 任务绕过依赖的做法（原"防意外死锁强提"分支随本次改造移除）
        cycles = self._check_dependency_cycles(SOURCE_DEPENDENCIES)
        if cycles:
            result['errors'].append(
                f'源依赖声明存在循环依赖，调度拒绝启动: {cycles}（请修正 SOURCE_DEPENDENCIES）')
            result['report_path'] = self._write_report(result, started)
            return result

        # D01：运行上下文（目标业务日与运行模式解耦的第一步——显式 as_of 记为
        # BACKFILL，缺省 DAILY；runner 侧行为解耦属 D04/D05 范畴）
        self._as_of_explicit = bool(as_of)
        ctx = RunContext(
            job_id=new_id(),
            target_date=as_of_str,
            run_mode=RunMode.BACKFILL if as_of else RunMode.DAILY,
            cutoff_at=started,
            dry_run=dry_run,
        )
        result['job_id'] = ctx.job_id

        if include_kline:
            # 一键模式：缺省源集在周频日自动并入 concept/unlock（显式 --sources 以显式为准）
            explicit_sources = bool(sources and sources.strip() != 'all')
            if not explicit_sources:
                weekly_weekday = int(
                    (self.config.get('review_sync', {}) or {}).get('weekly_refresh_weekday', 6))
                if as_of_date.weekday() == weekly_weekday:
                    requested = requested + [s for s in WEEKLY_SOURCES if s not in requested]
                    result['sources'] = requested
        else:
            kline_needed = bool(KLINE_DEPENDENT_SOURCES & set(requested))
            if kline_needed:
                ok, detail = self._check_kline_ready(as_of_str)
                result['kline_check'] = detail
                if not ok:
                    result['errors'].append(
                        f'当日全市场日K未同步（{detail}）。请先执行 sync-kline-day：'
                        f'分笔子集、涨跌幅筛选与估值自算都依赖日K。'
                        f'或使用 --sources 排除日K依赖源（如 index,overseas,announcement,lhb,margin）。')
                    result['report_path'] = self._write_report(result, started)
                    return result

        # 盘后采集数据源整合详细技术方案 V1.0 §2.1 + T-01/T-04：目标日只解析一次——
        # 缓存本轮 ctx、锚定日与各源 expected_date，供 F2 历史目标校验与两融追赶使用
        self._current_ctx = ctx
        self._current_as_of = as_of_str
        self._expected_dates_by_source: Dict[str, str] = {}
        for _s in requested:
            self._expected_dates_by_source[_s] = self._resolve_dataset_business_date(
                ctx, _s, as_of_str)
        self._margin_target = self._expected_dates_by_source.get(
            'margin', self._resolve_dataset_business_date(ctx, 'margin', as_of_str))
        self._margin_include_as_of = (
            self._margin_target != as_of_str
            and should_include_margin_target_day(
                as_of_str, cutoff_at=ctx.cutoff_at, db=self.db, config=self.config)
        )
        runners = self._build_runners(as_of_str)

        # F4（方案 V1.0 §F4）：中间件健康预检——请求集含 tdx 依赖源时统一预检一次，
        # 失败直接返回（11-17 教训：中间件宕机时各任务空跑全程，697 只静默漏采）。
        # base_url 未配置时跳过（未配置环境下由各 manager 既有 connect 行为兜底）。
        if not dry_run and bool((self.config.get('review_sync', {}) or {})
                                .get('middleware_health_check_enabled', True)):
            tdx_needed = include_kline or bool(set(requested) & TDX_DEPENDENT_SOURCES)
            if tdx_needed:
                from ..data_sources.tdx_api_source import middleware_health_check
                base_url = ((self.config_manager.get('data_sources.tdx_api', {}) or {})
                            .get('base_url', ''))
                if base_url:
                    ok, msg = middleware_health_check(base_url)
                    if not ok:
                        result['errors'].append(
                            f'中间件健康预检失败: {msg}（请确认 Docker 容器 tdx-stock-web 已启动，'
                            f'Docker Desktop 已运行）')
                        result['report_path'] = self._write_report(result, started)
                        return result
                    logger.info(f'中间件健康预检通过: {base_url}')

        wave_requested = list(requested) + ([KLINE_SOURCE] if include_kline else [])
        # D01：作业记账开始（调度前；dry-run 不写任何控制表——T11 零业务写入）
        if not dry_run:
            self._account_job_start(ctx, requested)
        summary_by_source, kline_gate_detail = self._run_waves(
            wave_requested, runners, dry_run,
            include_kline=include_kline, as_of_str=as_of_str)
        if include_kline:
            result['kline_check'] = kline_gate_detail
        # 汇总按方案 2.5 固定顺序呈现（一键模式日K在最前）
        summary: List[Dict[str, Any]] = []
        if include_kline and KLINE_SOURCE in summary_by_source:
            summary.append(summary_by_source[KLINE_SOURCE])
        summary += [summary_by_source[s] for s in DEFAULT_SOURCES if s in summary_by_source]
        summary += [summary_by_source[s] for s in WEEKLY_SOURCES if s in summary_by_source]
        result['summary'] = summary

        # T-04：先完成盘后自动对账补齐与新鲜度巡检，再计算最终耗时、推导终态并 finish_job 落账
        # （消除“先结账、后补修”的时序倒置，确保 sync_job/sync_partition 与最终报告一致）
        result['reconcile'] = None
        if not dry_run and bool((self.config.get('review_sync', {}) or {})
                                .get('auto_reconcile_enabled', False)):
            if set(wave_requested) & {KLINE_SOURCE, 'money_flow', 'valuation_calc', 'bj_kline'}:
                try:
                    from .review_reconcile_manager import ReviewReconcileManager
                    rec = ReviewReconcileManager(self.config_manager).execute(
                        trade_date=as_of_str, apply=True, save_to_csv=False)
                    day_rec = (rec.get('days') or {}).get(as_of_str) or {}
                    actions = day_rec.get('actions') or {}
                    result['reconcile'] = {
                        'success': bool(rec.get('success')),
                        'clean': bool(rec.get('clean')),
                        'duration': round(float(rec.get('duration') or 0.0), 1),
                        'actions': actions,
                        'report_path': rec.get('report_path'),
                    }
                    # 将对账补齐结果标注回 summary 对应项
                    if rec.get('clean') and actions:
                        for src_k in ('kline', 'money_flow', 'valuation_calc', 'sentiment_metrics'):
                            if src_k in summary_by_source:
                                ent = summary_by_source[src_k]
                                note = '已通过盘后自动对账核验'
                                ent['detail'] = f"{ent['detail']}；{note}" if ent.get('detail') else note
                    logger.info(
                        f"盘后自动对账完成 ({as_of_str}): clean={rec.get('clean')}, "
                        f"耗时={rec.get('duration', 0):.1f}s"
                    )
                except Exception as e:
                    logger.warning(f"盘后自动对账异常（不影响编排结果）: {e}")

        # F1（方案 V1.0 §F1）：数据新鲜度巡检挂载——在对账补齐后执行，红灯进
        # result['freshness_red'] 并同步落入 finish_job 的 result_summary
        result['freshness_red'] = []
        if not dry_run and bool((self.config.get('review_sync', {}) or {})
                                .get('freshness_check_enabled', True)):
            try:
                from .freshness_check_manager import FreshnessCheckManager
                fr = FreshnessCheckManager(self.config_manager).execute()
                result['freshness_red'] = [r['table'] for r in fr.get('red', [])]
                result['freshness_red_detail'] = fr.get('red', [])
                result['freshness_report_path'] = fr.get('report_path')
                if fr.get('red'):
                    logger.warning(
                        "新鲜度巡检红灯: "
                        + ', '.join(f"{r['label']}({r['table']}) max={r.get('max_date')}"
                                    for r in fr['red']))
            except Exception as e:
                logger.warning(f"数据新鲜度巡检异常（不影响编排结果）: {e}")

        result['success'] = any(e['status'] == '成功' for e in result['summary']) \
            and not all(e['status'] in ('失败', '跳过') for e in result['summary'])
        result['duration'] = (datetime.now(timezone.utc) - started).total_seconds()

        # D01 + T-04：作业记账终态收尾（在自动对账与新鲜度巡检完成后落定）
        execution_status, data_readiness = self._derive_execution_status(summary)
        result['execution_status'] = execution_status
        result['data_readiness'] = data_readiness
        if not dry_run:
            self._account_job_finish(ctx, summary, execution_status, data_readiness,
                                     result)
            # 批次3（§5.1）：交接失败 → 退出码语义降为"失败"（重建范围已保留在报告中）
            if result.get('handoff_failed'):
                execution_status = '1'
                result['execution_status'] = '1'

        result['report_path'] = self._write_report(result, started)
        return result

    def execute_catchup(
        self, start_date: str, end_date: str, *,
        include_weekly: str = 'auto', dry_run: bool = False,
        include_kline: bool = True,
    ) -> Dict[str, Any]:
        """T-06 多日追赶会话编排：对非日期敏感全量/快照源去重，仅末日执行 1 次。

        - 前序历史日（days[:-1]）：仅运行 DATE_SENSITIVE_CATCHUP_SOURCES（跳过 disclosure/
          industry/macro/news 等全量快照源与 sentiment_metrics 重复重算）；
        - 末日（days[-1]）：运行完整 DEFAULT_SOURCES（按需并入 WEEKLY_SOURCES）。
        """
        from .review_common import expand_trade_days
        import os as _os
        started = datetime.now(timezone.utc)
        days = expand_trade_days(self.db, start_date, end_date)
        if not days:
            return {'success': False, 'days': [], 'results': {}, 'per_day': {},
                    'errors': [f'区间 {start_date}~{end_date} 无交易日']}

        results: Dict[str, Dict[str, Any]] = {}
        # 末日自动判断周频覆盖（若区间跨越周频日或显式 include_weekly='on'/'always'）
        weekly_wd = int((self.config.get('review_sync', {}) or {}).get('weekly_refresh_weekday', 6))
        need_weekly = (
            include_weekly in ('on', 'always')
            or (include_weekly == 'auto' and any(
                datetime.strptime(d, '%Y%m%d').weekday() == weekly_wd for d in days))
        )
        # T-09：统一会话 root_run_id 串联多日 sync_job
        prev_root_env = _os.environ.get('STOCK_YUZH_ROOT_RUN_ID')
        root_run_id = prev_root_env or new_id()
        _os.environ['STOCK_YUZH_ROOT_RUN_ID'] = root_run_id
        # 日K 仅首日以水位模式跑一次全区间追补（若 include_kline=True）
        kline_done = False
        try:
            for idx, d in enumerate(days):
                is_last = (idx == len(days) - 1)
                if is_last:
                    src_list = list(DEFAULT_SOURCES)
                    if need_weekly:
                        src_list += [s for s in WEEKLY_SOURCES if s not in src_list]
                else:
                    src_list = list(DATE_SENSITIVE_CATCHUP_SOURCES)
                res = self.execute(
                    sources=','.join(src_list),
                    as_of=d,
                    dry_run=dry_run,
                    include_kline=(include_kline and not kline_done),
                )
                if include_kline and not kline_done:
                    kline_done = True
                results[d] = res
        finally:
            if prev_root_env is None:
                _os.environ.pop('STOCK_YUZH_ROOT_RUN_ID', None)
            else:
                _os.environ['STOCK_YUZH_ROOT_RUN_ID'] = prev_root_env

        statuses = [str(r.get('execution_status') or '1') for r in results.values()]
        overall = '0' if all(s == '0' for s in statuses) else (
            '1' if all(s == '1' for s in statuses) else '3')
        return {
            'success': overall in ('0', '3'),
            'execution_status': overall,
            'root_run_id': root_run_id,
            'days': days,
            'results': results,
            'per_day': results,
            'duration': round((datetime.now(timezone.utc) - started).total_seconds(), 1),
        }

    # ---------- 波次执行 ----------

    def _run_source(self, name: str, runner: Callable[[bool], Dict[str, Any]],
                    dry_run: bool) -> Dict[str, Any]:
        """单源执行；异常在 entry 内收敛，不外抛

        批次3（数据采集链路耗时优化技术方案 V1.1 §5.1 按缺口交接）：风控急停不再原地
        sleep 占用采集线程——pending_handoff_enabled=true（默认）时登记持久化待补后
        立即返回（补采作业按到期领取）；false 保留旧行为（冷却 sleep 后重试一次）供回退。
        """
        label = SOURCE_LABELS.get(name, name)
        entry: Dict[str, Any] = {'source': name, 'label': label, 'status': '跳过',
                                 'rows': 0, 'duration': 0.0, 'detail': ''}
        src_start = time.time()
        try:
            src_result = runner(dry_run)
            if self._is_blocked(src_result):
                # 结构化拒绝信号（限流方案 §1）：kind/host/冷却提示随 entry 保留到记账
                if isinstance(src_result, dict):
                    for k in ('blocked_kind', 'blocked_host', 'cooldown_hint'):
                        if src_result.get(k) is not None:
                            entry[k] = src_result[k]
                if self.pending_handoff_enabled:
                    blocked_err = (src_result.get('errors') or [''])[0] \
                        if isinstance(src_result, dict) else ''
                    entry['status'] = '待补'
                    entry['detail'] = (
                        f'风控急停（已持久化待补，{self.cooldown_seconds}s 后可补采，'
                        f'不再原地等待）' + (f'：{blocked_err}' if blocked_err else ''))
                    entry['handoff'] = 'pending_retry'
                elif self.retry_once:
                    logger.warning(f'{label} 风控急停，冷却 {self.cooldown_seconds}s 后重试一次')
                    time.sleep(self.cooldown_seconds)
                    src_result = runner(dry_run)
                if not self.pending_handoff_enabled and self._is_blocked(src_result):
                    entry['status'] = '待补'
                    entry['detail'] = '风控急停（重试后仍失败）'
                elif not self.pending_handoff_enabled:
                    self._fill_entry(entry, src_result)
            else:
                self._fill_entry(entry, src_result)
        except Exception as e:
            logger.exception(f'{label} 执行异常: {e}')
            entry['status'] = '失败'
            entry['detail'] = str(e)
        entry['duration'] = round(time.time() - src_start, 1)
        logger.info(f'{label} -> {entry["status"]}（{entry["duration"]}s）')
        return entry

    def _run_waves(self, requested: List[str], runners: Dict[str, Callable[[bool], Dict[str, Any]]],
                   dry_run: bool, waves: Optional[List[List[str]]] = None,
                   include_kline: bool = False,
                   as_of_str: Optional[str] = None) -> tuple:
        """依赖驱动调度（2026-11-01，替代波次 barrier）：每源声明依赖（SOURCE_DEPENDENCIES），
        依赖源完成后立即提交线程池（parallel_workers 槽位）——长尾源（日K/THS）不阻塞
        无依赖的快源，也不被无关长尾阻塞。

        契约（与波次模型逐项对齐）：
        - kline gate：kline 完成后立即评估（结果+行数阈值），未通过则日K依赖源标"跳过"
          （dry_run 不门控）；
        - 依赖源"完成即放行"（无论成败）：announcement 失败不阻塞 ths_finance——与原
          波次行为一致（披露清单查库为空时 THS 空跑成功，公告缺口由晚间补跑覆盖）；
        - 不在本次请求集内的依赖视为外部已满足（单源补跑语义）；
        - 单源隔离/风控重试（_run_source）、runner 未注册补"跳过"，均不变。
        waves 参数保留以兼容旧调用签名，调度不再使用。
        返回 (summary, kline_gate_detail)。
        """
        summary: Dict[str, Dict[str, Any]] = {}
        kline_gate_detail: Optional[str] = None
        scope = set(requested) | ({KLINE_SOURCE} if include_kline else set())

        def effective_deps(name: str) -> set:
            if dry_run:
                return set()
            return SOURCE_DEPENDENCIES.get(name, set()) & scope

        pending_order = [s for s in requested if s in runners]
        pending_set = set(pending_order)
        handled: set = set()
        running: Dict[Any, str] = {}

        # parallel_sources=false：单 worker 跑同一依赖调度——执行序退化为拓扑序
        # （依赖仍被尊重，factor 不会先于 kline）
        max_workers = self.parallel_workers if self.parallel_enabled else 1

        with ThreadPoolExecutor(max_workers=max_workers) as executor:
            while pending_set or running:
                progressed = False
                if running:
                    done, _ = wait_futures(set(running), timeout=0.5,
                                           return_when=FIRST_COMPLETED)
                    for future in done:
                        name = running.pop(future)
                        entry = future.result()
                        summary[name] = entry
                        handled.add(name)
                        progressed = True
                        if include_kline and name == KLINE_SOURCE:
                            kline_ok, kline_gate_detail = self._evaluate_kline_gate(
                                as_of_str, entry, dry_run)
                            if kline_ok is False:
                                gated = [s for s in pending_set
                                         if s in KLINE_DEPENDENT_SOURCES]
                                for s in gated:
                                    pending_set.discard(s)
                                    handled.add(s)
                                    summary[s] = {
                                        'source': s, 'label': SOURCE_LABELS.get(s, s),
                                        'status': '跳过', 'rows': 0, 'duration': 0.0,
                                        'detail': kline_gate_detail}
                ready = [s for s in pending_order if s in pending_set
                         and effective_deps(s) <= handled]
                if self.parallel_enabled and len(ready) > 1:
                    order_idx = {s: idx for idx, s in enumerate(pending_order)}
                    ready.sort(key=lambda s: (_PARALLEL_PRIORITY.get(s, 100), order_idx[s]))
                # 受槽位约束提交（提交数-完成数 ≤ workers）：保证提交序=执行序，
                # 后续才就绪的高优任务（如公告完成后立即就绪的 ths_finance）不会被
                # 早前批量提交的队列压到队尾
                for s in ready:
                    if len(running) >= max_workers:
                        break
                    pending_set.discard(s)
                    deps_txt = '、'.join(sorted(effective_deps(s))) or '无'
                    logger.info(f'源提交: {SOURCE_LABELS.get(s, s)}（依赖: {deps_txt}）')
                    running[executor.submit(self._run_source, s, runners[s], dry_run)] = s
                    progressed = True
                if not pending_set and not running:
                    break
                if not progressed and not running:
                    # T10（技术方案 §6.1）：依赖无法满足（循环依赖或依赖源未注册）时
                    # 显式失败，不再强行提交绕过依赖（原"防意外死锁强提"分支已删除，
                    # 循环依赖在 execute() 启动前已拦截；此处兜底依赖源 runner 未注册）
                    stuck = [s for s in pending_order if s in pending_set]
                    for s in stuck:
                        pending_set.discard(s)
                        dep_txt = '、'.join(sorted(effective_deps(s))) or '无'
                        summary[s] = {
                            'source': s, 'label': SOURCE_LABELS.get(s, s),
                            'status': '失败', 'rows': 0, 'duration': 0.0,
                            'detail': f'依赖无法满足: {dep_txt}（循环依赖或依赖源未注册）'}
                    logger.error(f'依赖无法满足，以下源显式失败（不绕过依赖）: {stuck}')
        # runner 未注册的源补"跳过"
        for s in requested:
            if s not in summary:
                summary[s] = {'source': s, 'label': SOURCE_LABELS.get(s, s), 'status': '跳过',
                              'rows': 0, 'duration': 0.0, 'detail': 'runner 未注册'}
        return summary, kline_gate_detail

    # ---------- 各源 runner ----------

    def _resolve_dataset_business_date(self, ctx: RunContext, dataset: str,
                                       as_of_str: str) -> str:
        """按源期望解析数据集业务日（§2.1：两融 T-1 等；目标日只解析一次）。

        expected_partition 走交易日历展开 business_date_offset；日历不可用
        （CALENDAR_UNKNOWN / 异常）回退锚定日并由 manager 按日历兜底，不硬算自然日差。
        """
        try:
            exp = expected_partition(ctx, dataset, db=self.db, config=self.config)
            if exp.get('expected_date'):
                return exp['expected_date']
            logger.warning(f'{dataset} 业务日解析无应到日（{exp.get("reason_codes")}），'
                           f'回退锚定日 {as_of_str}')
        except Exception as e:
            logger.warning(f'{dataset} 业务日解析异常，回退锚定日 {as_of_str}: {e}')
        return as_of_str

    def _build_runners(self, as_of: str) -> Dict[str, Callable[[bool], Dict[str, Any]]]:
        from .adjust_factor_manager import AdjustFactorManager
        from .announcement_manager import AnnouncementManager
        from .bj_kline_manager import BjKlineManager
        from .concept_manager import ConceptManager
        from .etf_scale_manager import EtfScaleManager
        from .hkex_connect_manager import HkexConnectManager
        from .macro_manager import MacroManager
        from .news_telegraph_manager import NewsTelegraphManager
        from .disclosure_manager import DisclosureManager
        from .index_kline_manager import IndexKlineManager
        from .index_valuation_manager import IndexValuationManager
        from .industry_manager import IndustryManager
        from .lhb_manager import LhbManager
        from .margin_manager import MarginManager
        from .money_flow_manager import MoneyFlowManager
        from .option_manager import OptionManager
        from .overseas_kline_manager import OverseasKlineManager
        from .overseas_manager import OverseasManager
        from .sentiment_metrics_manager import SentimentMetricsManager
        from .financial_version_manager import FinancialVersionManager
        from .ths_finance_manager import ThsFinanceManager
        from .ths_industry_l2_manager import ThsIndustryL2Manager
        from .unlock_manager import UnlockManager
        from .valuation_calc_manager import ValuationCalcManager
        from .xdxr_share_manager import XdxrShareManager

        cm = self.config_manager
        return {
            'kline': lambda dry: self._run_kline_sync(dry, as_of),
            'index': lambda dry: IndexKlineManager(cm).execute(dry_run=dry),
            'factor': lambda dry: AdjustFactorManager(cm).execute(trade_date=as_of, dry_run=dry),
            'overseas': lambda dry: OverseasManager(cm).execute(trade_date=as_of, dry_run=dry),
            # 外围日K（ifzq，技术方案 20261004）：对外围快照无依赖，波 1 并发，互拍在采集器内部
            'overseas_kline': lambda dry: OverseasKlineManager(cm).execute(dry_run=dry),
            'valuation_idx': lambda dry: IndexValuationManager(cm).execute(dry_run=dry),
            'announcement': lambda dry: _announcement_with_versions(cm, as_of, dry),
            'disclosure': lambda dry: DisclosureManager(cm).execute(dry_run=dry),
            'lhb': lambda dry: LhbManager(cm).execute(trade_date=as_of, dry_run=dry),
            # §2.1 + T-01：两融目标日由编排统一解析（self._margin_target）；当次日 >= 09:00 或
            # 周末追赶时，若 as_of 已有至少一所到期，补采 as_of 两融（不遗漏沪市次日已发布数据）
            'margin': lambda dry: self._run_margin_sync(dry, as_of),
            'ths_finance': lambda dry: ThsFinanceManager(cm).execute(as_of=as_of, dry_run=dry),
            'gpcw_finance': lambda dry: _gpcw_finance_with_v13(cm, as_of, dry),
            'money_flow': lambda dry: MoneyFlowManager(cm).execute(trade_date=as_of, dry_run=dry),
            'valuation_calc': lambda dry: ValuationCalcManager(cm).execute(
                trade_date=as_of, dry_run=dry),
            # 开发项 B：缺省增量模式（最近 10 个交易日补齐，~40s；历史用 review backfill-sentiment）
            'sentiment_metrics': lambda dry: SentimentMetricsManager(cm).execute(dry_run=dry),
            'concept': lambda dry: ConceptManager(cm).execute(dry_run=dry),
            'industry': lambda dry: _industry_with_cnindex(cm, as_of, dry),
            'unlock': lambda dry: UnlockManager(cm).execute(dry_run=dry),
            'ths_l2': lambda dry: ThsIndustryL2Manager(cm).execute(dry_run=dry),
            'bj_kline': lambda dry: BjKlineManager(cm).execute(trade_date=as_of, dry_run=dry),
            # P3 互联互通与 ETF 份额（量价资金方案 V1.1；独立源非日K依赖，失败不阻塞）
            'hkex_connect': lambda dry: HkexConnectManager(cm).execute(),
            'etf_scale': lambda dry: EtfScaleManager(cm).execute(),
            # 市场要闻（四期方案 §4；独立源非日K依赖，失败不阻塞）
            'news': lambda dry: NewsTelegraphManager(cm).execute(dry_run=dry),
            # 股本刷新（baostock 下线换源 20261025：XDXR 全刷约 15 分钟，
            # resume=False 每次全量；先于 wave3 估值自算（fetch_total_shares_asof））
            'shares_xdxr': lambda dry: XdxrShareManager(cm).execute(resume=False, dry_run=dry),
            # F15（方案 V1.0 §F15，2026-11-18 用户拍板）：macro/option 入盘后编排，
            # 消除静默停更（macro 曾停 26 天、option 停 2 个交易日无人知）
            'macro': lambda dry: MacroManager(cm).execute(dry_run=dry),
            'option': lambda dry: OptionManager(cm).execute(trade_date=as_of, dry_run=dry),
        }

    # ---------- 一键模式：内置日K ----------

    def _run_margin_sync(self, dry_run: bool, as_of: str) -> Dict[str, Any]:
        """T-01 两融双窗口调度：默认采 _margin_target（T-1）；当次日 >= 09:00 或周末追赶
        且 as_of 至少一所已到发布窗口时，同时确认 prev 齐全并补采 as_of（沪市次日可落库、
        深市未到期记 NOT_DUE，不再漏采 12-04 沪市）。"""
        from .margin_manager import MarginManager
        prev_target = getattr(self, '_margin_target', None) or as_of
        explicit_flag = bool(getattr(self, '_margin_target', None))
        mgr = MarginManager(self.config_manager)
        if not getattr(self, '_margin_include_as_of', False) or prev_target == as_of:
            return mgr.execute(trade_date=prev_target, dry_run=dry_run,
                               explicit_date=explicit_flag)

        # 检查 prev_target 是否沪深双所均已落库；缺任意一所则先补 prev_target
        prev_res: Optional[Dict[str, Any]] = None
        need_prev = True
        try:
            cnts = self.db.fetch_margin_row_counts_by_exchange(prev_target) or {}
            if int(cnts.get('sse') or 0) > 0 and int(cnts.get('szse') or 0) > 0:
                need_prev = False
        except Exception:
            need_prev = True
        if need_prev:
            prev_res = mgr.execute(trade_date=prev_target, dry_run=dry_run,
                                   explicit_date=True)
        as_of_res = mgr.execute(trade_date=as_of, dry_run=dry_run, explicit_date=True)
        if prev_res is None:
            return as_of_res
        # 合并 prev_target 与 as_of 两次采集结果（以 as_of 的 sub_counts/not_due 为主）
        merged = dict(as_of_res)
        p_stats = prev_res.get('stats') or {}
        a_stats = dict(as_of_res.get('stats') or {})
        a_stats['rows'] = int(p_stats.get('rows') or 0) + int(a_stats.get('rows') or 0)
        a_stats['prev_target'] = prev_target
        a_stats['prev_rows'] = int(p_stats.get('rows') or 0)
        merged['stats'] = a_stats
        merged['errors'] = list(prev_res.get('errors') or []) + list(as_of_res.get('errors') or [])
        merged['blocked'] = bool(prev_res.get('blocked') or as_of_res.get('blocked'))
        merged['success'] = bool(as_of_res.get('success') or prev_res.get('success')) and not merged['blocked']
        if as_of_res.get('partial') or prev_res.get('partial'):
            merged['partial'] = True
        return merged

    def _run_kline_sync(self, dry_run: bool,
                        trade_date: Optional[str] = None) -> Dict[str, Any]:
        """全市场日K增量（sync-review-all 内置）：缺省当日，指定 trade_date 时回补该
        交易日；把 SyncManager 顶层返回（db_rows/records/failed_stocks）重塑为编排器
        源契约（stats.rows）"""
        if dry_run:
            return {'success': False, 'skipped_dry_run': True, 'stats': {'rows': 0},
                    'errors': [], 'blocked': False}
        from .sync_manager import SyncManager
        # 日常一键模式（未显式指定历史 --as-of）走逐股高水位增量（自动跳过退市/北交老码、
        # 自动追补落后多日缺口）；显式 --as-of 回补模式维持单日显式区间语义
        use_watermark = not getattr(self, '_as_of_explicit', True)
        raw = SyncManager(self.config_manager).sync_kline_day(
            init_mode=False,
            start_date=None if use_watermark else trade_date,
            end_date=None if use_watermark else trade_date,
            save_to_csv=True, save_to_db=True)
        stats = {'rows': int(raw.get('db_rows') or raw.get('records') or 0)}
        errors = list(raw.get('errors') or [])
        failed = int(raw.get('failed_stocks') or 0)
        if failed:
            errors.append(f'{failed} 只个股同步失败（明细见日K报告）')
        return {'success': bool(raw.get('success')), 'stats': stats, 'errors': errors,
                'blocked': False, 'report_path': raw.get('report_path')}

    def _evaluate_kline_gate(self, as_of_str: Optional[str],
                             kline_entry: Optional[Dict[str, Any]],
                             dry_run: bool) -> tuple:
        """一键模式日K门控：kline 结果 + 行数阈值复检（防节假日/部分同步误放行）。
        dry_run 只记录不门控。返回 (ok, detail)。"""
        if dry_run:
            return True, 'dry-run：日K门控不生效'
        if kline_entry and kline_entry.get('status') != '成功':
            return False, (f'日K同步未成功（{kline_entry.get("detail") or kline_entry.get("status")}），'
                           f'日K依赖源跳过，可重跑本命令或先执行 sync-kline-day')
        ok, detail = self._check_kline_ready(as_of_str)
        if not ok:
            return False, f'日K行数校验未过（{detail}），日K依赖源跳过'
        return True, f'内置日K已同步：{detail}'

    # ---------- D01 作业记账与依赖检查 ----------

    @staticmethod
    def _check_dependency_cycles(deps: Dict[str, set]) -> List[str]:
        """源依赖图循环检测（T10）：DFS 三色标记，返回环描述（无环返回空）"""
        WHITE, GRAY, BLACK = 0, 1, 2
        color = {n: WHITE for n in deps}
        stack: List[str] = []
        cycles: List[str] = []

        def dfs(node: str) -> None:
            color[node] = GRAY
            stack.append(node)
            for nxt in sorted(deps.get(node, set())):
                if nxt not in deps:
                    continue  # 依赖声明外的源视为外部已满足（单源补跑语义）
                if color.get(nxt, WHITE) == GRAY:
                    ring = stack[stack.index(nxt):] + [nxt]
                    cycles.append(' → '.join(ring))
                elif color.get(nxt, WHITE) == WHITE:
                    dfs(nxt)
            stack.pop()
            color[node] = BLACK

        for n in sorted(deps):
            if color.get(n) == WHITE:
                dfs(n)
        return cycles

    def _collect_runtime_lineage(self, ctx: RunContext) -> Dict[str, Any]:
        """T-09：采样当前作业的代码/配置基线与会话级 root_run_id（失败兜底，不阻断采集）。"""
        import hashlib
        import json as _json
        import os as _os
        import subprocess as _sp

        root_run_id = _os.environ.get('STOCK_YUZH_ROOT_RUN_ID') or ctx.job_id
        try:
            cfg_hash = hashlib.md5(
                _json.dumps(self.config or {}, sort_keys=True, default=str).encode('utf-8')
            ).hexdigest()[:12]
        except Exception:
            cfg_hash = None
        git_commit = None
        git_dirty = None
        git_diff_stat = None
        try:
            repo_dir = str(Path(__file__).resolve().parents[3])
            r_head = _sp.run(
                ['git', 'rev-parse', '--short=12', 'HEAD'],
                cwd=repo_dir, capture_output=True, text=True, timeout=2,
            )
            if r_head.returncode == 0:
                git_commit = r_head.stdout.strip() or None
            r_st = _sp.run(
                ['git', 'status', '--porcelain'],
                cwd=repo_dir, capture_output=True, text=True, timeout=2,
            )
            if r_st.returncode == 0:
                changed = [ln for ln in r_st.stdout.splitlines() if ln.strip()]
                git_dirty = bool(changed)
                if changed:
                    git_diff_stat = f'{len(changed)} files modified'
        except Exception:
            pass
        return {
            'root_run_id': root_run_id,
            'config_hash': cfg_hash,
            'git_commit': git_commit,
            'git_dirty': git_dirty,
            'git_diff_stat': git_diff_stat,
        }

    def _account_job_start(self, ctx: RunContext, requested: List[str]) -> None:
        """创建 sync_job（RUNNING）。记账失败只告警，不影响采集主流程"""
        try:
            self.db.ensure_collection_tables()
            self.db.ensure_collection_retry_tables()
            lineage = self._collect_runtime_lineage(ctx)
            with self.db.get_connection() as conn:
                try:
                    self.db.create_job_tx(
                        conn, ctx.job_id, ctx.target_date, ctx.run_mode.value,
                        cutoff_at=ctx.cutoff_at, requested_sources=requested,
                        config_hash=lineage.get('config_hash'),
                        root_run_id=lineage.get('root_run_id'),
                        git_commit=lineage.get('git_commit'),
                        git_dirty=lineage.get('git_dirty'),
                        git_diff_stat=lineage.get('git_diff_stat'))
                except TypeError:
                    # 兼容未接收新参数的旧单测桩
                    self.db.create_job_tx(
                        conn, ctx.job_id, ctx.target_date, ctx.run_mode.value,
                        cutoff_at=ctx.cutoff_at, requested_sources=requested)
                conn.commit()
        except Exception as e:
            logger.warning(f'采集作业记账启动失败（不影响采集）: {e}')

    # ---------- v1.2 §4.1.2 单事务租约收尾（闭合 F2） ----------

    def settle_claimed_task(self, task: Dict[str, Any], settlement_kind: str,
                            error: Optional[str] = None,
                            delay_seconds: Optional[int] = None,
                            updated_scope: Optional[Dict[str, Any]] = None) -> str:
        """领取任务的单事务结算（先锁行验租约，再按结算类别销账）。

        供"跳过重跑 / 失败 / 风控"等无业务写入分支统一收口——替代散落的
        complete_retry(success=...) 独立短事务调用（F2：过期 worker 晚写拦截）。
        Returns:
            'DONE'/'REQUEUED'/'FAILED_MAX'/'PROGRESS_REQUEUED'/... 或 'STALE'
        """
        with self.db.get_connection() as conn:
            try:
                if self.db.verify_retry_lease_tx(conn, task['retry_id'],
                                                 task['lease_token']) is None:
                    conn.rollback()
                    return 'STALE'
                outcome = self.db.complete_retry_tx(
                    conn, task['retry_id'], task['lease_token'], settlement_kind,
                    error=error, delay_seconds=delay_seconds,
                    updated_scope=updated_scope)
                conn.commit()
                return outcome
            except Exception:
                conn.rollback()
                raise

    def finalize_source_run(self, task: Dict[str, Any], entry: Dict[str, Any],
                            *, dataset: str, market: str,
                            exchange: Optional[str], expected_date: str,
                            source_tag: Optional[str] = None,
                            settlement_kind: Optional[str] = None,
                            error: Optional[str] = None,
                            delay_seconds: Optional[int] = None,
                            sub_results: Optional[List[Dict[str, Any]]] = None) -> str:
        """补采执行器的统一收尾（技术方案 v1.2 §4.1.2，闭合 F2/F1）。

        单一数据库事务内依次执行：
        1. ``verify_retry_lease_tx``：FOR UPDATE 锁行校验 lease_token 与有效期
           ——失效（另一 worker 已重领/完成）立即回滚返回 'STALE'，本结果整批丢弃；
        2. 对主分区与全部子分区取 (dataset, partition_key) 事务级 advisory lock；
        3. 写作业账（create_job_tx）+ 分区验收行（upsert_partition_tx）+
           作业收尾（finish_job_tx）；
        4. 仅当分区状态达标（COMPLETE/CONFIRMED_EMPTY）才发布合格指针
           （accept_partition_current_tx）——PARTIAL/FAILED 绝不发指针（不变量 §3.1）；
        5. ``complete_retry_tx`` 按结算类别销账；
        6. 单次 commit 原子生效（中间任一步抛错整体回滚）。

        子分区（sub_results）：单所补采严格作用域隔离——只更新传入子分区的
        记录与指针，未列出的兄弟分区零触碰（F5 ④）。

        注：runner 业务行写入仍由 runner 自身事务先行完成（幂等 upsert，
        STALE 场景残留业务行被后续重跑吸收）；全量 stage 化（内存暂存 +
        finalize 统一落库）为后续迭代（§4.1.2 完整形态）。
        """
        from ..database.dao_collection_retry import (
            SETTLE_DONE, SETTLE_TRANSIENT_ERROR, SETTLE_NO_PROGRESS,
            SETTLE_WAIT_PUBLICATION,
        )
        spec = DATASET_REGISTRY.get(dataset)
        market = market or (spec.market if spec else 'CN')
        source_tag = source_tag or (spec.source if spec else dataset)
        pr = entry_to_partition_result(
            entry, dataset=dataset, market=market, target_date=expected_date,
            source=source_tag, exchange=exchange)
        job_id = new_id()
        pr.job_id = job_id

        # 结算类别推导（调用方显式传入优先）
        if settlement_kind is None:
            if entry.get('not_due'):
                settlement_kind = SETTLE_WAIT_PUBLICATION
            elif entry.get('status') == '成功':
                settlement_kind = SETTLE_DONE
            elif entry.get('status') == '失败':
                settlement_kind = SETTLE_TRANSIENT_ERROR
            else:  # 待补：数据滞后/部分完成 → 无进展停滞计数
                settlement_kind = SETTLE_NO_PROGRESS

        sub_prs: List[Dict[str, Any]] = []
        if sub_results:
            for sr in sub_results:
                sub_entry = {'source': dataset, 'label': sr.get('label') or dataset,
                             'status': sr.get('status') or entry.get('status'),
                             'rows': sr.get('rows') or 0,
                             'detail': sr.get('detail') or entry.get('detail') or ''}
                sub_pr = entry_to_partition_result(
                    sub_entry, dataset=dataset, market=market,
                    target_date=expected_date, source=source_tag,
                    exchange=sr.get('exchange') or exchange,
                    sub_dataset=sr.get('sub_dataset'))
                sub_pr.job_id = job_id
                sub_prs.append(sub_pr)

        with self.db.get_connection() as conn:
            try:
                # 1) 租约前置校验（STALE 立即回滚丢弃）
                if self.db.verify_retry_lease_tx(conn, task['retry_id'],
                                                 task['lease_token']) is None:
                    conn.rollback()
                    return 'STALE'
                with conn.cursor() as cursor:
                    # 2) 主分区 + 子分区 advisory lock（与 apply_partition 同款）
                    cursor.execute(
                        "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))",
                        (dataset, pr.partition_key))
                    for sub_pr in sub_prs:
                        cursor.execute(
                            "SELECT pg_advisory_xact_lock(hashtext(%s), hashtext(%s))",
                            (dataset, sub_pr.partition_key))
                # 3) 作业账 + 分区验收行
                self.db.create_job_tx(conn, job_id, expected_date,
                                      RunMode.BACKFILL.value,
                                      parent_job_id=task.get('parent_job_id'),
                                      requested_sources=[dataset])
                self.db.upsert_partition_tx(conn, pr.to_row(job_id))
                for sub_pr in sub_prs:
                    self.db.upsert_partition_tx(conn, sub_pr.to_row(job_id))
                all_status = [pr.status.value] + [s.status.value for s in sub_prs]
                job_status = 'FAILED' if 'FAILED' in all_status else (
                    'SUCCEEDED' if all(s in ('COMPLETE', 'CONFIRMED_EMPTY')
                                       for s in all_status) else 'PARTIAL')
                self.db.finish_job_tx(conn, job_id, job_status)
                # 4) 合格指针发布（仅达标子项；不变量：PARTIAL 严禁发指针）
                if pr.status.value in ('COMPLETE', 'CONFIRMED_EMPTY'):
                    self.db.accept_partition_current_tx(
                        conn, dataset, pr.partition_key, expected_date, job_id,
                        pr.status.value, source=source_tag)
                for sub_pr in sub_prs:
                    if sub_pr.status.value in ('COMPLETE', 'CONFIRMED_EMPTY'):
                        self.db.accept_partition_current_tx(
                            conn, dataset, sub_pr.partition_key, expected_date,
                            job_id, sub_pr.status.value, source=source_tag)
                # 5) 四分法结算销账
                outcome = self.db.complete_retry_tx(
                    conn, task['retry_id'], task['lease_token'], settlement_kind,
                    error=error, delay_seconds=delay_seconds)
                # 6) 单次提交
                conn.commit()
                self._last_finalize = {
                    'job_id': job_id, 'outcome': outcome,
                    'status': pr.status.value, 'rows': entry.get('rows') or 0,
                    'sub_outcomes': [
                        {'partition_key': s.partition_key,
                         'status': s.status.value} for s in sub_prs],
                }
                return outcome
            except Exception:
                conn.rollback()
                raise

    def _derive_execution_status(self, summary: List[Dict[str, Any]]) -> tuple:
        """分层状态推导（技术方案 §6.1：完整执行 0 / 失败 1 / 部分完成 3）。

        NOT_DUE 类"跳过"不算失败；NOT_APPLICABLE（未注册等）不进应到分母。
        返回 (execution_status: '0'|'1'|'3', data_readiness: {source: status})。"""
        data_readiness: Dict[str, str] = {}
        hard_bad = 0
        effective = 0
        degraded_sources: set = set()
        for e in summary:
            name = e['source']
            status_raw = e['status']
            if status_raw == '成功':
                pr_status = PartitionStatus.COMPLETE if (e.get('rows') or 0) > 0 \
                    else PartitionStatus.CONFIRMED_EMPTY
            elif status_raw == '失败':
                pr_status = PartitionStatus.FAILED
            elif status_raw == '待补':
                pr_status = PartitionStatus.PARTIAL
            elif e.get('not_due'):
                pr_status = PartitionStatus.NOT_DUE
            else:  # 跳过
                detail_l = e.get('detail') or ''
                pr_status = PartitionStatus.BLOCKED if ('日K' in detail_l or '门控' in detail_l
                                                        or '依赖' in detail_l) \
                    else PartitionStatus.NOT_APPLICABLE
            data_readiness[name] = pr_status.value
            # v1.2 §4.1.1 退出码解耦：已知降级项 data_readiness 如实 PARTIAL，
            # 但不触发主作业部分完成退出码（复审期策略见 derive_execution_status 辅助）
            quality = e.get('quality') or {}
            is_degraded = (pr_status == PartitionStatus.PARTIAL
                           and quality.get('level') == 'KNOWN_DEGRADED')
            if is_degraded:
                degraded_sources.add(name)
            if pr_status in (PartitionStatus.COMPLETE, PartitionStatus.CONFIRMED_EMPTY):
                effective += 1
            if pr_status in (PartitionStatus.FAILED, PartitionStatus.BLOCKED):
                hard_bad += 1
        # §6.1 退出码语义：完整执行 0（无失败且无部分）、失败 1（无完整成功源且无 NOT_DUE）、
        # 部分完成 3（有完整成功源但也存在失败/部分）
        not_due_cnt = sum(1 for v in data_readiness.values()
                          if v == PartitionStatus.NOT_DUE.value)
        partial_blocking = any(
            v == PartitionStatus.PARTIAL.value and name not in degraded_sources
            for name, v in data_readiness.items())
        if effective == 0 and not (not_due_cnt > 0 and hard_bad == 0
                                   and not partial_blocking):
            execution_status = '1'
        elif hard_bad or partial_blocking:
            execution_status = '3'
        else:
            execution_status = '0'
        return execution_status, data_readiness

    def _account_job_finish(self, ctx: RunContext, summary: List[Dict[str, Any]],
                            execution_status: str,
                            data_readiness: Dict[str, str],
                            result: Dict[str, Any]) -> None:
        """逐源写 sync_partition + finish_job + 登记/合并补采待办（单事务）。

        批次3（方案 V1.1 §5.1）：登记分区结果与新待办用同一事务；"待补/失败"的源
        登记补采任务（风控急停/失败 → 冷却后可试；数据日滞后 → 短间隔重试），
        交易所系源同步登记域冷却。交接失败时主程序明确报告失败（§5.1），
        保留原作业范围以便重建。"""
        if not ctx.job_id:
            return
        try:
            partition_rows = []
            for e in summary:
                name = e['source']
                spec = DATASET_REGISTRY.get(name)
                market = spec.market if spec else 'CN'
                exchange = spec.exchanges[0] if (spec and len(spec.exchanges) == 1) else None
                expected_date = ctx.target_date
                try:  # 应到日按源期望计算（两融 T-1 等）；查日历失败回退目标日
                    exp = expected_partition(ctx, name, db=self.db, config=self.config)
                    if exp.get('expected_date'):
                        expected_date = exp['expected_date']
                except Exception:
                    pass
                source_tag = spec.source if spec else name
                # §2.2：margin 分 sse/szse（detail）、option 分 risk/stats 子项——
                # 每个子项独立 PartitionResult/分区键/发布指针；其余源单行记账
                for sub_entry, exchange_i, sub_i in \
                        self._expand_sub_entries(name, e):
                    pr = entry_to_partition_result(
                        sub_entry, dataset=name, market=market,
                        target_date=expected_date, source=source_tag,
                        exchange=exchange_i, sub_dataset=sub_i)
                    pr.job_id = ctx.job_id
                    partition_rows.append((pr, sub_entry, expected_date))
            job_status = {'0': 'SUCCEEDED', '3': 'PARTIAL', '1': 'FAILED'} \
                .get(execution_status, 'FAILED')
            now = datetime.now(timezone.utc)
            with self.db.get_connection() as conn:
                for pr, e, expected_date in partition_rows:
                    self.db.upsert_partition_tx(conn, pr.to_row(ctx.job_id))
                    # §3.1 批次 A：COMPLETE/CONFIRMED_EMPTY 子项同步更新逻辑分区
                    # 发布指针（首达 COALESCE 固定；PARTIAL/FAILED 只记台账不动指针）
                    if pr.status.value in ('COMPLETE', 'CONFIRMED_EMPTY'):
                        self.db.accept_partition_current_tx(
                            conn, dataset=pr.dataset, partition_key=pr.partition_key,
                            business_date=expected_date, job_id=ctx.job_id,
                            status=pr.status.value, source=pr.source,
                            revision_id=pr.revision_id, first_daily=True)
                    # 批次3 + T-01：同事务登记补采待办（待补/失败子项；NOT_DUE 子项登记到点自动补采）
                    # §2.2 子项粒度待办键（margin 缺哪所补哪所、option 缺哪表补哪表）
                    if e.get('not_due') and not ctx.dry_run:
                        retry_at = now + timedelta(seconds=self.lag_retry_delay_seconds)
                        due_iso = e.get('not_due_until')
                        if due_iso:
                            try:
                                parsed_due = datetime.fromisoformat(str(due_iso))
                                if parsed_due.tzinfo is None:
                                    parsed_due = parsed_due.replace(tzinfo=timezone.utc)
                                retry_at = parsed_due.astimezone(timezone.utc) + timedelta(minutes=5)
                            except Exception:
                                pass
                        self.db.register_retry_tx(
                            conn,
                            dataset=e['source'],
                            source=e['source'],
                            target_date=expected_date or ctx.target_date,
                            market=pr.market,
                            partition_key=pr.partition_key,
                            action='SOURCE_RETRY',
                            reason='NOT_PUBLISHED_YET',
                            missing_scope={'detail': e.get('detail'),
                                           'not_due_until': due_iso,
                                           'rows': 0},
                            domain=domain_for_source(e['source']),
                            retry_at=retry_at,
                            parent_job_id=ctx.job_id,
                            last_error=(e.get('detail') or '')[:500])
                    elif e.get('status') in ('待补', '失败') and not ctx.dry_run:
                        # 结构化 kind 优先（限流方案 §1）；'风控' 子串仅迁移期回退
                        kind = e.get('blocked_kind')
                        is_blocked = bool(kind) or '风控' in (e.get('detail') or '')
                        # 400/bad_request：端点诊断暂停，不触发全域频控统计（方案 §1 表）
                        rate_limited = is_blocked and kind != KIND_BAD_REQUEST
                        reason = ('RATE_LIMITED' if rate_limited
                                  else ('SOURCE_STALE' if e['status'] == '待补'
                                        else 'REQUEST_FAILED'))
                        cooldown_hint = int(e.get('cooldown_hint') or 0)
                        delay = self.cooldown_seconds if (rate_limited
                                                          or e['status'] == '失败') \
                            else self.lag_retry_delay_seconds
                        if rate_limited and cooldown_hint:
                            delay = max(delay, cooldown_hint)  # 尊重 Retry-After 提示
                        domain = domain_for_source(e['source'])
                        if rate_limited and e.get('blocked_host'):
                            # 按实际被拒主机登记（szse/sse/cninfo_query/...），兼容旧源级映射
                            domain = domain_for_host(e['blocked_host']) or domain
                        self.db.register_retry_tx(
                            conn,
                            dataset=e['source'],
                            source=e['source'],
                            target_date=expected_date or ctx.target_date,
                            market=pr.market,
                            partition_key=pr.partition_key,
                            action='SOURCE_RETRY',
                            reason=reason,
                            missing_scope={'detail': e.get('detail'),
                                           'rows': e.get('rows', 0)},
                            domain=domain,
                            retry_at=now + timedelta(seconds=delay),
                            parent_job_id=ctx.job_id,
                            last_error=(e.get('detail') or '')[:500])
                        # 域冷却：同步登记（主流程/补采共用互斥与冷却）
                        if domain and rate_limited:
                            self.db.register_domain_cooldown_tx(
                                conn, domain,
                                now + timedelta(seconds=max(self.cooldown_seconds,
                                                            cooldown_hint)),
                                reason=f"{e['source']} 风控急停: {(e.get('detail') or '')[:200]}")
                self.db.finish_job_tx(
                    conn, ctx.job_id, job_status, execution_status=execution_status,
                    data_readiness=data_readiness,
                    result_summary={
                        'duration': result.get('duration'),
                        'success': bool(result.get('success')),
                        'freshness_red': result.get('freshness_red') or [],
                        'kline_check': result.get('kline_check'),
                    })
                conn.commit()
            logger.info(f'采集作业记账完成: job_id={ctx.job_id} status={job_status} '
                        f'partitions={len(partition_rows)}')
        except Exception as e:
            # 批次3（§5.1）：交接写入失败时主程序明确报告失败，保留原作业范围以便重建
            logger.exception(f'采集作业记账收尾失败: {e}')
            result['errors'].append(
                f'持久化交接失败（分区/补采待办未落库，请用本报告范围重建待办）: {e}')
            result['handoff_failed'] = True

    # ---------- 工具 ----------

    @staticmethod
    def _expand_sub_entries(name: str, e: Dict[str, Any]) -> List[tuple]:
        """单源 summary entry → (子项 entry, exchange, sub_dataset) 列表（§2.2）。

        - margin → sse/szse 各一行（sub='detail'），行数取 sub_counts；
          该市场无数据且源整体成功 → 子项标"待补"（未发布 ≠ 已确认空）；
        - option → risk/stats 各一行（exchange=sse）；
        - 其他源/无子项计数的源 → 单行原样（exchange 传 None 由调用方决定）。
        """
        sc = e.get('sub_counts') or {}

        def _sub(rows_n: int, exchange: str, sub: str,
                 zero_detail: str) -> tuple:
            se = dict(e)
            se['rows'] = rows_n
            if rows_n > 0:
                se['status'] = '成功'
            elif e.get('status') == '成功':
                se['status'] = '待补'
                se['detail'] = zero_detail
            return (se, exchange, sub)

        if name == 'margin' and ('szse_rows' in sc or 'sse_rows' in sc):
            not_due = sc.get('not_due_exchanges') or {}
            out_m = []
            for ex_k, row_k, label in (('szse', 'szse_rows', '深市'), ('sse', 'sse_rows', '沪市')):
                rows_n = int(sc.get(row_k) or 0)
                if rows_n == 0 and ex_k in not_due:
                    se = dict(e)
                    se['rows'] = 0
                    se['status'] = '跳过'
                    se['not_due'] = True
                    se['not_due_until'] = not_due[ex_k]
                    se['detail'] = f'{label}两融尚未到发布窗口（预计 {not_due[ex_k]}）'
                    out_m.append((se, ex_k, 'detail'))
                else:
                    out_m.append(_sub(rows_n, ex_k, 'detail',
                                      f'{label}两融当日无数据（未发布或无记录）'))
            return out_m
        if name == 'etf_scale' and ('szse_rows' in sc or 'sse_rows' in sc
                                    or 'szse_status' in sc or 'sse_status' in sc):
            # v1.2 §4.3（闭合 F5）：子项验收消费管理器证据——date_verified +
            # pagination_closed 双达标才记"成功"；单所补采时未执行交易所的键
            # 不存在 → 不生成该所子项（严格作用域隔离，零触碰零指针）
            out_e = []
            for ex_k, row_k, st_k, dv_k, pc_k, sd_k, label in (
                    ('sse', 'sse_rows', 'sse_status', 'sse_date_verified',
                     'sse_pagination_closed', 'sse_source_business_date', '沪市'),
                    ('szse', 'szse_rows', 'szse_status', 'szse_date_verified',
                     'szse_pagination_closed', 'szse_source_business_date', '深市')):
                if (row_k not in sc and st_k not in sc):
                    continue    # 单所隔离：本轮未执行的交易所不产生子项
                rows_n = int(sc.get(row_k) or 0)
                st = str(sc.get(st_k) or '')
                dv = bool(sc.get(dv_k))
                pc = bool(sc.get(pc_k))
                se = dict(e)
                se['rows'] = rows_n
                if st == '成功' and rows_n > 0 and dv and pc:
                    se['status'] = '成功'
                elif st == '成功' and rows_n > 0 and not (dv and pc):
                    se['status'] = '待补'
                    se['detail'] = (f'{label} ETF 验收未过（date_verified={dv}, '
                                    f'pagination_closed={pc}）——正行数不再等于成功')
                elif e.get('status') == '成功' or rows_n > 0:
                    se['status'] = '待补'
                    se['detail'] = (f'{label} ETF 份额当日无数据/断连/验收未过'
                                    f'（status={st or "无"}, rows={rows_n}, '
                                    f'date_verified={dv}, pagination_closed={pc}）')
                else:
                    se['status'] = e.get('status') or '待补'
                out_e.append((se, ex_k, 'scale'))
            return out_e
        if name == 'industry' and 'cnindex_gap' in sc:
            # v1.2 §4.4（闭合 F11 状态吞没）：国证独立子项——404/异常独立记账，
            # 独立指针与待办，新浪主口径成功不再掩盖国证缺口
            se = dict(e)
            if sc.get('cnindex_gap'):
                se['rows'] = 0
                se['status'] = '待补'
                verdict = sc.get('cnindex_404_verdict')
                se['detail'] = ('国证一级快照待补'
                                f'（404 诊断 {verdict or "未知"}）；'
                                '新浪/申万主口径不受影响，待办已按 cnindex_level1 精确登记')
            else:
                se['rows'] = int(sc.get('cnindex_codes') or 0)
                se['status'] = '成功' if (e.get('status') == '成功'
                                          and se['rows'] > 0) else '待补'
                if se['status'] == '待补':
                    se['detail'] = '国证一级快照当日无数据（未发布或采集异常）'
            return [(se, None, 'cnindex_level1')]
        if name == 'option' and ('risk_rows' in sc or 'stats_rows' in sc):
            return [
                _sub(int(sc.get('risk_rows') or 0), 'sse', 'risk',
                     '期权风险指标当日无数据（未发布或非交易日）'),
                _sub(int(sc.get('stats_rows') or 0), 'sse', 'stats',
                     '期权逐标的统计当日无数据（未发布或非交易日）'),
            ]
        return [(e, None, None)]

    @staticmethod
    def _parse_sources(sources: Optional[str]) -> List[str]:
        if not sources or sources.strip() == 'all':
            return list(DEFAULT_SOURCES)
        names = [s.strip() for s in sources.split(',') if s.strip()]
        unknown = [n for n in names if n not in ALL_SOURCES]
        if unknown:
            raise ValueError(f'未知源名: {unknown}（可用: {ALL_SOURCES}）')
        return names

    @staticmethod
    def _parse_as_of(as_of: Optional[str]) -> date:
        if not as_of:
            return date.today()
        return datetime.strptime(str(as_of).replace('-', '')[:8], '%Y%m%d').date()

    def _check_kline_ready(self, as_of: str) -> tuple:
        """当日 his_kline_day 是否已同步：与上一已同步交易日行数动态对比。

        基准取 base_stock_info 全量表会误判——全量表含长期停牌股（实测 5559 基数中
        347 只无当日数据，94% 触发误报，见问题记录 P-06）。现口径：当日行数 >3000
        且 ≥ 上一交易日实际行数的 80%。

        F9（数据采集链路风险修复方案 V1.0）：阈值参数化并增加绝对差约束——11-17 实测
        4873/5571=87.5% 通过旧 80% 阈值，697 只静默漏采向下游扩散（资金流子集缩小）。
        新口径：rows > min_rows 且 rows ≥ prev×min_ratio 且 |rows-prev| ≤ max_abs_diff。
        大面积真实停牌日可能误拦——门控失败文案附处置提示（--sources 排除或临时调阈值）。
        配置：review_sync.kline_gate_min_rows（默认 3000）/ kline_gate_min_ratio（默认
        0.95）/ kline_gate_max_abs_diff（默认 300）。
        """
        try:
            review_cfg = (self.config.get('review_sync', {}) or {})
            min_rows = int(review_cfg.get('kline_gate_min_rows', 3000) or 3000)
            min_ratio = float(review_cfg.get('kline_gate_min_ratio', 0.95) or 0.95)
            max_abs_diff = int(review_cfg.get('kline_gate_max_abs_diff', 300) or 300)
            kline_rows = self.db.execute_query(
                "SELECT COUNT(*) AS n FROM his_kline_day WHERE trade_date = %s", (as_of,))[0]['n']
            # 只用达到完整日门槛的上一交易日作基数。历史中断可能留下几十行
            # 残缺日，直接 MAX(trade_date) 会把正常收盘日误判为大幅漏采。
            prev_res = self.db.execute_query("""
                SELECT trade_date, COUNT(*) AS n
                FROM his_kline_day
                WHERE trade_date < %s
                GROUP BY trade_date
                HAVING COUNT(*) >= %s
                ORDER BY trade_date DESC
                LIMIT 1
            """, (as_of, min_rows))
            if not prev_res:
                # 没有完整历史时保留小样本/老库的退化行为。
                prev_res = self.db.execute_query("""
                    SELECT trade_date, COUNT(*) AS n
                    FROM his_kline_day
                    WHERE trade_date = (SELECT MAX(trade_date)
                                        FROM his_kline_day WHERE trade_date < %s)
                    GROUP BY trade_date
                """, (as_of,))
            prev_date = prev_res[0].get('trade_date', '无') if prev_res else '无'
            prev_rows = int(prev_res[0].get('n') or 0) if prev_res else 0
            detail = (f'当日K行数 {kline_rows}，上一完整交易日({prev_date}) {prev_rows}'
                      f'（阈值: >{min_rows} 且 ≥{min_ratio:.0%} 且 |差|≤{max_abs_diff}）')
            ok = (kline_rows > min_rows and prev_rows > 0
                  and kline_rows >= prev_rows * min_ratio
                  and abs(kline_rows - prev_rows) <= max_abs_diff)
            if not ok:
                detail += ('（门控未过：若为大面积真实停牌/缩量日，可用 --sources 排除日K依赖源'
                           '或临时调高 review_sync.kline_gate_* 阈值）')
            return ok, detail
        except Exception as e:
            return False, f'日K前置校验失败: {e}'

    @staticmethod
    def _is_blocked(src_result: Any) -> bool:
        return isinstance(src_result, dict) and bool(src_result.get('blocked'))

    def _fill_entry(self, entry: Dict[str, Any], src_result: Any) -> None:
        if not isinstance(src_result, dict):
            entry['status'] = '失败'
            entry['detail'] = '无效返回值'
            return
        if src_result.get('skipped_dry_run'):
            entry['status'] = '跳过'
            entry['detail'] = 'dry-run 跳过日K同步'
            return
        if src_result.get('skipped_disabled'):
            entry['status'] = '待补'
            entry['detail'] = '; '.join(src_result.get('errors') or []) or '配置停用'
            return
        if src_result.get('not_due'):
            entry['status'] = '跳过'
            entry['not_due'] = True
            entry['detail'] = '; '.join(src_result.get('errors') or []) or '尚未到发布窗口'
            return
        if src_result.get('partial'):
            # T-02/T-03/T-04：部分完成状态独立保留已入库行数，不记为全败 0 行或假成功
            entry['status'] = '待补'
        elif src_result.get('success'):
            entry['status'] = '成功'
        elif src_result.get('errors'):
            entry['status'] = '失败'
        else:
            # 无 errors 但不成功：区分"真无数据"与"个股级失败被清空"（见问题记录 P-09）
            failed_n = len((src_result.get('stats') or {}).get('failed') or [])
            entry['status'] = '失败' if failed_n else '待补'
        stats = src_result.get('stats') or {}
        entry['rows'] = stats.get('rows') or stats.get('records') or 0
        # v1.2 §4.2.3：新闻永久缺口持续展示（has_unrecoverable_gap → PARTIAL 但不自动重试）
        if isinstance(src_result, dict) and src_result.get('has_unrecoverable_gap'):
            entry['has_unrecoverable_gap'] = True
        # §2.2 + T-04 按子项记账：margin 分沪深、etf_scale 分沪深、option 分 risk/stats
        sub_counts = {}
        for k in ('szse_rows', 'sse_rows', 'risk_rows', 'stats_rows',
                  'not_due_exchanges', 'sse_max_date', 'szse_max_date',
                  'sse_status', 'szse_status',
                  'sse_date_verified', 'szse_date_verified',
                  'sse_pagination_closed', 'szse_pagination_closed',
                  'sse_source_business_date', 'szse_source_business_date',
                  'cnindex_gap', 'cnindex_404_verdict', 'cnindex_codes'):
            if stats.get(k) is not None:
                sub_counts[k] = stats[k]
        for k in ('szse_source', 'sse_source'):
            if stats.get(k):
                sub_counts[k] = stats[k]
        if sub_counts:
            entry['sub_counts'] = sub_counts

        # F2 + T-04：数据日校验对齐本次任务目标业务日 expected_date（历史回补 12-03 时
        # 比对 20261203 而非全局最新 20261204，消除历史目标误判滞后）
        data_date_max = stats.get('data_date_max')
        if entry['status'] == '成功' and data_date_max:
            try:
                if bool((self.config.get('review_sync', {}) or {})
                        .get('data_date_check_enabled', True)):
                    from .review_common import latest_closed_trade_date
                    src_name = entry.get('source') or ''
                    exp_map = getattr(self, '_expected_dates_by_source', None) or {}
                    target_compact = (
                        exp_map.get(src_name)
                        or getattr(self, '_current_as_of', None)
                        or latest_closed_trade_date(self.db)
                    )
                    base_compact = str(target_compact).replace('-', '')
                    if str(data_date_max) < base_compact:
                        lag = (int(base_compact[:4]) - int(str(data_date_max)[:4])) * 371 \
                            + (int(base_compact[4:6]) - int(str(data_date_max)[4:6])) * 31 \
                            + (int(base_compact[6:8]) - int(str(data_date_max)[6:8]))
                        entry['status'] = '待补'
                        entry['detail'] = (f"数据日滞后：入库最大 {data_date_max} < "
                                           f"目标业务日 {base_compact}（源成功但无目标日数据）")
                        entry['data_lag_days'] = lag
            except Exception as e:
                logger.warning(f"F2 数据日校验异常（按成功处理）: {e}")

        detail_errors = '; '.join((src_result.get('errors') or [])[:2])
        failed_n = len((stats.get('failed') or []))
        # D01（技术方案 §6.1）：警告、错误等 detail 为累积列表语义——此前末段赋值
        # 会覆盖 F2 已写入的"数据日滞后"原因（问题确认：detail_errors 为空且无
        # 个股失败时 detail 被清空），改为追加不覆盖
        extra: List[str] = []
        if failed_n and not detail_errors:
            extra.append(f'{failed_n} 只失败（明细见该源报告/manifest）')
        elif detail_errors:
            extra.append(detail_errors)
        if extra:
            existing = entry['detail'] or ''
            entry['detail'] = '；'.join([d for d in (existing, *extra) if d])
        if src_result.get('report_path'):
            entry['report_path'] = src_result['report_path']

    def _write_report(self, result: Dict[str, Any], started: datetime) -> Optional[str]:
        lines = [
            f"- 数据日期：{result['as_of']}；全程耗时 {result.get('duration', 0) / 60:.1f} 分钟",
        ]
        if result.get('kline_check'):
            lines.append(f"- 日K前置校验：{result['kline_check']}")
        lines.append('')
        lines.append('| 源 | 状态 | 行数 | 耗时(s) | 摘要 |')
        lines.append('|---|---|---|---|---|')
        for e in result['summary']:
            lines.append(f"| {e['label']} | {e['status']} | {e['rows']} | "
                         f"{e['duration']} | {e['detail'] or '-'} |")
        if result.get('reconcile'):
            rc = result['reconcile']
            lines.append('')
            lines.append(
                f"- 盘后自动对账：{'✓ 清零' if rc.get('clean') else '⚠ 存在残余缺口'}"
                f"（耗时 {rc.get('duration', 0)}s，报告 {rc.get('report_path') or '-'}）"
            )
        if result.get('freshness_red'):
            lines.append('')
            lines.append(f"**数据新鲜度红灯（{len(result['freshness_red'])} 项）**："
                         + ', '.join(result['freshness_red'])
                         + f"——详见 {result.get('freshness_report_path', 'freshness_check_report')}")
        if result['errors']:
            lines.append('')
            for err in result['errors']:
                lines.append(f"- 错误：{err}")
        exec_status = str(result.get('execution_status') or '')
        report_status = {'0': '完成', '3': '部分完成', '1': '失败'}.get(
            exec_status, '完成' if result.get('success') else '失败')
        return write_review_report('每日复盘数据采集编排报告', 'review_orchestrator_report',
                                   report_status, lines, result.get('duration'))
