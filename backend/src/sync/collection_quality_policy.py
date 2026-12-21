"""子分区质量策略（2026-12-08 盘后采集优化技术方案 v1.2 §4.1.1，任务 RA-1209-0710）

闭合 F1：已知降级保持 ``PARTIAL`` 不发 ``COMPLETE`` 指针，靠源策略免高频重试并
保留低频复核；闭合 F4：四分法重试预算的结算类别判定。

本模块是纯策略层（无 IO、无数据库连接），供各 manager / 编排器统一引用：

- :class:`SubPartitionOutcome`：单子分区（交易所×子数据集×目标期）的验收输入；
- :func:`evaluate_sub_partition`：唯一裁决入口，输出分区状态 + 待办结算类别；
- 结算类别 :class:`SettlementKind`：与 ``complete_retry_tx`` 四分法预算一一对应。

总体架构不变量（技术方案 §3）：

1. ``COMPLETE`` 指针纯洁性——准入 ``COMPLETE`` 是充要条件判定，任何一项不满足
   均不得发布合格指针；
2. 已知降级（``known_degraded=True``）分区状态恒为 ``PARTIAL``，绝不发布
   ``COMPLETE`` 指针，仅以低频健康复核保持可自动转正的通道。
"""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
from enum import Enum
from typing import Any, Dict, List, Optional, Tuple

from .collection_contracts import (
    PartitionStatus,
    REASON_CHANNEL_LAGGING,
    REASON_DATE_UNVERIFIED,
    REASON_KNOWN_DEGRADED,
    REASON_MISSING_PAGE,
    REASON_NOT_PUBLISHED_YET,
    REASON_REQUEST_FAILED,
    REASON_SOURCE_STALE,
    REASON_UNRECOVERABLE_GAP,
    REASON_RATE_LIMITED,
    REASON_UPSTREAM_BLOCKED,
)


class SettlementKind(str, Enum):
    """补采待办结算类别（技术方案 §4.1.3 四分法重试预算）。

    - ``DONE``：目标期验收完成（或确认空），待办销账；
    - ``PROGRESS``：本轮有实质推进但未闭合（如新闻断档推进上界），不扣错误额度；
    - ``WAIT_PUBLICATION``：未到官方发布时点（NOT_DUE），不扣错误额度；
    - ``DEGRADED_PROBE``：已知降级项低频健康复核，不扣错误额度；
    - ``TRANSIENT_ERROR``：暂时性错误，扣错误额度并退避重排；
    - ``NO_PROGRESS``：无进展停滞，扣错误额度并记停滞计数。
    """

    DONE = 'DONE'
    PROGRESS = 'PROGRESS'
    WAIT_PUBLICATION = 'WAIT_PUBLICATION'
    DEGRADED_PROBE = 'DEGRADED_PROBE'
    TRANSIENT_ERROR = 'TRANSIENT_ERROR'
    NO_PROGRESS = 'NO_PROGRESS'


@dataclass
class SubPartitionOutcome:
    """单子分区验收输入（技术方案 §4.1.1 契约）。

    一个源（如 ETF 份额）可产出多个子分区（sse/szse）；每个子分区独立裁决，
    独立发布指针、独立结算待办，互不覆盖。
    """

    exchange: Optional[str]
    sub_dataset: Optional[str]
    expected_date: Optional[str]          # 目标日 YYYYMMDD 或目标统计期 YYYYMM
    source_business_date: Optional[str]   # 经源响应校验的真实日期/统计期
    date_verified: bool                   # 源响应是否携带可验证日期证据
    pagination_closed: bool               # 分页/全集是否闭合（单次不分页源为 True）
    processed_rows: int
    target_rows: int
    expected_min_count: Optional[int] = None
    execution_ok: bool = True
    blocked: bool = False                 # 上游风控/不可用（BLOCKED 而非 FAILED）
    empty_confirmed: bool = False
    not_due_until: Optional[datetime] = None
    known_degraded: bool = False          # 仅限策略表显式声明的辅助源长期受限项
    degraded_probe_hours: int = 24        # 已知降级项的低频健康复核周期
    degraded_review_until: Optional[str] = None
    has_unrecoverable_gap: bool = False   # 存在已封顶永久缺口（如新闻滑出窗口）
    progress_made: bool = False           # 本轮有实质推进（未闭合，PROGRESS 结算）
    reason_codes: List[str] = field(default_factory=list)
    quality: Dict[str, Any] = field(default_factory=dict)
    error_detail: Optional[str] = None


def evaluate_sub_partition(outcome: SubPartitionOutcome,
                           as_of: Optional[datetime] = None
                           ) -> Tuple[PartitionStatus, SettlementKind, Dict[str, Any]]:
    """子分区唯一裁决入口（技术方案 §4.1.1 判定规则，闭合 F1）。

    Returns:
        (PartitionStatus, SettlementKind, quality) 三元组；
        ``quality`` 为建议写入分区 quality 字段的标注。

    判定顺序（先完整度、后方向）：
    1. 执行失败/风控 → BLOCKED / FAILED（错误额度结算）；
    2. 未到发布时点 → NOT_DUE（等待发布结算，不扣错误额度）;
    3. 确认空 → CONFIRMED_EMPTY（允许发布合格指针）;
    4. 已知降级 → PARTIAL + KNOWN_DEGRADED（绝不 COMPLETE，低频复核）;
    5. 存在永久缺口 → PARTIAL + UNRECOVERABLE_GAP（不再创建重试任务）;
    6. COMPLETE 充要条件全满足 → COMPLETE + DONE；
    7. 其余 → PARTIAL（本轮有推进则 PROGRESS 结算，否则按证据分类扣额度）。
    """
    now = as_of or datetime.now(timezone.utc)
    quality: Dict[str, Any] = dict(outcome.quality or {})

    # 1) 执行失败 / 风控
    if not outcome.execution_ok:
        status = PartitionStatus.BLOCKED if outcome.blocked else PartitionStatus.FAILED
        codes = list(outcome.reason_codes) or (
            [REASON_UPSTREAM_BLOCKED] if outcome.blocked else [REASON_REQUEST_FAILED])
        quality['error'] = outcome.error_detail
        kind = SettlementKind.TRANSIENT_ERROR
        return status, kind, {**quality, 'reason_codes': codes}

    # 2) 未到发布时点（官方日程优先）
    if outcome.target_rows == 0 and outcome.not_due_until is not None \
            and now < outcome.not_due_until:
        codes = list(outcome.reason_codes) or [REASON_NOT_PUBLISHED_YET]
        return (PartitionStatus.NOT_DUE, SettlementKind.WAIT_PUBLICATION,
                {**quality, 'reason_codes': codes,
                 'not_due_until': outcome.not_due_until.isoformat()})

    # 3) 确认空（源响应携带可验证日期证据且明确无记录）
    if outcome.target_rows == 0 and outcome.empty_confirmed and outcome.date_verified:
        codes = list(outcome.reason_codes) or ['SOURCE_EMPTY_CONFIRMED']
        return (PartitionStatus.CONFIRMED_EMPTY, SettlementKind.DONE,
                {**quality, 'reason_codes': codes})

    # 4) 已知降级：分区状态仍记 PARTIAL，绝不发布 COMPLETE 指针
    if outcome.known_degraded:
        codes = list(outcome.reason_codes) or [REASON_SOURCE_STALE, REASON_KNOWN_DEGRADED]
        if REASON_KNOWN_DEGRADED not in codes:
            codes.append(REASON_KNOWN_DEGRADED)
        quality.update({
            'level': 'KNOWN_DEGRADED',
            'review_until': outcome.degraded_review_until,
            'probe_hours': outcome.degraded_probe_hours,
            'reason_codes': codes,
        })
        return (PartitionStatus.PARTIAL, SettlementKind.DEGRADED_PROBE, quality)

    # 5) 存在已封顶永久缺口：保持 PARTIAL，不再创建自动重试任务
    if outcome.has_unrecoverable_gap:
        codes = list(outcome.reason_codes) or [REASON_UNRECOVERABLE_GAP]
        if REASON_UNRECOVERABLE_GAP not in codes:
            codes.append(REASON_UNRECOVERABLE_GAP)
        quality.update({'recoverability': 'UNRECOVERABLE', 'reason_codes': codes})
        # 永久缺口不再自动重试：待办若存在按 DONE 结算关闭（历史连续性单独展示）
        return (PartitionStatus.PARTIAL, SettlementKind.DONE, quality)

    # 6) COMPLETE 准入充要条件（技术方案 §4.1.1）
    complete_ok = (
        outcome.date_verified
        and outcome.pagination_closed
        and outcome.target_rows > 0
        and (outcome.expected_min_count is None
             or outcome.target_rows >= outcome.expected_min_count)
        and (outcome.expected_date is None
             or outcome.source_business_date == outcome.expected_date)
    )
    if complete_ok:
        return (PartitionStatus.COMPLETE, SettlementKind.DONE, quality)

    # 7) 其余一律 PARTIAL；按证据细分原因码，结算按"本轮是否有实质推进"四分
    codes = list(outcome.reason_codes)
    if not outcome.date_verified:
        if REASON_DATE_UNVERIFIED not in codes:
            codes.append(REASON_DATE_UNVERIFIED)
    if not outcome.pagination_closed:
        if REASON_MISSING_PAGE not in codes:
            codes.append(REASON_MISSING_PAGE)
    if (outcome.expected_date is not None
            and outcome.source_business_date is not None
            and outcome.source_business_date != outcome.expected_date
            and REASON_CHANNEL_LAGGING not in codes):
        codes.append(REASON_CHANNEL_LAGGING)
    if not codes:
        codes.append(REASON_SOURCE_STALE)
    quality['reason_codes'] = codes

    if outcome.progress_made:
        kind = SettlementKind.PROGRESS
    elif outcome.processed_rows == 0 and outcome.target_rows > 0:
        # 请求/解析零产出：按暂时性错误退避
        kind = SettlementKind.TRANSIENT_ERROR
    else:
        # 有产出但未达标（分页中断/日期未验证/覆盖不足）：无进展停滞计数
        kind = SettlementKind.NO_PROGRESS
    return PartitionStatus.PARTIAL, kind, quality


def derive_execution_status(partition_status: str,
                            quality: Optional[Dict[str, Any]],
                            degraded_review_until: Optional[str],
                            as_of_date: Optional[str] = None) -> bool:
    """已知降级项是否允许主作业退出码为 '0'（技术方案 §4.1.1 退出码解耦）。

    规则：分区状态为 PARTIAL 且 quality.level == 'KNOWN_DEGRADED'，且未超过
    ``degraded_review_until``（YYYYMMDD）复审期时，返回 True（允许 exit 0），
    ``data_readiness`` 仍如实输出 PARTIAL，不制造每晚告警疲劳。
    """
    if partition_status != PartitionStatus.PARTIAL.value:
        return False
    if not isinstance(quality, dict) or quality.get('level') != 'KNOWN_DEGRADED':
        return False
    if not degraded_review_until:
        return True
    as_of_d = (as_of_date or datetime.now(timezone.utc).strftime('%Y%m%d'))
    return str(as_of_d) <= str(degraded_review_until)


# ============================================================
# M5 宏观三层时效（技术方案 v1.2 §4.5.1，闭合 F6）
# ============================================================

#: 三层时效判定输出级别
MACRO_GREEN = 'GREEN'                      # 未到官方发布时点 / 常规窗口内
MACRO_CHANNEL_LAGGING = 'CHANNEL_LAGGING'  # 官方已发布/渠道待更新（黄灯，每日跟进拉取）
MACRO_SOURCE_STALE = 'SOURCE_STALE'        # 超宽限期仍缺当期（红灯）
MACRO_KNOWN_DEGRADED = 'KNOWN_DEGRADED'    # 策略声明降级（保持 PARTIAL 不发 COMPLETE）


def load_macro_release_calendar(path: Optional[str] = None) -> Dict[str, Any]:
    """官方年度发布日程（config/macro_release_calendar_2026.yaml，纯配置可热更）。

    文件缺失/解析失败返回 {}（全部指标回退保守窗口——禁止硬编码未核实时点）。
    """
    if path is None:
        from pathlib import Path
        # backend/src/sync/collection_quality_policy.py → parents[3] = 仓库根
        path = Path(__file__).resolve().parents[3] / 'config' / \
            'macro_release_calendar_2026.yaml'
    try:
        import yaml
        with open(path, 'r', encoding='utf-8') as f:
            data = yaml.safe_load(f) or {}
        return data.get('indicators') or {}
    except Exception:
        return {}


def _macro_stat_month(latest_stat_period: Optional[str],
                      latest_trade_date: Optional[str]) -> Optional[str]:
    """该行所属统计月（YYYY-MM）：stat_period 优先（YYYYMM），缺失回退 trade_date
    月首（仅东财月初编码可信；混合来源 stat_period 未知时返回 None——不强行反推）"""
    sp = str(latest_stat_period or '').strip()
    if len(sp) == 6 and sp.isdigit():
        return f'{sp[:4]}-{sp[4:6]}'
    td = str(latest_trade_date or '').strip().replace('-', '')
    if len(td) == 8 and td.isdigit() and td[6:8] == '01':
        return f'{td[:4]}-{td[4:6]}'
    return None


def _macro_ensure_tz(dt):
    if dt.tzinfo is None:
        from datetime import timezone, timedelta as _td
        return dt.replace(tzinfo=timezone(_td(hours=8)))  # 缺省北京时间
    return dt


def _macro_next_month(stat_month: Optional[str]) -> Optional[str]:
    """统计期月 + 1（YYYY-MM → YYYY-MM；应到统计期月）"""
    if not stat_month:
        return None
    try:
        y, m = int(stat_month[:4]), int(stat_month[5:7])
        y += (m // 12)
        m = (m % 12) + 1
        return f'{y:04d}-{m:02d}'
    except (ValueError, TypeError):
        return None


def evaluate_macro_freshness(code: str,
                             latest_stat_period: Optional[str],
                             latest_trade_date: Optional[str],
                             cutoff_at: datetime,
                             calendar: Dict[str, Any],
                             channel_grace_days: int = 3,
                             daily_lag_days: int = 5,
                             monthly_lag_days: int = 50,
                             known_degraded: bool = False,
                             ) -> Dict[str, Any]:
    """宏观指标三层时效判定（官方日程优先、常规窗口兜底；§4.5.1）。

    判定语义：库内最新统计期是否达标——
    - 月频指标：应到统计期 = 库内最新统计期 + 1 月（库内 202610 → 应到 202611）。
      应到月的官方发布时刻（monthly[应到月]）为第一优先级判定依据：
      cutoff < official → GREEN（未到发布时点；库内最新期即当期达标，
      12-08 晚 11 月 CPI 绿灯口径）；
      official ≤ cutoff < official+grace → CHANNEL_LAGGING（官方已发布/渠道
      待更新，黄灯，每日跟进拉取——不再给盲目绿灯）；
      cutoff ≥ official+grace → SOURCE_STALE（红灯）。
    - 无官方日程 → 第二优先级保守调度窗口（按 trade_date 滞后天数），文案上
      严格区分"常规发布窗口"与"官方日程时点"。
    - 已知降级（策略表声明，如 M2_YOY 回退金十）恒为 KNOWN_DEGRADED——
      数据状态如实保持陈旧，绝不发布目标期完成标记（§4.1.1）。

    Returns:
        {'level', 'reason_code', 'official_release_at', 'stat_month',
         'expected_month', 'detail'}
    """
    spec = calendar.get(code) or {}
    # 已知降级声明：入参显式传入或日程表 known_degraded: true 均可触发
    known_degraded = bool(known_degraded or spec.get('known_degraded'))
    latest_month = _macro_stat_month(latest_stat_period, latest_trade_date)
    expected_month = _macro_next_month(latest_month) if latest_month else None
    out: Dict[str, Any] = {'level': MACRO_GREEN, 'reason_code': None,
                           'official_release_at': None,
                           'stat_month': latest_month,
                           'expected_month': expected_month,
                           'detail': ''}
    if known_degraded:
        out.update({'level': MACRO_KNOWN_DEGRADED,
                    'reason_code': REASON_KNOWN_DEGRADED,
                    'detail': '策略表声明已知降级（保持 PARTIAL，低频健康复核）'})
        return out

    official_at = None
    try:
        from datetime import datetime as _dt
        from datetime import timedelta as _tdelta
        # 应到统计期月的官方发布时刻（monthly 按应到期月查）
        raw = (spec.get('monthly') or {}).get(expected_month)
        if raw:
            official_at = _dt.fromisoformat(str(raw))
        elif spec.get('day_of_month') and expected_month:
            # 通配默认日（day_of_month: 20 + time: '09:30'，应到月的例行发布日）
            y, m = expected_month.split('-')
            t = str(spec.get('time') or '09:30')
            day = min(int(spec['day_of_month']), 28)
            official_at = _dt(int(y), int(m), day,
                              int(t.split(':')[0]), int(t.split(':')[1]))
    except Exception:
        official_at = None
    if official_at is not None:
        official_at = _macro_ensure_tz(official_at)
        out['official_release_at'] = official_at.isoformat()
        cutoff_tz = cutoff_at if cutoff_at.tzinfo else _macro_ensure_tz(cutoff_at)
        grace_days_eff = (int(spec['channel_grace_days'])
                          if spec.get('channel_grace_days') is not None
                          else channel_grace_days)
        grace_end = official_at + _tdelta(days=grace_days_eff)
        if cutoff_tz < official_at:
            out['reason_code'] = REASON_NOT_PUBLISHED_YET
            out['detail'] = (f'应到期 {expected_month} 未到官方发布时点'
                             f'（{official_at.isoformat()}），库内 {latest_month} 即当期达标')
            return out
        if cutoff_tz < grace_end:
            out['level'] = MACRO_CHANNEL_LAGGING
            out['reason_code'] = REASON_CHANNEL_LAGGING
            out['detail'] = (f'应到期 {expected_month} 官方已发布'
                             f'（{official_at.isoformat()}）而渠道仍停在 {latest_month}，'
                             f'宽限期至 {grace_end.isoformat()}')
            return out
        out['level'] = MACRO_SOURCE_STALE
        out['reason_code'] = REASON_SOURCE_STALE
        out['detail'] = (f'应到期 {expected_month} 官方发布已过 {channel_grace_days} 天'
                         f'宽限期渠道仍停在 {latest_month}（红灯）')
        return out

    # 第二优先级：无官方日程 → 保守窗口（trade_date 滞后天数）
    try:
        from datetime import datetime as _dt
        td = str(latest_trade_date or '').strip().replace('-', '')
        d = _dt.strptime(td, '%Y%m%d').date()
        lag = (cutoff_at.date() - d).days
        is_daily = str(code).startswith('SHIBOR_')
        lag_days = daily_lag_days if is_daily else monthly_lag_days
        if lag > lag_days:
            out['level'] = MACRO_SOURCE_STALE
            out['reason_code'] = REASON_SOURCE_STALE
            out['detail'] = f'滞后 {lag} 天超常规窗口 {lag_days} 天（无官方日程，保守窗口）'
        else:
            out['reason_code'] = REASON_NOT_PUBLISHED_YET
            out['detail'] = f'滞后 {lag} 天在常规窗口内（无官方日程）'
    except Exception as e:
        out['detail'] = f'常规窗口判定失败: {e}'
    return out
