# -*- coding: utf-8 -*-
"""采集覆盖事实（每日复盘报告优化技术方案 §4.3 E1，2026-11-24）。

覆盖分母来自**生成该批行情时的采集目标代码清单**
（``tmp/kline_day_scope_<日>.json``，sync 侧 ``_save_kline_day_scope`` 产物）。

五层漏斗（按交易日与完整代码去重）：

- ``E`` 采集目标（scope 清单）；``O`` = E ∩ 锚定日有日K行；``V`` = O ∩ 有成交；
  ``A`` = V ∩ 涨跌幅有效；``U`` = A ∩ 上涨。
- 另记：缺行 ``E−O``（按可识别原因拆分——采集失败/熔断取消/未提交/待核，
  证据来自 ``tmp/kline_day_gap_<日>.json`` 缺口清单，每个缺行代码只归一个
  有证据的主因）；有行无成交 ``O−V``；成交但涨跌无效 ``V−A``；
  意外入库（O 以外的锚定日行）。

展示口径：``上涨数 / 有效涨跌样本数``（U/A）为主比例，下界
``上涨数 / 采集范围``（U/E）并列；目标清单缺失时仅显示自身可证的计数，
两个比例按各自分母决定可算性（不硬造）。首页、正文与 meta 读取同一个
coverage 对象（§4.3：单一事实源）。
"""

from __future__ import annotations

import json
import logging
from pathlib import Path
from typing import Any, Dict, Optional

logger = logging.getLogger(__name__)

#: 缺行主因优先级（一个代码只归一个有证据的主因）
_REASON_PRIORITY = (
    ('failed', '采集失败'),
    ('cancelled', '熔断取消'),
    ('not_submitted', '未提交'),
)

#: 待核兜底文案（停牌等有证据豁免暂无证据源——sync 缺口清单同口径）
_PENDING_REASON = '原因待核（停牌等有证据豁免暂无证据源）'


def _repo_tmp_dir() -> Path:
    from ..sync.report_writer import resolve_repo_root
    return resolve_repo_root() / 'tmp'


def _load_manifest(path: Path) -> Optional[Dict[str, Any]]:
    try:
        from .read_context import read_input_json
        return read_input_json(path)
    except Exception as e:  # noqa: BLE001 —— 清单缺失/损坏 → 覆盖降级
        logger.warning(f'覆盖清单读取失败（{path.name}）: {e}')
        return None


def _scope_codes(as_of: str) -> Optional[Dict[str, Any]]:
    """采集目标代码清单（scope manifest；缺失返回 None）。

    2026-12-02 升级（T1）：若清单含 ``active_codes_by_market``（在市应采范围），优先以在市
    范围作为当日应采分母，并将退市/未上市/北交旧码单列为 ``exempt_inactive``；读取历史旧
    清单时平滑回退 ``codes_by_market``。
    """
    manifest = _load_manifest(_repo_tmp_dir() / f'kline_day_scope_{as_of}.json')
    if not manifest:
        return None
    active_map = manifest.get('active_codes_by_market')
    has_active_split = isinstance(active_map, dict) and any(active_map.values())
    raw_map = active_map if has_active_split else (manifest.get('codes_by_market') or {})
    codes: set = set()
    for lst in raw_map.values():
        codes.update(str(c) for c in lst or [])
    if not codes:
        return None
    exempt_codes = {str(c) for c in (manifest.get('exempt_inactive_codes') or [])}
    return {
        'codes': codes,
        'n_expected': int(manifest.get('active_total') or len(codes)) if has_active_split
        else int(manifest.get('codes_total') or len(codes)),
        'n_scope_all': int(manifest.get('codes_total') or (len(codes) + len(exempt_codes))),
        'exempt_inactive': exempt_codes,
        'has_active_split': has_active_split,
        'source': f'tmp/kline_day_scope_{as_of}.json',
    }


def _reconcile_manifest(as_of: str) -> Optional[Dict[str, Any]]:
    """盘后包对账清单（tmp/kline_day_reconcile_<日>.json；缺失返回 None）。"""
    path = _repo_tmp_dir() / f'kline_day_reconcile_{as_of}.json'
    data = _load_manifest(path)
    if not data:
        return None
    data['_source'] = f'tmp/kline_day_reconcile_{as_of}.json'
    return data


def _missing_reasons(as_of: str, missing: set,
                     reconcile: Optional[Dict[str, Any]] = None) -> Dict[str, Any]:
    """缺行代码 → 单主因归类（优先联立盘后包对账清单，次取 gap 清单；无清单全部待核）。"""
    out: Dict[str, Any] = {'reasons': {}, 'source': None}
    if not missing:
        out['reasons'] = {}
        return out
    if reconcile and reconcile.get('package_status') == 'ok':
        rec_traded = {str(c) for c in (reconcile.get('missing_traded') or [])}
        rec_untraded = {str(c) for c in (reconcile.get('missing_untraded') or [])}
        reasons: Dict[str, int] = {}
        n_traded_gap = 0
        n_untraded = 0
        n_non_pkg = 0
        for code in missing:
            if code in rec_traded:
                n_traded_gap += 1
            elif code in rec_untraded:
                n_untraded += 1
            else:
                n_non_pkg += 1
        if n_traded_gap:
            reasons['盘后包核实有成交漏采'] = n_traded_gap
        if n_untraded:
            reasons['停牌/无成交（盘后包核实）'] = n_untraded
        if n_non_pkg:
            # 盘后包覆盖当日全部沪深北在市挂牌证券；未出现在盘后包且无成交缺口者
            # 主要为历史退市/北交旧码或未上市范围冗余
            lbl = ('非交易/退市或换码豁免（盘后包无成交记录）'
                   if not rec_traded else '盘后包未见记录（待核）')
            reasons[lbl] = n_non_pkg
        out['reasons'] = reasons
        out['source'] = reconcile.get('_source')
        return out

    gap = _load_manifest(_repo_tmp_dir() / f'kline_day_gap_{as_of}.json')
    if not gap:
        out['reasons'] = {_PENDING_REASON: len(missing)}
        out['source'] = f'tmp/kline_day_gap_{as_of}.json（缺失——成员级缺因待核）'
        return out
    out['source'] = f'tmp/kline_day_gap_{as_of}.json'
    evidence: Dict[str, set] = {key: {str(c) for c in (gap.get(key) or [])}
                                for key, _ in _REASON_PRIORITY}
    reasons = {}
    pending = 0
    for code in missing:
        for key, label in _REASON_PRIORITY:
            if code in evidence[key]:
                reasons[label] = reasons.get(label, 0) + 1
                break
        else:
            pending += 1
    if pending:
        reasons[_PENDING_REASON] = pending
    out['reasons'] = reasons
    return out


def coverage_facts(as_of: str, cs_today, reader=None) -> Dict[str, Any]:
    """锚定日采集覆盖事实（聚合层单次计算，首页/正文/meta 共用）。

    Args:
        as_of: 锚定日（YYYYMMDD）。
        cs_today: 锚定日截面（cross_section_at 产物；含 ``_traded`` 列）。

    Returns:
        覆盖对象（见模块 docstring）；scope 清单缺失时 ``available=False``
        并给出面板自身可证计数（O/V/A/U 按面板全集计算，不含 E 的比例置
        None）。
    """
    rows: set = set()
    traded: set = set()
    valid: set = set()
    up: set = set()
    if cs_today is not None and not cs_today.empty:
        tr = cs_today['_traded'].fillna(False).astype(bool) \
            if '_traded' in cs_today.columns \
            else cs_today['change_rate'].notna()
        for ts, chg, t in zip(cs_today['ts_code'], cs_today['change_rate'], tr):
            ts = str(ts)
            rows.add(ts)
            if not t:
                continue
            traded.add(ts)
            if chg is None or chg != chg:
                continue
            valid.add(ts)
            if float(chg) > 0:
                up.add(ts)
    scope = _scope_codes(as_of)
    reconcile = _reconcile_manifest(as_of)
    reconciled_ok = bool(reconcile and reconcile.get('package_status') == 'ok')
    reconciled_zero_gap = bool(
        reconciled_ok and len(reconcile.get('missing_traded') or []) == 0
    )
    out: Dict[str, Any] = {
        'as_of': as_of,
        'n_rows_total': len(rows),
        'n_traded_total': len(traded),
        'n_valid_change_total': len(valid),
        'n_up_total': len(up),
        'available': False,
        'scope_source': None,
        'reconcile_source': reconcile.get('_source') if reconciled_ok else None,
        'reconciled_traded_zero_gap': reconciled_zero_gap,
        'reconcile_missing_traded': len(reconcile.get('missing_traded') or []) if reconciled_ok else None,
        'reconcile_missing_untraded': len(reconcile.get('missing_untraded') or []) if reconciled_ok else None,
        'reconcile_missing_untraded_names': dict(
            reconcile.get('missing_untraded_names') or {}) if reconciled_ok else {},
        '_reconcile_missing_untraded_codes': sorted(
            set(reconcile.get('missing_untraded') or [])) if reconciled_ok else [],
        'n_expected': None, 'n_scope_all': None, 'n_exempt_inactive': None,
        'n_rows': None, 'n_traded': None,
        'n_valid_change': None, 'n_up': None,
        'n_missing': None, 'n_no_volume': None, 'n_invalid_change': None,
        'n_unexpected_rows': None,
        'up_ratio_valid': None, 'up_ratio_scope': None, 'up_ratio_scope_upper': None,
        'missing_reasons': None, 'missing_reason_source': None,
    }
    # 兼容旧版对账清单：先从本次截面回挂简称，再仅针对仍缺名的代码回查
    # base_stock_info。名称增强失败不影响覆盖计数和代码展示。
    if reconciled_ok and cs_today is not None and not cs_today.empty \
            and 'stock_name' in cs_today.columns:
        missing_codes = {str(c) for c in (reconcile.get('missing_untraded') or [])}
        for code, name in zip(cs_today.get('ts_code', []), cs_today['stock_name']):
            code = str(code)
            if (code in missing_codes and name is not None and str(name).strip()
                    and not out['reconcile_missing_untraded_names'].get(code)):
                out['reconcile_missing_untraded_names'][code] = str(name).strip()
    if reconciled_ok and reader is not None:
        unresolved = [
            str(code) for code in (reconcile.get('missing_untraded') or [])
            if not out['reconcile_missing_untraded_names'].get(str(code))
        ]
        if unresolved:
            try:
                name_rows = reader._query(
                    "SELECT ts_code, stock_name FROM base_stock_info "
                    "WHERE ts_code = ANY(%s)", (unresolved,))
                for row in name_rows or []:
                    code, name = str(row[0] or ''), str(row[1] or '').strip()
                    if code and name:
                        out['reconcile_missing_untraded_names'][code] = name
            except Exception as exc:  # noqa: BLE001
                logger.warning('旧版盘后对账清单缺口简称回查失败（仅保留代码）: %s', exc)
    if scope is None:
        out['reason'] = ('无采集目标清单（kline_day_scope 缺失）——覆盖仅按面板'
                         '自身可证计数，E 口径比例不可算')
        # 面板全集口径的自身可证比例（分母=有效涨跌样本）
        out['n_rows'] = len(rows)
        out['n_traded'] = len(traded)
        out['n_valid_change'] = len(valid)
        out['n_up'] = len(up)
        out['up_ratio_valid'] = round(len(up) / len(valid), 4) if valid else None
        return out
    expected = scope['codes']
    o = rows & expected
    v = traded & expected
    a = valid & expected
    u = up & expected
    missing = expected - o
    reasons = _missing_reasons(as_of, missing, reconcile=reconcile)
    out.update({
        'available': True,
        'scope_source': scope['source'],
        'n_expected': len(expected),
        'n_scope_all': scope['n_scope_all'],
        'n_exempt_inactive': len(scope['exempt_inactive']),
        'n_rows': len(o),
        'n_traded': len(v),
        'n_valid_change': len(a),
        'n_up': len(u),
        'n_missing': len(missing),
        'n_no_volume': len(o) - len(v),
        'n_invalid_change': len(v) - len(a),
        'n_unexpected_rows': len(rows) - len(o),
        'up_ratio_valid': round(len(u) / len(a), 4) if a else None,
        'up_ratio_scope': round(len(u) / len(expected), 4) if expected else None,
        'up_ratio_scope_upper': round((len(u) + len(missing)) / len(expected), 4) if expected else None,
        'missing_reasons': reasons['reasons'],
        'missing_reason_source': reasons.get('source'),
    })
    return out


def coverage_note(cov: Dict[str, Any]) -> str:
    """覆盖一行注记（首页/正文共用渲染；§三 样例口径）。

    非 coverage 对象（空 dict/旧缓存缺键）返回 '' 不渲染——避免 None 脏读数。
    """
    if not cov or 'as_of' not in cov:
        return ''
    if not cov.get('available'):
        return (f"采集覆盖：目标清单缺失——面板自身可证 计 {cov.get('n_rows')} 行、"
                f"有成交 {cov.get('n_traded')}、涨跌幅有效 {cov.get('n_valid_change')}、"
                f"上涨 {cov.get('n_up')}（E 口径缺行与占比不可算，如实标注）")
    scope_lbl = (f"在市应采 {cov['n_expected']} 只（全表 {cov['n_scope_all']} 只，非在市豁免 "
                 f"{cov['n_exempt_inactive']} 只）"
                 if cov.get('n_exempt_inactive') else f"采集范围 {cov['n_expected']} 只")
    bits = [f"{scope_lbl}，入库 {cov['n_rows']} 只，"
            f"有成交 {cov['n_traded']} 只，缺行 {cov['n_missing']} 只"]
    reasons = cov.get('missing_reasons') or {}
    if reasons:
        detail = '、'.join(f'{k} {v}' for k, v in reasons.items())
        bits.append(f'（缺行主因：{detail}）')
    if cov.get('reconciled_traded_zero_gap'):
        untr = cov.get('reconcile_missing_untraded')
        untr_txt = ''
        if untr:
            names = cov.get('reconcile_missing_untraded_names') or {}
            codes = list(cov.get('_reconcile_missing_untraded_codes') or [])
            # 名单很小才直接展开，避免首页质量行被异常长名单撑爆。
            if len(codes) <= 6:
                labels = [f'{code} {names.get(code)}' if names.get(code)
                          else code for code in codes]
                untr_txt = f'，停牌/无成交 {untr} 只（{"、".join(labels)}）'
            else:
                untr_txt = f'，停牌/无成交 {untr} 只'
        bits.append(f'；盘后包对账有成交缺口 0 只{untr_txt}')
    if cov.get('n_no_volume'):
        bits.append(f"；有行无成交 {cov['n_no_volume']} 只")
    if cov.get('n_invalid_change'):
        bits.append(f"；成交但涨跌幅无效 {cov['n_invalid_change']} 只")
    if cov.get('n_unexpected_rows'):
        bits.append(f"；清单外意外入库 {cov['n_unexpected_rows']} 只")
    return ''.join(bits)


def coverage_sensitive_note(cov: Dict[str, Any]) -> str:
    """结论对缺口的敏感性说明（T1 2026-12-02 修订：按广度方向分三态检验边界）。

    - 普涨（≥70%）：检验最坏下界 U / E_act；
    - 普跌（≤30%）：检验最坏上界 (U + M_act) / E_act（若盘后包核实有成交 0 缺口则直接精确成立）；
    - 分化（30%~70%）：展示双边可能区间 [下界, 上界]。
    """
    if not cov.get('available'):
        return ''
    r_val = cov.get('up_ratio_valid')
    n_missing = int(cov.get('n_missing') or 0)
    reconciled_clean = bool(cov.get('reconciled_traded_zero_gap'))
    if not n_missing and not reconciled_clean:
        return ''
    if r_val is None:
        return (f"缺口敏感性：涨停与题材排名按已采集 {cov['n_rows']} 只样本统计"
                f"（缺 {n_missing} 只，榜单读数受采样影响）")

    verdict = '普涨' if r_val >= 0.70 else ('普跌' if r_val <= 0.30 else '分化')
    if reconciled_clean:
        return (f"缺口敏感性：已交易样本中 {r_val:.1%} 上涨；通达信盘后包对账确认当日"
                f"有成交缺口 0 只——{verdict}判断精确成立（涨停与题材排名按已入库 "
                f"{cov['n_rows']} 只样本统计）")

    lo = cov.get('up_ratio_scope')
    hi = cov.get('up_ratio_scope_upper')
    if hi is None and lo is not None and cov.get('n_expected'):
        hi = round(min(1.0, lo + n_missing / float(cov['n_expected'])), 4)

    if r_val >= 0.70:
        stable = '普涨判断较稳' if (lo is not None and lo >= 0.70) else '缺口较大，普涨定性待补采确认'
        bound = f"，即便以整个采集范围作分母下界仍有 {lo:.1%}" if lo is not None else ''
    elif r_val <= 0.30:
        stable = '普跌判断较稳' if (hi is not None and hi <= 0.30) else '若缺行股集中上涨可能缓和普跌读数，待补采确认'
        bound = f"，即便缺行股全部上涨上界亦仅 {hi:.1%}" if hi is not None else ''
    else:
        stable = '分化判断较稳'
        bound = (f"（计入缺行可能区间 {lo:.1%}~{hi:.1%}）"
                 if (lo is not None and hi is not None) else '')

    return (f"缺口敏感性：已交易样本中 {r_val:.1%} 上涨{bound}——{stable}；"
            f"涨停与题材排名按已采集 {cov['n_rows']} 只样本统计"
            f"（缺 {n_missing} 只，榜单读数受采样影响）")
