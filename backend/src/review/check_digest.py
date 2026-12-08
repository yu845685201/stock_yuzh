#!/usr/bin/env python3
"""digest 数字白名单校验 + 结构规则与 HTML 洁净度门禁（T5/T7 2026-12-02 正式入仓）。

原独立脚本 ``~/.workbuddy/skills/stock-analysis-chain/scripts/check_digest_numbers.py``
迁入仓库单一真源，同时提供编程接口 ``validate_digest_bundle`` 供 ``review digest``
内嵌强校验，及 ``review check-digest`` CLI 入口。

输入：``daily_review_<锚定日>_digest_note.md`` + 当日链 CSV + 报告 meta；
可选 ``--digest <digest.html> --config <config.yaml> --report <六维md>`` 启用结构规则库
（10 条硬规则，任一失败退出码 1 阻断发布）。
自动扩展白名单：同目录或约定分析目录下的 ``hk_stock_review_*.csv``、
``overseas_index_scan_*.csv`` 与 ``tmp/kline_day_reconcile_<日>.json``。

退出码：0（全绿）；1（结构规则失败，或 --strict 时有 WARN）；2（输入缺失）。
"""

from __future__ import annotations

import argparse
import csv
import html
import json
import re
import sys
from pathlib import Path
from typing import Any, Dict, List, Optional, Sequence, Set, Tuple

#: 数字形状（含千分位与小数；单位由后续正则单独捕获）
_NUM = r'-?\d+(?:,\d{3})*(?:\.\d+)?'
#: 自我标注（诚实推断/派生值，豁免不告警；「（推断」兼容「（推断：」形态；
#: V4.3 A3 起新增（计算：——源报告未出现的计算值诚实标注即豁免规则⑧）
_CITE_SELF = re.compile(r'（推断|【推断】|【假设·待验证】|（计算：')
#: 机器产物括注（CSV/链 CSV/meta——值已在 CSV/meta 白名单或属链底表，维持豁免）
_CITE_CSV = re.compile(r'（CSV:|（链CSV|（报告meta|（对账报告')
#: 来源括注（V4.3 A3 规则⑧：不再豁免放行，改对照 --report 六维 md 白名单校验；
#: W2 2026-10-25 起新 note 统一（六维§X/图文§X），（报告§X 旧格式保留接受兼容历史存量）
_CITE_MD = re.compile(r'（报告§|（六维§|（图文§')
#: 兼容旧调用点（= 三类并集，仅供豁免语义不变处使用）
_ANNOTATION = re.compile(
    r'（推断|【推断】|【假设·待验证】|（计算：|（CSV:|（链CSV|（报告meta|（对账报告|'
    r'（报告§|（六维§|（图文§')
#: 结构性数字豁免：ev 编号 / 日期 / 时间 / 章节号 / 序号
_STRUCTURAL = re.compile(
    r'ev-\d{8}-\d+|\d{8}|\d{6}|\d{4}-\d{2}-\d{2}|§\s*\d+(?:\.\d+)?|第\s*\d+\s*[节条]')
#: 注记行（> 开头）中的数字豁免（口径说明非结论数字）
_NOTE_LINE = re.compile(r'^\s*>')

#: 数字 + 可选单位（金额/百分比/倍数/家数/板数/年/秒）
_NUM_WITH_UNIT = re.compile(
    rf'({_NUM})\s*(%|x|×|倍|亿|万|家|板|年|秒|个百分点|pp|元|手)?')


def _normalize(num_text: str) -> str:
    """归一化：去千分位、去尾随零（147.0 → 147），便于与 CSV 单元格比对。"""
    t = num_text.replace(',', '')
    try:
        v = float(t)
    except ValueError:
        return t
    if v == int(v):
        return str(int(v))
    return ('%f' % v).rstrip('0').rstrip('.')


def _collect_numbers(text: str) -> Set[str]:
    """文本中全部数字的归一化集合（CSV/meta 白名单构建用）。"""
    return {_normalize(m.group(1))
            for m in _NUM_WITH_UNIT.finditer(text or '')}


def _csv_whitelist(csv_path: Path) -> Set[str]:
    """CSV 列值集合：全部单元格数字（归一化）。"""
    white: Set[str] = set()
    try:
        text = csv_path.read_text(encoding='utf-8-sig')
    except OSError as e:
        print(f'[warn] CSV 读取失败: {e}', file=sys.stderr)
        return white
    for line in text.splitlines():
        white |= _collect_numbers(line)
    return white


def _meta_whitelist(meta_path: Path) -> Set[str]:
    """报告 meta / 对账 JSON 已知值集合（递归收集全部数字）。"""
    try:
        data = json.loads(meta_path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError) as e:
        print(f'[warn] JSON 读取失败({meta_path.name}): {e}', file=sys.stderr)
        return set()
    return _collect_numbers(json.dumps(data, ensure_ascii=False))


def _extract_ymd(path: Optional[Path]) -> Optional[str]:
    if not path:
        return None
    m = re.search(r'(\d{8})', path.name)
    return m.group(1) if m else None


def _latest_dated_file(directory: Path, prefix: str, suffix: str,
                       as_of: Optional[str] = None) -> Optional[Path]:
    """在目录内查找 <= as_of 的最新日期文件（如 hk_stock_review_YYYYMMDD.csv）。"""
    if not directory.exists():
        return None
    candidates: List[Tuple[str, Path]] = []
    pat = re.compile(rf'^{re.escape(prefix)}(\d{{8}}){re.escape(suffix)}$')
    for p in directory.iterdir():
        if not p.is_file():
            continue
        m = pat.match(p.name)
        if not m:
            continue
        d = m.group(1)
        if as_of and d > as_of:
            continue
        candidates.append((d, p))
    if not candidates:
        return None
    candidates.sort(key=lambda item: item[0], reverse=True)
    return candidates[0][1]


def _discover_extra_whitelist_paths(
    csv_path: Path,
    note_path: Path,
    hk_csv: Optional[Path] = None,
    overseas_csv: Optional[Path] = None,
    reconcile_json: Optional[Path] = None,
) -> Dict[str, Optional[Path]]:
    """自动发现同批次外围两链 CSV 与盘后包对账 JSON（T7：跨链白名单扩容）。"""
    as_of = _extract_ymd(note_path) or _extract_ymd(csv_path)
    analysis_dir = csv_path.parent
    found_hk = hk_csv if (hk_csv and hk_csv.exists()) else _latest_dated_file(
        analysis_dir, 'hk_stock_review_', '.csv', as_of=as_of)
    found_ov = overseas_csv if (overseas_csv and overseas_csv.exists()) else _latest_dated_file(
        analysis_dir, 'overseas_index_scan_', '.csv', as_of=as_of)

    found_rec: Optional[Path] = None
    if reconcile_json and reconcile_json.exists():
        found_rec = reconcile_json
    elif as_of:
        for base in (csv_path.parent.parent.parent, note_path.parent.parent.parent):
            cand = base / 'tmp' / f'kline_day_reconcile_{as_of}.json'
            if cand.exists():
                found_rec = cand
                break
    return {
        'hk_csv': found_hk,
        'overseas_csv': found_ov,
        'reconcile_json': found_rec,
    }


def check_note(note_path: Path, whitelist: Set[str]) -> List[Dict[str, str]]:
    """逐行扫描 note，返回 WARN 清单（未接地数字）。

    豁免：来源括注上下文（±30 字符）/ 结构性数字 / 注记行。
    """
    warns: List[Dict[str, str]] = []
    try:
        lines = note_path.read_text(encoding='utf-8').splitlines()
    except OSError as e:
        return [{'line': '0', 'num': '-', 'context': f'note 读取失败: {e}'}]
    for ln, line in enumerate(lines, 1):
        if _NOTE_LINE.match(line):
            continue
        if _STRUCTURAL.search(line):
            continue
        for m in _NUM_WITH_UNIT.finditer(line):
            num = _normalize(m.group(1))
            if not num or num in ('0',):        # 纯 0 多为序号/占位，豁免
                continue
            ctx_start = max(m.start() - 30, 0)
            ctx_end = min(m.end() + 30, len(line))
            context = line[ctx_start:ctx_end]
            if _CITE_SELF.search(context) or _CITE_CSV.search(context):
                continue                        # 诚实推断标注 / CSV·meta 机器产物
            if _CITE_MD.search(context):
                continue                        # 来源括注数字归规则⑧换源校验
            if num in whitelist:
                continue                        # CSV 列值或 meta 已知值
            warns.append({'line': str(ln), 'num': m.group(0).strip(),
                          'value': num, 'context': context.strip()})
    return warns


#: P2-8 语汇边界（W6 2026-10-25）：实现细节形状——config 键名引用 / 时钟时间戳
_RE_IMPL_LEAK = re.compile(r'config\s+[\w.]+|\b\d{1,2}:\d{2}\b')
#: 行情时刻词（实施修正）：紧邻（±6 字符）出现时时钟数字视为行情事实而非实现细节时间戳
_MARKET_TIME_WORDS = ('首封', '封板', '开板', '回封', '炸板', '竞价', '开盘',
                      '收盘', '涨停', '尾盘', '午后', '早盘', '盘中')


def check_impl_leak(note_path: Path) -> List[Dict[str, str]]:
    """正文实现细节外漏扫描（P2-8，WARN 级不阻断）。"""
    leaks: List[Dict[str, str]] = []
    try:
        lines = note_path.read_text(encoding='utf-8').splitlines()
    except OSError:
        return leaks
    for ln, line in enumerate(lines, 1):
        if line.lstrip().startswith(('|', '>')):
            continue
        for m in _RE_IMPL_LEAK.finditer(line):
            ctx = line[max(m.start() - 6, 0):m.end() + 6]
            if ':' in m.group(0) and any(w in ctx for w in _MARKET_TIME_WORDS):
                continue
            leaks.append({'line': str(ln), 'num': m.group(0),
                          'value': m.group(0), 'context': line.strip()[:60]})
            break
    return leaks


# ---------------------------------------------------------------- T5 骨架兜底（WARN 级保险丝）

_RE_TICKET = re.compile(r'\b(?:X\d+|[PSA]\d{1,2}-\d{1,2})\b')
_RE_NESTED_PAREN = re.compile(r'（[^（）]*（')
_RE_POOL_EVID = re.compile(r'(\d+)\s*证[，,]\s*(\d+(?:\.\d+)?)\s*分')


def _scan_lines(note_path: Path, keep_table: bool) -> List[Tuple[int, str]]:
    """note 逐行读取为 (行号, 行文本)；keep_table=False 时剔除表格/引用行。"""
    try:
        lines = note_path.read_text(encoding='utf-8').splitlines()
    except OSError:
        return []
    return [(ln, line) for ln, line in enumerate(lines, 1)
            if keep_table or not line.lstrip().startswith(('|', '>'))]


def check_ticket_leak(note_path: Path) -> List[Dict[str, str]]:
    """工单号扫描（T5.4，WARN 级）：note 全文禁 X/P/A/S 系列编号（含表格行）。"""
    hits = []
    for ln, line in _scan_lines(note_path, keep_table=True):
        for m in _RE_TICKET.finditer(line):
            hits.append({'line': str(ln), 'num': m.group(0),
                         'value': m.group(0), 'context': line.strip()[:60]})
    return hits


def check_nested_paren(note_path: Path) -> List[Dict[str, str]]:
    """嵌套括注扫描（T5.1，WARN 级）：正文行全角括号嵌套（表格/引用行豁免）。"""
    hits = []
    for ln, line in _scan_lines(note_path, keep_table=False):
        m = _RE_NESTED_PAREN.search(line)
        if m:
            hits.append({'line': str(ln), 'num': '嵌套括注',
                         'value': m.group(0)[-20:], 'context': line.strip()[:60]})
    return hits


def check_disclaimer(note_path: Path) -> List[Dict[str, str]]:
    """免责单出处（T5.5，WARN 级）：note 不写免责（digest 页脚恒带为单一出处）。"""
    hits = []
    for ln, line in _scan_lines(note_path, keep_table=True):
        if '免责声明' in line:
            hits.append({'line': str(ln), 'num': '免责声明', 'value': '免责声明',
                         'context': line.strip()[:60]})
    return hits


def _note_pool_rows(note_path: Path) -> List[Tuple[str, int, float]]:
    """解析 note 精选池表行 → [(代码, 证据数, 评分)]。"""
    rows = []
    for _, line in _scan_lines(note_path, keep_table=True):
        s = line.strip()
        if not s.startswith('|'):
            continue
        m = _RE_POOL_EVID.search(s)
        if not m:
            continue
        code_m = re.search(r'\d{6}', s)
        try:
            rows.append((code_m.group(0) if code_m else '',
                         int(m.group(1)), float(m.group(2))))
        except ValueError:
            continue
    return rows


def _csv_codes(csv_path: Path) -> Set[str]:
    """CSV 文本内全部 6 位数字串集合（代码存在性核对用；读失败返回空集=跳过）。"""
    try:
        text = csv_path.read_text(encoding='utf-8-sig')
    except OSError:
        return set()
    return set(re.findall(r'\d{6}', text))


def check_pool_order(note_path: Path, csv_path: Path) -> List[Dict[str, str]]:
    """精选池行序自洽校验（T5.2，WARN 级）：证据数降序 + 同证据数档内评分降序。"""
    rows = _note_pool_rows(note_path)
    hits: List[Dict[str, str]] = []
    if len(rows) >= 2:
        for prev, cur in zip(rows, rows[1:]):
            if cur[1] > prev[1] or (cur[1] == prev[1] and cur[2] > prev[2]):
                hits.append({'line': '-', 'value': '池序逆行',
                             'num': f'{cur[0] or "?"}({cur[1]}证{cur[2]}分)',
                             'context': f'前一行 {prev[0] or "?"}'
                                        f'({prev[1]}证{prev[2]}分)——'
                                        '骨架：证据数降序→档内评分降序'})
                break
    if rows:
        codes = _csv_codes(csv_path)
        for code, *_ in rows:
            if code and codes and code not in codes:
                hits.append({'line': '-', 'value': '池内代码不在 CSV',
                             'num': code,
                             'context': '精选池应为当日 CSV 子集（agent 只挑选不新增）'})
                break
    return hits


# --------------------------------------------- 规则⑧⑨（V4.3 2026-10-26）

def _variant_set(nums: Set[str]) -> Set[str]:
    """数字集合的容错变体：截断（3881.43→3881）与 1/2 位四舍五入（3.38→3.4）。"""
    out = set(nums)
    for t in nums:
        try:
            v = float(t)
        except ValueError:
            continue
        out.add(str(int(v)))
        if v < 0:
            out.add(str(int(-v)))
        for nd in (1, 2):
            out.add(('%f' % round(v, nd)).rstrip('0').rstrip('.'))
            if v < 0:
                out.add(('%f' % round(-v, nd)).rstrip('0').rstrip('.'))
    return out


def _report_whitelist_from_text(report_text: str) -> Set[str]:
    """六维 md 数字白名单（归一化 + 截断/舍入变体，双向容错合理四舍五入）。"""
    return _variant_set(_collect_numbers(report_text or ''))


def _derive_report_path(note_path: Path) -> Optional[Path]:
    """按 note 名自动推导同目录六维 md（daily_review_<X>_digest_note.md → daily_review_<X>.md）。"""
    m = re.match(r'^(daily_review_\d{8})_digest_note\.md$', note_path.name)
    if not m:
        return None
    sibling = note_path.parent / f'{m.group(1)}.md'
    return sibling if sibling.exists() else None


def _check_cited_grounded(note_text: Optional[str],
                          report_text: Optional[str]) -> Tuple[bool, str]:
    """规则⑧：来源括注（六维§X/图文§X/报告§X）数字必须真在六维 md 命中。"""
    if not report_text:
        return False, 'cited_grounded 需要 --report <六维md>（来源括注换源校验）'
    white = _report_whitelist_from_text(report_text)
    misses: List[str] = []
    for ln, line in enumerate((note_text or '').splitlines(), 1):
        if _NOTE_LINE.match(line):
            continue
        if _STRUCTURAL.search(line):
            continue
        for m in _NUM_WITH_UNIT.finditer(line):
            context = line[max(m.start() - 30, 0):min(m.end() + 30, len(line))]
            if _CITE_SELF.search(context) or _CITE_CSV.search(context):
                continue
            if not _CITE_MD.search(context):
                continue
            num = _normalize(m.group(1))
            if not num or num in ('0',):
                continue
            try:
                v = float(num)
            except ValueError:
                continue
            if '.' not in num and v < 100:
                continue
            if num in white or num.lstrip('-') in white:
                continue
            misses.append(f'L{ln}「{m.group(0).strip()}」 …{context.strip()}…')
    if misses:
        return False, (f'来源括注数字未在六维报告命中（{len(misses)} 处）: '
                       + '；'.join(misses[:8]))
    return True, ''


_RE_GATE_VETO_CLAIM = re.compile(r'弱档否决|整类关闭|零开放|闸门关闭|趋势闸门关闭')
_RE_GATE_OPEN_CLAIM = re.compile(r'四类候选全开')
_RE_GATE_CONDITIONAL = re.compile(r'若|时点|届时|场景|压制时|情景')
_MD_VETO_MARKERS = ('弱档判定生效', 'R1 因弱档否决不开放', 'R1 弱档否决明细',
                    '指数趋势闸门关闭', '情绪定位冰点', '情绪定位退潮',
                    '闸门：closed')


def _check_gate_semantics(note_text: Optional[str],
                          report_text: Optional[str]) -> Tuple[bool, str]:
    """规则⑨：note 闸门/否决归因不得与六维报告状态矛盾。"""
    if not report_text:
        return False, 'gate_semantics 需要 --report <六维md>（闸门语义一致性）'
    md_veto = any(k in report_text for k in _MD_VETO_MARKERS)
    md_open_contra = ('R1 因弱档否决不开放' in report_text
                      or '弱档判定生效（R1 不开放）' in report_text)
    problems: List[str] = []
    for ln, line in enumerate((note_text or '').splitlines(), 1):
        if (_RE_GATE_VETO_CLAIM.search(line) and not md_veto
                and not _RE_GATE_CONDITIONAL.search(line)):
            problems.append(f'L{ln} note 声称闸门/否决生效但六维报告无弱档/'
                            f'closed 标记：…{line.strip()[:50]}…')
        if _RE_GATE_OPEN_CLAIM.search(line) and md_open_contra:
            problems.append(f'L{ln} note 声称四类候选全开但六维报告标注 R1 '
                            f'弱档否决不开放：…{line.strip()[:50]}…')
    if problems:
        return False, (f'闸门/否决语义与六维报告矛盾（{len(problems)} 处）: '
                       + '；'.join(problems[:6]))
    return True, ''


# --------------------------------------------- 规则⑩ HTML 洁净度 & 主干精炼（T7 2026-12-02）

_RE_HTML_RAW_BOLD = re.compile(r'\*\*\S[^*<]*?\S\*\*')
_RE_HTML_RAW_HR = re.compile(r'<p>\s*(?:-{3,}|\*{3,})\s*</p>')
_RE_HTML_DUP_INTERP_H2 = re.compile(r'<h2>\s*复盘解读\s*</h2>\s*<h2>[^<]*复盘解读[^<]*</h2>')
_RE_TLDR_EXTRACT = re.compile(r'\*\*主干：(.+?)\*\*\s*$')


def _check_html_hygiene(digest_text: Optional[str]) -> Tuple[bool, str]:
    """规则⑩（T7）：扫描 digest.html 的速览框与解读区，阻断未渲染 Markdown 语法残留。"""
    if not digest_text:
        return True, ''
    # 剔除 <style>/<script> 后检查正文渲染区
    body = re.sub(r'<(style|script)[^>]*>.*?</\1>', '', digest_text, flags=re.S | re.I)
    # 聚焦速览框与复盘解读区（若无分区标记则检查全文，兼容精简单测夹具）
    zones: List[str] = []
    for pat in (r'<div class="tldr">.*?</div>', r'<div class="interp">.*?</div>'):
        zones.extend(re.findall(pat, body, flags=re.S))
    target = '\n'.join(zones) if zones else body
    issues: List[str] = []
    if _RE_HTML_RAW_BOLD.search(target):
        m = _RE_HTML_RAW_BOLD.search(target)
        issues.append(f'残留未转换粗体 {m.group(0)[:24]!r}')
    if '`' in target:
        issues.append('残留裸反引号(`)')
    if _RE_HTML_RAW_HR.search(target):
        issues.append('残留字面分隔线 <p>---</p>')
    if _RE_HTML_DUP_INTERP_H2.search(target):
        issues.append('存在重复「复盘解读」二级标题')
    if issues:
        return False, 'digest.html 渲染洁净度未通过（T7 规则⑩）：' + '；'.join(issues)
    return True, ''


def _check_trunk_concise(note_text: Optional[str], max_len: int = 65) -> Tuple[bool, str]:
    """规则⑪（T7）：主干句纯文本长度上限校验（≤65 字，防止百字流水账撑爆速览框）。"""
    for line in (note_text or '').splitlines():
        s = line.strip().lstrip('- ')
        m = _RE_TLDR_EXTRACT.match(s)
        if m:
            plain = re.sub(r'[`*]', '', m.group(1)).strip()
            if len(plain) > max_len:
                return False, f'主干句过长（{len(plain)} 字 > 上限 {max_len} 字），请收敛为状态+核心机制+闸门结论'
            return True, ''
    return True, ''


# ---------------------------------------------------------------- 结构规则库（P2-5 + T7）

def _cfg_sentiment_thresholds(cfg_text: str) -> Dict[str, Optional[str]]:
    """从 config.yaml 文本提取 sentiment_rules 段阈值（正则，不引 PyYAML）。"""
    m = re.search(r'sentiment_rules:\s*\n(.*?)(?=\n\S|\n\s*#|\Z)', cfg_text, re.S)
    seg = m.group(1) if m else ''

    def _f(key: str) -> Optional[str]:
        mm = re.search(rf'{key}:\s*([\d.]+)', seg)
        return mm.group(1) if mm else None

    return {'max_streak_gte': _f('max_streak_gte'),
            'premium_mean_gte': _f('premium_mean_gte'),
            'max_streak_lte': _f('max_streak_lte'),
            'burst_rate_gte': _f('burst_rate_gte'),
            'premium_mean_lte': _f('premium_mean_lte'),
            'breadth_ratio_gte': _f('breadth_ratio_gte')}


def _expect_thresholds(th: Dict[str, Optional[str]]) -> List[str]:
    """判据表渲染时应出现的阈值子串（与 digest.py criteria expr 同构；兼容旧版单测）。"""
    exp: List[str] = []
    if th.get('max_streak_gte'):
        exp.append(f"高度≥{th['max_streak_gte']}")
    if th.get('premium_mean_gte'):
        exp.append(f"溢价≥{th['premium_mean_gte']}%")
    if th.get('max_streak_lte'):
        exp.append(f"高度≤{th['max_streak_lte']}")
    if th.get('burst_rate_gte'):
        exp.append(f"炸板率≥{th['burst_rate_gte']}")
    if th.get('premium_mean_lte') is not None:
        exp.append(f"溢价均值≤{th['premium_mean_lte']}%")
    if th.get('breadth_ratio_gte'):
        exp.append(f"涨跌家数比≥{th['breadth_ratio_gte']}")
    return exp


def _burst_threshold_variants(raw_val: str) -> List[str]:
    """炸板率阈值双形态兼容：0.5（历史归档）与 50.0% / 50%（T2 修正后百分数展示）。"""
    variants = [f'炸板率≥{raw_val}']
    try:
        v = float(raw_val)
        if 0 < v <= 1.0:
            variants.append(f'炸板率≥{v:.1%}')
            variants.append(f'炸板率≥{v:.0%}')
    except ValueError:
        pass
    return variants


_RE_TLDR_TRUNK = re.compile(r'\*\*主干：.+\*\*')
STRUCTURAL_RULES = [
    ('glossary', 'digest',
     lambda t, c: ('<details>' in t and '口径字典' in t,
                   'digest.html 缺折叠式口径字典（P1-2）')),
    ('chan_cross', 'note',
     lambda t, c: ('缠论候选×存疑' in t,
                   'digest_note 缺"缠论候选×存疑"交叉披露行（P0-7 报告层）')),
    ('chan_criteria', 'digest',
     lambda t, c: (re.search(r'&lt;\s*1\s*即背驰|<\s*1\s*即背驰', t) is not None,
                   'digest.html 缺背驰入选口径注记（|Σhist₂|/|Σhist₁| < 1 即背驰，P1-8）')),
    ('criteria_cfg', 'digest+config',
     lambda t, c: _check_criteria_cfg(t, c)),
    ('pool_style', 'note',
     lambda t, c: ('观察池（非推荐）' in t,
                   'digest_note 操作池表头须含"观察池（非推荐）"（P2-1）')),
    ('note_trunk', 'note',
     lambda t, c: (any(_RE_TLDR_TRUNK.match(l.strip().lstrip('- '))
                       for l in (t or '').splitlines()),
                   'digest_note 缺「**主干：…**」独立行（页首速览框提取契约，T1）')),
    ('note_bias', 'note',
     lambda t, c: (any('**基准倾向**：' in l for l in (t or '').splitlines()),
                   'digest_note 缺「**基准倾向**：」行（页首速览框提取契约，T1）')),
    ('cited_grounded', 'note+report',
     lambda t, r: _check_cited_grounded(t, r)),
    ('gate_semantics', 'note+report',
     lambda t, r: _check_gate_semantics(t, r)),
    ('html_hygiene', 'digest',
     lambda t, c: _check_html_hygiene(t)),
    ('trunk_concise', 'note',
     lambda t, c: _check_trunk_concise(t)),
]


def _check_criteria_cfg(digest_text: str, cfg_text: Optional[str]) -> Tuple[bool, str]:
    """判据表阈值与 config sentiment_rules 逐值一致（兼容炸板率小数与百分数双口径）。"""
    if not cfg_text:
        return False, 'criteria_cfg 规则需要 --config <config.yaml>'
    th = _cfg_sentiment_thresholds(cfg_text)
    missing: List[str] = []
    for e in _expect_thresholds(th):
        if e.startswith('炸板率≥') and th.get('burst_rate_gte'):
            if not any(v in digest_text for v in _burst_threshold_variants(th['burst_rate_gte'])):
                missing.append(f"炸板率≥{float(th['burst_rate_gte']):.1%}（或 {e}）")
        elif e not in digest_text:
            missing.append(e)
    if missing:
        return False, f'digest.html 判据表阈值与 config 不一致，缺: {missing}'
    return True, '判据表阈值与 config 逐值一致'


def run_structural_rules(note_path: Optional[Path], digest_path: Optional[Path],
                         config_path: Optional[Path],
                         report_path: Optional[Path] = None) -> List[str]:
    """执行结构规则库，返回失败说明清单（空 = 全绿）。"""
    if digest_path is None:
        return []
    note_text = note_path.read_text(encoding='utf-8') if note_path else None
    digest_text = digest_path.read_text(encoding='utf-8')
    cfg_text = config_path.read_text(encoding='utf-8') if config_path else None
    report_text = report_path.read_text(encoding='utf-8') if report_path else None
    failures: List[str] = []
    for name, target, fn in STRUCTURAL_RULES:
        if target == 'digest+config' and cfg_text is None:
            failures.append('[criteria_cfg] 需要 --config <config.yaml> '
                            '（判据表阈值与 config 逐值比对）')
            continue
        if target == 'note+report':
            ok, why = fn(note_text, report_text)
        else:
            ok, why = fn(digest_text if 'digest' in target else note_text,
                         cfg_text)
        if not ok:
            failures.append(f'[{name}] {why}')
    return failures


def _anchor_days(report: str) -> Dict[str, str]:
    return dict(re.findall(r'^\| (恒生指数|纳斯达克)（(\d{8})） \|', report, re.M))


def _p2_freshness(report: str, report_path: Path, dates: Dict[str, str]) -> str:
    if not re.search(r'^实际触发档：P2\b', report, re.M):
        return ''
    previous = re.search(r'上一交易日 (\d{8})', report)
    previous_path = report_path.with_name(f'daily_review_{previous[1]}.md') if previous else None
    prior: Dict[str, str] = {}
    if previous_path and previous_path.is_file():
        source = previous_path.read_text(encoding='utf-8')
        if source.startswith(f'# 每日复盘报告（锚定日 {previous[1]}）'):
            prior = _anchor_days(source)
    anchors = ('恒生指数', '纳斯达克')
    if not all(name in dates and name in prior for name in anchors):
        return '；昨日情景机械分档 P2，基准或报价日期待核，不计有效核验'
    if any(dates[name] <= prior[name] for name in anchors):
        return '；昨日情景机械分档 P2，两锚未全部更新，不计有效核验'
    return '；昨日情景两锚日期均已更新，P2 仍须核对两项实际变动'


def digest_facts(csv_path: Path, report_path: Path) -> List[str]:
    """从同日底稿提取可直接用于解读的三条机器事实行（Codex 11-18 合并入仓）。"""
    report = report_path.read_text(encoding='utf-8')
    anchor = re.match(r'# 每日复盘报告（锚定日 (\d{8})）', report)
    if not anchor or csv_path.stem != f'daily_review_{anchor[1]}':
        raise ValueError('六维标题锚定日与 daily_review CSV 文件名不匹配')
    columns = ('R1梯队接力', 'R2主线跟随', 'R3趋势新高', 'R4机构席位')
    counts = dict.fromkeys(columns, 0)
    with csv_path.open(encoding='utf-8-sig', newline='') as stream:
        reader = csv.DictReader(stream)
        if not set(columns).issubset(reader.fieldnames or ()):
            raise ValueError('CSV 缺 R1–R4 理由列，不能生成命中数')
        rows = 0
        for row in reader:
            rows += 1
            for column in columns:
                if row[column] is None:
                    raise ValueError(f'CSV 第 {reader.line_num} 行缺列')
                value = row[column].strip()
                counts[column] += value not in ('', '否', '数据不足', '错误')
        if not rows:
            raise ValueError('CSV 无数据行，不能当作零命中')
    sectors = re.search(r'^### 行业涨跌榜（今日，等权）\n\s*'
                        r'\| 行业 \| 等权涨跌幅% \| 样本数 \|\n'
                        r'\|[-| ]+\|\n((?:^\|[^\n]+\|$\n?)+)', report, re.M)
    positive = []
    if sectors:
        for line in sectors[1].splitlines():
            name, change, _ = (cell.strip() for cell in line.strip('|').split('|'))
            if float(change) > 0:
                positive.append(f'{name} {float(change):+g}%')
    visible = '、'.join(positive) or ('未见正值' if sectors else '待补')
    dates = _anchor_days(report)
    return [
        '过滤前规则命中：' + '、'.join(f'{key[:2]} {count} 只' for key, count in counts.items())
        + '；非报告观察池（计算：当日链 R 列理由串）。',
        f'当日一级行业榜已展示的上涨项：{visible}（六维§三）。',
        '盘前基准实际交易日：' + '、'.join(f'{name} {dates.get(name, "待核")}'
                                     for name in ('恒生指数', '纳斯达克'))
        + _p2_freshness(report, report_path, dates) + '（六维§六）。',
    ]


def check_fact_lines(facts: List[str], note: str, digest: str) -> List[str]:
    """核对 note 与 digest.html 是否准确承载三条机器底稿事实且正文无互斥断言。"""
    lines = note.splitlines()
    failures: List[str] = []
    unescaped_digest = html.unescape(digest or '')
    for fact in facts:
        prefix = '- ' + fact.split('：', 1)[0] + '：'
        if [line for line in lines if line.startswith(prefix)] != ['- ' + fact]:
            failures.append(f'[底稿事实] note 缺失、重复或不符：{fact}')
        if fact not in unescaped_digest:
            failures.append(f'[底稿事实] HTML 未同步：{fact}')
    counts = dict(re.findall(r'(R[1-4]) (\d+) 只', facts[0]))
    sectors = re.findall(r'(?:：|、)([^：、]+?) \+[\d.]+%', facts[1])
    for number, line in enumerate(lines, 1):
        for sentence in re.split(r'[。！？|]', line):
            if re.search(r'(?:过滤前|链.{0,16}全量|底表.{0,8}命中)', sentence):
                if not re.search(r'昨日|历史|滚动|上日', sentence):
                    for rule, count in re.findall(
                            r'(R[1-4])\s*(?:梯队接力|主线跟随|趋势新高|机构席位)?\s*'
                            r'(?:命中\s*)?(\d+)\s*[只家]', sentence):
                        if count != counts[rule]:
                            failures.append(f'[底稿事实] L{number} 过滤前 {rule} 是 {counts[rule]} 只，不是 {count}')
            for clause in re.split(r'[；;]', sentence):
                if not (('行业榜' in clause or '一级行业' in clause or
                         (re.search(r'当日|今日', clause) and any(name in clause for name in sectors)))):
                    continue
                if re.search(r'二级|概念|题材|\d+\s*日|五日|昨日|若|假设', clause):
                    continue
                exclusive = re.search(r'独涨|独红|唯[一二][红涨]', clause)
                if exclusive and len(sectors) > (2 if '二' in exclusive[0] else 1):
                    failures.append(
                        f'[底稿事实] L{number} 请复核“{exclusive[0]}”：当日一级行业榜至少有 {len(sectors)} 个上涨项'
                    )
    return failures


def _can_check_fact_lines(csv_path: Optional[Path], report_path: Optional[Path]) -> bool:
    """判断是否为完整生产底稿（含 R1–R4 列的 daily_review CSV + 标准六维标题），避免误伤精简单测。"""
    if not (csv_path and report_path and csv_path.exists() and report_path.exists()):
        return False
    try:
        head = report_path.read_text(encoding='utf-8')[:120]
        if not re.match(r'# 每日复盘报告（锚定日 \d{8}）', head):
            return False
        with csv_path.open(encoding='utf-8-sig', newline='') as stream:
            reader = csv.reader(stream)
            cols = next(reader, [])
        return {'R1梯队接力', 'R2主线跟随', 'R3趋势新高', 'R4机构席位'}.issubset(set(cols))
    except Exception:
        return False


def validate_digest_bundle(
    note_path: Path,
    csv_path: Optional[Path] = None,
    meta_path: Optional[Path] = None,
    digest_path: Optional[Path] = None,
    config_path: Optional[Path] = None,
    report_path: Optional[Path] = None,
    hk_csv_path: Optional[Path] = None,
    overseas_csv_path: Optional[Path] = None,
    reconcile_path: Optional[Path] = None,
    strict: bool = False,
    check_facts: bool = True,
) -> Dict[str, Any]:
    """编程接口：一次性执行结构门禁 + 底稿事实校验 + 跨链数字白名单 + 语汇/骨架扫描。"""
    if report_path is None:
        report_path = _derive_report_path(note_path)

    failures = run_structural_rules(note_path, digest_path, config_path, report_path)
    if check_facts and digest_path and _can_check_fact_lines(csv_path, report_path):
        try:
            facts = digest_facts(csv_path, report_path)
            failures.extend(check_fact_lines(
                facts,
                note_path.read_text(encoding='utf-8'),
                digest_path.read_text(encoding='utf-8'),
            ))
        except (ValueError, OSError, csv.Error) as error:
            failures.append(f'[底稿事实] {error}')
    if failures:
        return {
            'ok': False,
            'exit_code': 1,
            'structural_failures': failures,
            'warns': [],
            'leaks': [],
            't5_hits': [],
            'pool_hits': [],
            'whitelist_size': 0,
            'extra_sources': {},
            'report_path': str(report_path) if report_path else None,
        }

    whitelist: Set[str] = set()
    extra_sources: Dict[str, Optional[Path]] = {}
    if csv_path and csv_path.exists():
        whitelist |= _csv_whitelist(csv_path)
        extra_sources = _discover_extra_whitelist_paths(
            csv_path, note_path,
            hk_csv=hk_csv_path,
            overseas_csv=overseas_csv_path,
            reconcile_json=reconcile_path,
        )
        for key in ('hk_csv', 'overseas_csv'):
            p = extra_sources.get(key)
            if p and p.exists():
                whitelist |= _variant_set(_csv_whitelist(p))
        rec_p = extra_sources.get('reconcile_json')
        if rec_p and rec_p.exists():
            whitelist |= _meta_whitelist(rec_p)
    else:
        if hk_csv_path and hk_csv_path.exists():
            whitelist |= _variant_set(_csv_whitelist(hk_csv_path))
        if overseas_csv_path and overseas_csv_path.exists():
            whitelist |= _variant_set(_csv_whitelist(overseas_csv_path))
        if reconcile_path and reconcile_path.exists():
            whitelist |= _meta_whitelist(reconcile_path)

    if meta_path and meta_path.exists():
        whitelist |= _meta_whitelist(meta_path)
    if report_path is not None and report_path.exists():
        whitelist |= _report_whitelist_from_text(
            report_path.read_text(encoding='utf-8'))

    warns = check_note(note_path, whitelist)
    leaks = check_impl_leak(note_path)
    t5_hits = (check_ticket_leak(note_path) + check_nested_paren(note_path)
               + check_disclaimer(note_path))
    pool_hits = check_pool_order(note_path, csv_path) if (csv_path and csv_path.exists()) else []

    has_warn = bool(warns or leaks or t5_hits or pool_hits)
    exit_code = 1 if (strict and has_warn) else 0
    return {
        'ok': exit_code == 0,
        'exit_code': exit_code,
        'structural_failures': [],
        'warns': warns,
        'leaks': leaks,
        't5_hits': t5_hits,
        'pool_hits': pool_hits,
        'whitelist_size': len(whitelist),
        'extra_sources': {k: str(v) if v else None for k, v in extra_sources.items()},
        'report_path': str(report_path) if report_path else None,
    }


def format_validation_report(
    res: Dict[str, Any],
    note_path: Path,
    digest_path: Optional[Path] = None,
    config_path: Optional[Path] = None,
    report_path: Optional[Path] = None,
) -> List[str]:
    """将 validate_digest_bundle 结果格式化为终端可读行列表。"""
    lines: List[str] = []
    failures = res.get('structural_failures') or []
    if failures:
        lines.append(f'✗ 结构校验失败 {len(failures)} 条（P2-5/T7 规则库，硬失败阻断发布）：')
        for f in failures:
            lines.append(f'  {f}')
        lines.append('\n处置：按规则补齐对应内容后重跑；不得以 --strict 或 --skip-check 规避结构失败。')
        return lines

    if digest_path:
        rpt_name = Path(res['report_path']).name if res.get('report_path') else (
            report_path.name if report_path else '未提供')
        lines.append(
            f'✓ 结构校验通过（{len(STRUCTURAL_RULES)} 条规则，'
            f'digest={digest_path.name}, '
            f'config={"有" if config_path else "未提供"}, '
            f'report={rpt_name}）'
        )

    warns = res.get('warns') or []
    leaks = res.get('leaks') or []
    t5_hits = res.get('t5_hits') or []
    pool_hits = res.get('pool_hits') or []
    if not warns and not leaks and not t5_hits and not pool_hits:
        extra_bits = [Path(v).name for v in (res.get('extra_sources') or {}).values() if v]
        extra_txt = f'；自动并入 {", ".join(extra_bits)}' if extra_bits else ''
        lines.append(
            f'✓ 数字白名单校验通过：{note_path.name} 全部数字已接地'
            f'（白名单 {res.get("whitelist_size", 0)} 个值{extra_txt}）；'
            '语汇边界与骨架扫描通过（P2-8/T5）'
        )
        return lines

    if warns:
        lines.append(f'⚠ WARN {len(warns)} 个数字未接地（不在三链 CSV/报告/meta/对账清单/'
                     f'已标注推断），必须逐个人工核对并在输出点名：')
        for w in warns:
            lines.append(f"  L{w['line']}: 「{w['num']}」 …{w['context']}…")
    if leaks:
        lines.append(f'⚠ WARN {len(leaks)} 处实现细节疑似外漏正文（P2-8 语汇边界：'
                     'config 键名/时钟时间戳不入用户面正文；表格行与 > 注记行豁免）：')
        for lk in leaks:
            lines.append(f"  L{lk['line']}: 「{lk['num']}」 …{lk['context']}…")
    if t5_hits:
        lines.append(f'⚠ WARN {len(t5_hits)} 处骨架语汇违例（T5：工单号/嵌套括注/'
                     '免责重复——新 note 起目标恒 0，存量 note 属预期）：')
        for lk in t5_hits:
            lines.append(f"  L{lk['line']}: 「{lk['num']}」 …{lk['context']}…")
    if pool_hits:
        lines.append(f'⚠ WARN {len(pool_hits)} 处精选池行序/子集违例（T5.2 表内自洽）：')
        for lk in pool_hits:
            lines.append(f"  L{lk['line']}: 「{lk['num']}」 …{lk['context']}…")
    lines.append('\n纪律：数字逐条确认是「合法推断」则补（推断）标注，无法确认则改写或删除；'
                 '实现细节移入质量点名表说明列或删除；骨架违例按 SKILL.md V5.0 修订后重写。')
    return lines


def main(argv: Optional[Sequence[str]] = None) -> int:
    ap = argparse.ArgumentParser(description='digest 数字白名单 + 结构与 HTML 洁净度校验')
    ap.add_argument('--note', default=None, help='digest_note.md 路径（发布校验必需）')
    ap.add_argument('--print-facts', action='store_true',
                    help='从 --csv 和 --report 提取三条底稿事实行，不写文件')
    ap.add_argument('--csv', required=True, help='当日 daily_review CSV 路径')
    ap.add_argument('--meta', default=None, help='报告 meta.json 路径（可选）')
    ap.add_argument('--digest', default=None,
                    help='digest.html 路径（提供则执行结构与 HTML 洁净度规则）')
    ap.add_argument('--config', default=None,
                    help='config.yaml 路径（criteria_cfg 规则需要）')
    ap.add_argument('--report', default=None,
                    help='六维报告 md 路径（规则⑧⑨需要；缺省按 note 同目录自动推导）')
    ap.add_argument('--hk-csv', default=None, help='港股链 hk_stock_review CSV（可选，缺省自动发现）')
    ap.add_argument('--overseas-csv', default=None, help='外围链 overseas_index_scan CSV（可选，缺省自动发现）')
    ap.add_argument('--reconcile', default=None, help='盘后包对账清单 JSON（可选，缺省自动发现）')
    ap.add_argument('--strict', action='store_true',
                    help='存在 WARN 时退出码 1（默认 0）')
    args = ap.parse_args(argv)

    csv_path = Path(args.csv)
    if args.print_facts:
        if not args.report or args.note or args.digest:
            ap.error('--print-facts 需要 --report，不能替代 --note/--digest 发布校验')
        try:
            for fact in digest_facts(csv_path, Path(args.report)):
                print('- ' + fact)
        except (ValueError, OSError, csv.Error) as error:
            print(f'[error] {error}', file=sys.stderr)
            return 2
        return 0
    if not args.note:
        ap.error('发布校验必须提供 --note')
    note_path = Path(args.note)
    for p, name in ((note_path, 'note'), (csv_path, 'csv')):
        if not p.exists():
            print(f'[error] {name} 不存在: {p}', file=sys.stderr)
            return 2

    digest_path = Path(args.digest) if args.digest else None
    config_path = Path(args.config) if args.config else None
    meta_path = Path(args.meta) if args.meta else None
    hk_csv = Path(args.hk_csv) if args.hk_csv else None
    ov_csv = Path(args.overseas_csv) if args.overseas_csv else None
    rec_json = Path(args.reconcile) if args.reconcile else None

    for p, name in ((digest_path, 'digest'), (config_path, 'config')):
        if p and not p.exists():
            print(f'[error] {name} 不存在: {p}', file=sys.stderr)
            return 2
    report_path = Path(args.report) if args.report else _derive_report_path(note_path)
    if report_path is not None and not report_path.exists():
        print(f'[error] report 不存在: {report_path}', file=sys.stderr)
        return 2

    res = validate_digest_bundle(
        note_path=note_path,
        csv_path=csv_path,
        meta_path=meta_path,
        digest_path=digest_path,
        config_path=config_path,
        report_path=report_path,
        hk_csv_path=hk_csv,
        overseas_csv_path=ov_csv,
        reconcile_path=rec_json,
        strict=args.strict,
    )
    for line in format_validation_report(
        res, note_path, digest_path=digest_path,
        config_path=config_path, report_path=report_path,
    ):
        print(line)
    return int(res['exit_code'])


if __name__ == '__main__':
    sys.exit(main())
