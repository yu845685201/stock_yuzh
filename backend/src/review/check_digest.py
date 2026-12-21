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
_CITE_CSV = re.compile(r'(?:CSV:|链CSV|报告meta|对账报告|采集记录|巡检报告|外围日线记录)')
#: 来源括注（V4.3 A3 规则⑧：不再豁免放行，改对照 --report 六维 md 白名单校验；
#: W2 2026-10-25 起新 note 统一（六维§X/图文§X），（报告§X 旧格式保留接受兼容历史存量）
_CITE_MD = re.compile(r'(?:报告§|六维§|图文§)')
#: 句读符（来源括注提取不得跨越；括号整体优先于内部句读）
_SENTENCE_BREAKS = '。！？；!?;'


def _num_source_annotation(line: str, start: int, end: int) -> str:
    """提取数字所属括注的内部文本；无括注返回 ''。

    堵两类洞（2026-12-18 实测）：
    ① 30 字符窗口向左跨过句号抓到前句括注——20261211 历史归档 L145「436」
      被前句（六维§六）误判为 MD 来源；
    ② 正文裸词「对账报告显示…99999」无任何括号也被当作来源标签静默免检。
    规则：右置括注——括号起点位于数字之后、本句第一个句读符之前；
    左置括注——「（CSV:…）计 217 日」形态，取本句内向左最近的完整括注，
    其闭合点距数字 ≤20 字符；两种形态都不越过句读符，括注内部
    （如「六维§一；CSV:外围指数链」）不受内部句读截断，取配对括号整体。
    """
    brk = len(line)
    for ch in _SENTENCE_BREAKS:
        idx = line.find(ch, end)
        if idx != -1 and idx < brk:
            brk = idx
    # 右置扫描：句内 [end, brk] 全部配对括号，优先返回命中来源标签的
    # 那一对——防止「（含次新股）数据不足（CSV:…）」被普通解释括号
    # 提前截断而漏看句尾来源括注（2026-12-18 走读补丁）。
    pairs: List[str] = []
    cursor = end
    while True:
        open_idx = -1
        for ch in '（(':
            idx = line.find(ch, cursor)
            if idx != -1 and (open_idx == -1 or idx < open_idx):
                open_idx = idx
        if open_idx == -1 or open_idx > brk:
            break
        close_idx = -1
        for ch in '）)':
            idx = line.find(ch, open_idx + 1)
            if idx != -1 and (close_idx == -1 or idx < close_idx):
                close_idx = idx
        if close_idx == -1:
            break
        pairs.append(line[open_idx + 1:close_idx])
        cursor = close_idx + 1
    for inner in pairs:
        if _CITE_MD.search(inner) or _CITE_CSV.search(inner):
            return inner
    if pairs:
        return pairs[0]
    # 左置括注：本句（上一句读符之后）内向左最近的完整括注，紧邻数字。
    seg_start = 0
    for ch in _SENTENCE_BREAKS:
        idx = line.rfind(ch, 0, start)
        if idx != -1 and idx + 1 > seg_start:
            seg_start = idx + 1
    # m 坐标相对切片起点 seg_start；距离须用同一坐标系
    # （切片终点即数字起点，括注闭合在数字之前由切片天然保证）。
    heads = [m for m in re.finditer(r'[（(]([^（）)]+)[）)]', line[seg_start:start])
             if (start - seg_start) - m.end() <= 20]
    if heads:
        return heads[-1].group(1)
    return ''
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
            annotation = _num_source_annotation(line, m.start(), m.end())
            if _CITE_SELF.search(context) or _CITE_CSV.search(annotation):
                continue                        # 诚实推断标注 / 括注内 CSV·meta 机器产物
            if _CITE_MD.search(annotation):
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
        out.add(str(int(round(v))))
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
                          report_text: Optional[str],
                          csv_whitelist: Optional[Set[str]] = None) -> Tuple[bool, str]:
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
            if _CITE_SELF.search(context):
                continue
            annotation = _num_source_annotation(line, m.start(), m.end())
            has_csv = _CITE_CSV.search(annotation) is not None
            has_md = _CITE_MD.search(annotation) is not None
            if not has_md:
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
            if (num in white or num.lstrip('-') in white
                    or (has_csv and csv_whitelist and
                        (num in csv_whitelist or num.lstrip('-') in csv_whitelist))):
                continue
            misses.append(f'L{ln}「{m.group(0).strip()}」 …{context.strip()}…')
    if misses:
        return False, (f'来源括注数字未在六维报告命中（{len(misses)} 处）: '
                       + '；'.join(misses[:8]))
    return True, ''



_RULE_NAMES = {'R1': '梯队接力', 'R2': '主线跟随', 'R3': '趋势新高', 'R4': '机构席位'}
#: 排他性开放声明的规则表达式捕获体与触发形态（规则⑨两遍扫描共用）
_RE_EXCLUSIVE_OPEN_BODY = re.compile(
    r'(?:正式|观察)?池[^\n。；]{0,18}?(?:仅|只)(?:保留|发布|开放)\s*'
    r'((?:R[1-4](?:\s*(?:-|至|~|～)\s*R[1-4])?)(?:[、,，]\s*R[1-4])*)')
_RE_EXCLUSIVE_OPEN_TRIGGER = re.compile(
    r'(?:正式|观察)?池[^\n。；]{0,18}?(?:仅|只)(?:保留|发布|开放)')
_RE_GATE_VETO_CLAIM = re.compile(r'弱档否决|整类关闭|零开放|闸门关闭|趋势闸门关闭')
_RE_GATE_OPEN_CLAIM = re.compile(r'四类候选全开')
_RE_GATE_CONDITIONAL = re.compile(r'若|时点|届时|场景|压制时|情景')
_MD_VETO_MARKERS = ('弱档判定生效', 'R1 因弱档否决不开放', 'R1 弱档否决明细',
                    '指数趋势闸门关闭', '情绪定位冰点', '情绪定位退潮', '闸门：closed')


def _expand_rule_expr(expr: str) -> Set[str]:
    """展开 R2-R4 / R2至R4 / R2、R3、R4 等规则表达。"""
    rules = set(re.findall(r'R[1-4]', expr or ''))
    for m in re.finditer(r'R([1-4])\s*(?:-|至|~|～)\s*R([1-4])', expr or ''):
        lo, hi = int(m.group(1)), int(m.group(2))
        rules.update(f'R{i}' for i in range(min(lo, hi), max(lo, hi) + 1))
    return rules


def _report_open_rules(report_text: str) -> Set[str]:
    """提取六维报告的正式开放规则集合，展开连续规则区间。"""
    text = report_text or ''
    matches = re.findall(r'候选开放度[^\n]{0,220}?((?:R[1-4][、,，至\-~～\s]*)+开放)', text)
    rules: Set[str] = set()
    for m in matches:
        rules.update(_expand_rule_expr(m))
    if not rules:
        for m in re.findall(r'((?:R[1-4][、,，至\-~～\s]*)+)开放', text):
            rules.update(_expand_rule_expr(m))
    return rules


def _report_closed_rules(report_text: str) -> Set[str]:
    """提取报告明确关闭/否决/暂停的 R 规则。"""
    closed: Set[str] = set()
    pattern = re.compile(
        r'((?:R[1-4](?:\s*(?:-|至|~|～)\s*R[1-4])?)(?:[、,，]\s*R[1-4])*)'
        r'(?:(?!R[1-4]|开放|放行)[^\n。；,，]){0,32}(?:不开放|关闭|否决|暂停)')
    for m in pattern.finditer(report_text or ''):
        closed.update(_expand_rule_expr(m.group(1)))
    return closed

def _report_candidate_total(report_text: str) -> Optional[int]:
    text = report_text or ''
    patterns = (
        r'正式右侧候选为\s*(\d+)\s*只',
        r'合计正式发布\s*(\d+)\s*只',
        r'正式发布\s*(\d+)\s*只',
    )
    vals = [int(v) for pat in patterns for v in re.findall(pat, text)]
    return vals[0] if vals else None


def _check_gate_semantics(note_text: Optional[str],
                          report_text: Optional[str]) -> Tuple[bool, str]:
    """规则⑨：闸门、开放池集合、正式人数和精选池规则必须与报告一致。"""
    if not report_text:
        return False, 'gate_semantics 需要 --report <六维md>（闸门语义一致性）'
    md_veto = any(k in report_text for k in _MD_VETO_MARKERS)
    closed_rules = _report_closed_rules(report_text)
    open_rules = _report_open_rules(report_text)
    total = _report_candidate_total(report_text)
    problems: List[str] = []
    # 第一遍：收集排他性开放声明，补集并入精选池内部自洽校验
    # （前文声称"仅保留 R2"则精选池出现 R1/R3/R4 标的即内部矛盾）。
    exclusive_claims: List[Set[str]] = []
    for line in (note_text or '').splitlines():
        exclusive = re.search(_RE_EXCLUSIVE_OPEN_BODY, line)
        if exclusive or re.search(_RE_EXCLUSIVE_OPEN_TRIGGER, line):
            stated = _expand_rule_expr(exclusive.group(1)) if exclusive else set()
            if not stated:
                for code, label in _RULE_NAMES.items():
                    if label in line:
                        stated.add(code)
            if stated:
                exclusive_claims.append(stated)
    declared_closed: Set[str] = set()
    if exclusive_claims:
        first = exclusive_claims[0]
        if any(c != first for c in exclusive_claims):
            problems.append(f'排他性开放声明互相矛盾：'
                            f'{[sorted(c) for c in exclusive_claims][:4]}')
        declared_closed = {'R1', 'R2', 'R3', 'R4'} - first
    effective_closed = closed_rules | declared_closed
    # 第二遍：逐行检查。精选池表格以**表格块**为单位判定——表头含
    # 「精选观察池」即池表；节标题/正文提及「精选观察池」时其**首个**
    # 表格块亦按池表处理；表格块结束（遇非 | 行）立即复位，防止作用域
    # 泄漏到同节后续核对表（20261217 样板「首开股份 R1 弱档否决关闭」误报）。
    section_is_pool = False
    first_table_in_section = False
    table_header: Optional[str] = None
    in_pool_table = False
    for ln, line in enumerate((note_text or '').splitlines(), 1):
        stripped = line.strip()
        if stripped.startswith('#'):
            section_is_pool = '精选观察池' in stripped
            first_table_in_section = section_is_pool
            table_header = None
            in_pool_table = False
        elif not stripped.startswith('|'):
            if '精选观察池' in line:
                section_is_pool = True
                first_table_in_section = True
            table_header = None
            in_pool_table = False
        elif table_header is None:
            table_header = stripped
            if '精选观察池' in table_header:
                in_pool_table = True
            elif section_is_pool and first_table_in_section:
                in_pool_table = True
            first_table_in_section = False
        if (_RE_GATE_VETO_CLAIM.search(line) and not md_veto
                and not _RE_GATE_CONDITIONAL.search(line)):
            problems.append(f'L{ln} note 声称闸门/否决生效但六维报告无弱档/closed 标记：…{line.strip()[:50]}…')
        if _RE_GATE_OPEN_CLAIM.search(line) and closed_rules:
            problems.append(f'L{ln} note 声称四类候选全开但六维报告关闭 {sorted(closed_rules)}：…{line.strip()[:50]}…')
        # 排他性开放声明必须与报告开放集合完全相等。
        exclusive = re.search(_RE_EXCLUSIVE_OPEN_BODY, line)
        if exclusive or re.search(_RE_EXCLUSIVE_OPEN_TRIGGER, line):
            stated = _expand_rule_expr(exclusive.group(1)) if exclusive else set()
            if not stated:
                for code, label in _RULE_NAMES.items():
                    if label in line:
                        stated.add(code)
            if stated and open_rules and stated != open_rules:
                problems.append(f'L{ln} 排他性开放集合 {sorted(stated)} 与报告 {sorted(open_rules)} 不一致')
        # 任何明确的“正式池/正式发布候选 N 只”均核对人数，历史/前日句跳过。
        if total is not None and not re.search(r'昨日|前日|历史|回测|原始命中', line):
            if re.search(r'(?:正式(?:右侧)?(?:观察)?候选|正式观察池|正式池|正式发布)[^\n。；]{0,25}?\d+\s*只', line):
                for raw in re.findall(r'(?:正式(?:右侧)?(?:观察)?候选|正式观察池|正式池|正式发布)[^\n。；]{0,25}?(\d+)\s*只', line):
                    if int(raw) != total:
                        problems.append(f'L{ln} 正式候选人数 {raw} 与报告 {total} 不一致')
        # 精选池表格中出现关闭规则（报告关闭 ∪ 前文排他声明补集）即冲突；
        # 普通正文解释关闭原因不受影响。
        if in_pool_table and effective_closed and stripped.startswith('|'):
            code = re.search(r'\b(\d{6})\b', line)
            row_rules = _expand_rule_expr(line)
            conflicts = row_rules & effective_closed
            if code and conflicts:
                problems.append(f'L{ln} 精选池表格出现已关闭规则 {sorted(conflicts)}')
    if problems:
        return False, f'闸门/候选池语义与六维报告矛盾（{len(problems)} 处）：' + '；'.join(problems[:8])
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
    ('domain_bounds', 'note+report',
     lambda t, r: (True, '')),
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
                         report_path: Optional[Path] = None,
                         citation_whitelist: Optional[Set[str]] = None,
                         csv_path: Optional[Path] = None,
                         hk_csv_path: Optional[Path] = None,
                         overseas_csv_path: Optional[Path] = None,
                         meta_path: Optional[Path] = None) -> List[str]:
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
            if name == 'cited_grounded':
                ok, why = _check_cited_grounded(note_text, report_text, citation_whitelist)
            elif name == 'domain_bounds':
                issues = _domain_bounds(note_text or '', report_text, csv_path,
                                        overseas_csv_path=overseas_csv_path,
                                        hk_csv_path=hk_csv_path)
                issues.extend(_check_false_lhb_failure(note_text or '', report_text or '',
                                                       meta_path))
                ok, why = (not issues, '；'.join(issues[:12]))
            else:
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



def _read_csv_rows(path: Optional[Path]) -> List[Dict[str, str]]:
    if not path or not path.exists():
        return []
    try:
        with path.open(encoding='utf-8-sig', newline='') as fh:
            return list(csv.DictReader(fh))
    except (OSError, csv.Error):
        return []


def _is_yes(value: Any) -> bool:
    return str(value or '').strip() in {'是', 'Y', 'YES', 'True', 'true', '1'}


def _note_check_units(line: str) -> List[str]:
    """断言粒度单元：表格行拆成单元格，普通行按句读拆分；单元格内再按句读拆。

    同一行混排多个业务维度（如「5日差」与「溢价」）时，榜首名断言必须在
    各自单元内成立，防止借相邻维度的命中漏检。
    """
    if line.strip().startswith('|'):
        cells = line.strip().strip('|').split('|')
    else:
        cells = [line]
    units: List[str] = []
    for cell in cells:
        units.extend(seg for seg in re.split(r'[。；]', cell) if seg.strip())
    return units


def _domain_bounds(note_text: str, report_text: Optional[str],
                   csv_path: Optional[Path], overseas_csv_path: Optional[Path] = None,
                   hk_csv_path: Optional[Path] = None) -> List[str]:
    """规则⑫：绑定业务主语的计数、外围行和 AH 极值必须对拍同批底稿。"""
    failures: List[str] = []
    rows = _read_csv_rows(csv_path)
    fields = set(rows[0]) if rows else set()
    def count_yes(field: str) -> Optional[int]:
        return sum(_is_yes(r.get(field)) for r in rows) if field in fields else None
    anchors = {
        '涨停': count_yes('是否涨停'),
        '跌停': count_yes('是否跌停'),
        '炸板': count_yes('是否炸板'),
    }
    # 归因计数必须是涨停子集，防止旧日 56 撞过小整数豁免。
    attr = [r for r in rows if _is_yes(r.get('是否涨停'))]
    if attr and '涨停归因' in fields:
        n_unidentified = sum('未识别' in str(r.get('涨停归因') or '') for r in attr)
        for ln, line in enumerate(note_text.splitlines(), 1):
            if '未识别' not in line or re.search(r'昨日|前日|历史|回测', line):
                continue
            m = re.search(
                r'(?:(\d+)\s*只(?:中\s*(\d+)\s*只)?\s*未识别|'
                r'未识别(?:催化)?[^0-9]{0,10}(\d+)\s*只)', line)
            if m:
                raw = m.group(2) or m.group(1) or m.group(3)
                if int(raw) != n_unidentified or int(raw) > anchors['涨停']:
                    failures.append(f'L{ln} 未识别催化涨停数 {raw} 与当日真值 {n_unidentified} 不一致（涨停总数 {anchors["涨停"]}）')
    # 当日涨停/跌停/炸板数字按业务主语精确匹配；历史/前日对比句跳过。
    # 表格行首格必须是全市场主语（label 本身或两市/全市场等）才校验——
    # 行业/题材子集行（如「国防军工…当日炸板 2 家」）是板块维度计数，
    # 不是全市场断言，不参与 50/27/37 对拍。
    _market_scope_re = re.compile(r'全市场|两市|三市|全 ?A|A股|市场')
    patterns = {
        label: re.compile(rf'(?:{label}[^0-9]{{0,3}}(\d+)\s*(?:家|只)|(\d+)\s*(?:家|只)\s*{label})')
        for label in ('涨停', '跌停', '炸板')
    }
    for label, value in anchors.items():
        if value is None:
            continue
        for ln, line in enumerate(note_text.splitlines(), 1):
            if (label not in line or re.search(
                    r'昨日|前日|历史|过去|回测|近一年|250 日|分位|冻结题材|题材|行业|概念|'
                    r'跌超|涨停归因|涨停溢价|分笔|首封', line)):
                continue
            stripped = line.strip()
            if stripped.startswith('|'):
                first_cell = stripped.strip('|').split('|')[0].strip()
                if label not in first_cell and not _market_scope_re.search(first_cell):
                    continue
            for match in patterns[label].finditer(line):
                raw = next((g for g in match.groups() if g is not None), None)
                if raw is not None and int(raw) != value:
                    failures.append(f'L{ln} {label}数 {raw} 与当日真值 {value} 不一致')
    # VETO 总数、缠论确认与存疑交叉数，均从六维报告锚定。
    if report_text:
        m = re.search(r'一票否决出池（(\d+)\s*只', report_text)
        if m:
            veto_n = int(m.group(1))
            for ln, line in enumerate(note_text.splitlines(), 1):
                if not re.search(r'(?:VETO|一票否决)', line) or not re.search(r'全量|共|合计', line):
                    continue
                # Do not let the loose span consume the first digit of the
                # count (for example matching 1 from "12 只").
                vm = (re.search(r'(?:全量|共|合计)[^0-9\n]{0,20}(\d+)\s*只', line)
                      or re.search(r'(\d+)\s*只[^0-9\n]{0,20}(?:全量|共|合计)', line))
                if vm and int(vm.group(1)) != veto_n:
                    failures.append(f'L{ln} VETO 总数 {vm.group(1)} 与报告 {veto_n} 不一致')
        # 缠论确认总数：优先报告文案锚（全量 N 个见 daily_review CSV /
        # 本日 N 只候选中），缺失时由 CSV「缠论背驰买点」有效命中行数兜底。
        # （旧正则『当日共确认 N 只信号』六维报告从未输出过，恒为死代码。）
        chan_n = None
        for pat in (r'全量\s*(\d+)\s*个见\s*daily_review\s*CSV',
                    r'本日\s*(\d+)\s*只候选中'):
            m = re.search(pat, report_text)
            if m:
                chan_n = int(m.group(1))
                break
        if chan_n is None and rows and '缠论背驰买点' in fields:
            chan_n = sum(1 for r in rows
                         if str(r.get('缠论背驰买点') or '').strip()
                         not in ('', '否', '数据不足', '错误')) or None
        if chan_n is not None:
            for ln, line in enumerate(note_text.splitlines(), 1):
                if '确认' not in line or re.search(r'昨日|前日|历史|回测', line):
                    continue
                mm = re.search(
                    r'(?:缠论|报告/链|左侧池|背驰)[^。；|\n]{0,16}?共?确认\s*(\d+)\s*[只个]',
                    line)
                if mm and int(mm.group(1)) != chan_n:
                    failures.append(f'L{ln} 缠论确认数 {mm.group(1)} 与报告 {chan_n} 不一致')
        m = re.search(r'缠论候选×存疑[^\n]{0,30}?命中\s*(\d+)\s*只', report_text)
        if m:
            cross_n = int(m.group(1))
            for ln, line in enumerate(note_text.splitlines(), 1):
                if '缠论候选×存疑' in line and '命中' in line:
                    mm = re.search(r'命中\s*(\d+)\s*只', line)
                    if mm and int(mm.group(1)) != cross_n:
                        failures.append(f'L{ln} 缠论存疑交叉数 {mm.group(1)} 与报告 {cross_n} 不一致')
        # AH 差值/溢价榜首锚定。
        diff_rows = _read_csv_rows(hk_csv_path)
        diffs = []
        for row in diff_rows:
            normalized = {re.sub(r'\s+', '', str(k)): v for k, v in row.items()}
            try:
                diffs.append((abs(float(str(normalized.get('AH5日差')).replace('%', ''))),
                              str(normalized.get('股票名称') or '')))
            except (TypeError, ValueError):
                continue
        top_name = max(diffs)[1] if diffs else ''
        if not top_name:
            m = re.search(r'A.?H\s*差值最大：([^\s，,]+)', report_text)
            top_name = m.group(1) if m else ''
        if top_name:
            for ln, line in enumerate(note_text.splitlines(), 1):
                if re.search(r'昨日|前日|历史|回测', line):
                    continue
                # 句/表格单元格粒度断言：防同一行混排「5日差」与「溢价」两维度时
                # 榜首名借另一维度命中而漏检（20261217 v1 L31 实况）。
                for unit in _note_check_units(line):
                    if (re.search(r'A.?H', unit) and re.search(r'5\s*日', unit)
                            and '差' in unit
                            and re.search(r'最大|居首|第一', unit)
                            and top_name not in unit):
                        failures.append(
                            f'L{ln} A-H 5日差榜首缺少当日第一名 {top_name}：…{unit.strip()[:60]}…')
    # AH 溢价榜首从同批港股 CSV 计算，避免单纯全局白名单碰撞。
    hk_rows = _read_csv_rows(hk_csv_path)
    if hk_rows and any(re.sub(r'\s+', '', str(k)) == 'AH溢价%' for k in hk_rows[0]):
        vals = []
        for r in hk_rows:
            normalized = {re.sub(r'\s+', '', str(k)): v for k, v in r.items()}
            try:
                vals.append((float(str(normalized.get('AH溢价%')).replace('%','')),
                             str(normalized.get('股票名称') or '')))
            except (TypeError, ValueError):
                continue
        if vals:
            top_name = max(vals, key=lambda x: x[0])[1]
            for ln, line in enumerate(note_text.splitlines(), 1):
                if re.search(r'昨日|前日|历史|回测', line):
                    continue
                for unit in _note_check_units(line):
                    if (re.search(r'A.?H|AH', unit) and '溢价' in unit
                            and re.search(r'最高|居首|第一', unit)
                            and top_name not in unit):
                        failures.append(
                            f'L{ln} AH 溢价榜首缺少当日第一名 {top_name}：…{unit.strip()[:60]}…')
    # 外围表按指数行局部白名单核验，禁止借 A 股全局数字撞库。
    ov_rows = _read_csv_rows(overseas_csv_path)
    allowed: Dict[str, Set[str]] = {}
    for r in ov_rows:
        name = str(r.get('股票名称') or '').strip().replace(' ', '')
        nums: Set[str] = set()
        for k, v in r.items():
            if k == '股票名称':
                continue
            nums |= _variant_set(_collect_numbers(str(v or '')))
        allowed[name] = nums
    aliases = {'恒指':'恒生指数', '恒科':'恒生科技', '标普 500':'标普500'}
    # 六维报告「### 外围指数」表同指数行并入行级白名单：当日涨跌% 仅在
    # 报告、不在链 CSV（方案 O2：合法集 = CSV ∪ 报告外围表同指数行）。
    # 注意不依赖 ov_rows——仅报告可用时同样生效。
    _ov_canon_names = {'恒生指数', '国企指数', '恒生科技', '道琼斯', '纳斯达克', '标普500'}
    if report_text:
        in_ov_section = False
        for rep_line in report_text.splitlines():
            s = rep_line.strip()
            if s.startswith('### '):
                in_ov_section = s.startswith('### 外围指数')
                continue
            if not in_ov_section or not s.startswith('|'):
                continue
            rep_cells = [c.strip() for c in s.strip('|').split('|')]
            if not rep_cells:
                continue
            head = rep_cells[0].replace(' ', '')
            if head in ('指数', '外围指数', '') or set(head) <= set('-: '):
                continue
            canon = aliases.get(head, head)
            if canon in _ov_canon_names:
                allowed.setdefault(canon, set())
                allowed[canon] |= _variant_set(_collect_numbers(s))
    for ln, line in enumerate(note_text.splitlines(), 1):
        if not line.strip().startswith('|'):
            continue
        cells = [c.strip() for c in line.strip().strip('|').split('|')]
        if not cells:
            continue
        name = aliases.get(cells[0].replace(' ', ''), cells[0].replace(' ', ''))
        if name not in allowed:
            continue
        # 只把包含至少两项指数百分比字段的指数数据行纳入局部白名单；
        # P1-P3 情景规则表和正文说明不参与。
        pct_values = re.findall(r'(-?\d+(?:\.\d+)?)\s*%', line)
        if len(pct_values) < 2:
            continue
        # 仅检查行内带百分号的读数，避免收盘点位/名称中的数字。
        for raw in pct_values:
            if _normalize(raw) not in allowed[name]:
                failures.append(f'L{ln} 外围表[{name}]出现非当日读数 {raw}%')
    return failures

def _check_false_lhb_failure(note_text: str, report_text: str,
                              meta_path: Optional[Path]) -> List[str]:
    if not meta_path or not meta_path.exists():
        return []
    try:
        meta = json.loads(meta_path.read_text(encoding='utf-8'))
    except (OSError, json.JSONDecodeError):
        return []
    metrics = ((meta.get('readiness') or {}).get('metrics') or {})
    if not metrics.get('lhb_published') or not re.search(r'### 龙虎榜[^#]*?sz\.\d{6}', report_text, re.S):
        return []
    bad = re.compile(r'深(?:市|交所)[^。；|\n]{0,10}?(?:龙虎榜|席位)[^。；|\n]{0,8}?(?:失败|缺失|未采|连接中断)')
    return [f'L{ln} meta 显示龙虎榜已发布且报告含深市记录，note 不得声称深市龙虎榜/席位采集失败：{line.strip()[:100]}'
            for ln, line in enumerate(note_text.splitlines(), 1) if bad.search(line)]


def digest_facts(csv_path: Path, report_path: Path, meta_path: Optional[Path] = None) -> List[str]:
    """从同日底稿提取三条基础事实，并在有 readiness meta 时追加数据就绪事实。"""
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
    facts = [
        '过滤前规则命中：' + '、'.join(f'{key[:2]} {count} 只' for key, count in counts.items())
        + '；非报告观察池（计算：当日链 R 列理由串）。',
        f'当日一级行业榜已展示的上涨项：{visible}（六维§三）。',
        '盘前基准实际交易日：' + '、'.join(f'{name} {dates.get(name, "待核")}'
                                     for name in ('恒生指数', '纳斯达克'))
        + _p2_freshness(report, report_path, dates) + '（六维§六）。',
    ]
    # T3：meta 存在 readiness.metrics 时追加第 4 条机器事实；旧归档无 meta 仍保持三条。
    if meta_path is None:
        candidate = report_path.with_suffix('.meta.json')
        if candidate.exists():
            meta_path = candidate
    if meta_path and meta_path.exists():
        try:
            meta = json.loads(meta_path.read_text(encoding='utf-8'))
            readiness = meta.get('readiness') or {}
            metrics = readiness.get('metrics') or {}
            if metrics:
                level = readiness.get('level', 'READY')
                lhb = f"已发布 {metrics.get('lhb_rows', 0)} 条" if metrics.get('lhb_published') else '未就绪'
                exchanges = '/'.join(metrics.get('etf_exchanges') or []) or '无'
                stale_n = len(metrics.get('macro_stale_codes') or [])
                facts.append(f'当日数据就绪：{level}；龙虎榜{lhb}；ETF 份额到齐 {exchanges}；'
                             f'两融最新 {metrics.get("margin_latest_date") or "待核"}；宏观陈旧 {stale_n} 项（报告meta）。')
        except (OSError, json.JSONDecodeError):
            pass
    return facts


def check_fact_lines(facts: List[str], note: str, digest: str, require_meta_fact: bool = False) -> List[str]:
    """核对 note 与 digest.html 是否准确承载机器底稿事实且正文无互斥断言。"""
    lines = note.splitlines()
    failures: List[str] = []
    unescaped_digest = html.unescape(digest or '')
    for fact in facts:
        is_meta_fact = fact.startswith('当日数据就绪：')
        prefix = '- ' + fact.split('：', 1)[0] + '：'
        if is_meta_fact and not require_meta_fact and not any(line.startswith(prefix) for line in lines):
            # 20261218 前封存归档兼容：meta 第四事实行只在新批次强制落版。
            continue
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
    if meta_path is None and report_path is not None:
        sibling_meta = report_path.with_suffix('.meta.json')
        if sibling_meta.exists():
            meta_path = sibling_meta

    citation_whitelist: Set[str] = set()
    if csv_path and csv_path.exists():
        citation_whitelist |= _csv_whitelist(csv_path)
        citation_sources = _discover_extra_whitelist_paths(
            csv_path, note_path, hk_csv=hk_csv_path, overseas_csv=overseas_csv_path,
            reconcile_json=reconcile_path)
        for key in ('hk_csv', 'overseas_csv'):
            source = citation_sources.get(key)
            if source and source.exists():
                citation_whitelist |= _variant_set(_csv_whitelist(source))
    discovered = (_discover_extra_whitelist_paths(
        csv_path, note_path, hk_csv=hk_csv_path, overseas_csv=overseas_csv_path,
        reconcile_json=reconcile_path) if csv_path and csv_path.exists() else {})
    resolved_hk = hk_csv_path or discovered.get('hk_csv')
    resolved_overseas = overseas_csv_path or discovered.get('overseas_csv')
    failures = run_structural_rules(
        note_path, digest_path, config_path, report_path,
        citation_whitelist=citation_whitelist, csv_path=csv_path,
        hk_csv_path=resolved_hk, overseas_csv_path=resolved_overseas,
        meta_path=meta_path)
    if digest_path is None and csv_path and csv_path.exists() and report_path and report_path.exists():
        try:
            note_text = note_path.read_text(encoding='utf-8')
            report_text = report_path.read_text(encoding='utf-8')
            issues = _domain_bounds(note_text, report_text, csv_path,
                                    overseas_csv_path=resolved_overseas,
                                    hk_csv_path=resolved_hk)
            issues.extend(_check_false_lhb_failure(note_text, report_text, meta_path))
            failures.extend('[domain_bounds] ' + item for item in issues)
        except OSError as error:
            failures.append(f'[domain_bounds] {error}')
    if check_facts and digest_path and _can_check_fact_lines(csv_path, report_path):
        try:
            facts = digest_facts(csv_path, report_path, meta_path=meta_path)
            failures.extend(check_fact_lines(
                facts,
                note_path.read_text(encoding='utf-8'),
                digest_path.read_text(encoding='utf-8'),
                require_meta_fact=bool((_extract_ymd(note_path) or '') >= '20261218'),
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
            for fact in digest_facts(csv_path, Path(args.report), meta_path=Path(args.meta) if args.meta else None):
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
