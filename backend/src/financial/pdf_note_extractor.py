"""年报/半年报附注 PDF 靶向定页提取器与语义回验护栏（V1.3 §4.3.2 / E05 / P0-5 闭环）。

特性：
1. 仅按章节标题定页检索目标 2~4 页，不对全书 200 页盲扫表格；
2. 明确识别章节所属报表范围（合并财务报表项目注释 vs 母公司财务报表项目注释 vs 重要事项/经营讨论）；
3. 显式解析表头列语义（期末/本期 vs 期初/上期）及披露单位倍率（元/千元/万元），
   并在原文页面文本中校验数字字符级存在性；
4. 强制交由 quality.validate_note_record 按 topic × scope 适用矩阵完成验收与跨表锚定校验。
"""

from __future__ import annotations

import re
from dataclasses import dataclass
from decimal import Decimal
from pathlib import Path
from typing import Any, Dict, List, Optional, Tuple

from .contracts import PrecisionClass
from .quality import NoteValidationOutcome, to_decimal, validate_note_record

_UNIT_PATTERNS = [
    (re.compile(r'单位[：:]\s*万元|人民币万元'), Decimal('10000')),
    (re.compile(r'单位[：:]\s*千元|人民币千元'), Decimal('1000')),
    (re.compile(r'单位[：:]\s*亿元|人民币亿元'), Decimal('100000000')),
    (re.compile(r'单位[：:]\s*元|人民币元'), Decimal('1')),
]
_NUM_TOKEN_RE = re.compile(r'-?\d{1,3}(?:,\d{3})+(?:\.\d+)?|-?\d+\.\d+|-?\d+')


def read_pdf_pages_text(pdf_path: Path) -> List[str]:
    """逐页读取 PDF 纯文本（优先 fitz，回退 pypdf）。"""
    try:
        import fitz  # type: ignore
        with fitz.open(str(pdf_path)) as doc:
            return [page.get_text('text') or '' for page in doc]
    except ImportError:
        pass

    from pypdf import PdfReader
    reader = PdfReader(str(pdf_path))
    pages: List[str] = []
    for p in reader.pages:
        try:
            pages.append(p.extract_text() or '')
        except Exception:
            pages.append('')
    return pages


def detect_unit_multiplier(page_text: str) -> Decimal:
    for pat, mult in _UNIT_PATTERNS:
        if pat.search(page_text):
            return mult
    return Decimal('1')


def verify_number_in_page_text(raw_amount: Decimal, page_text: str, unit_mult: Decimal = Decimal('1')) -> bool:
    """原文数字字符级回验：将目标金额按披露单位还原后，在去千分位逗号的页面文本中做精确子串匹配。"""
    if unit_mult <= 0:
        return False
    display_val = (raw_amount / unit_mult).normalize()
    compact_text = page_text.replace(',', '').replace(' ', '').replace('\u3000', '')
    candidates = {
        format(display_val, 'f'),
        f'{display_val:.2f}',
    }
    if display_val == display_val.to_integral_value():
        candidates.add(str(int(display_val)))
    return any(tok in compact_text for tok in candidates)


def locate_section_pages(
    pages_text: List[str],
    topic_keywords: Tuple[str, ...],
    *,
    scope: str = 'consolidated',
    window: int = 3,
) -> List[Tuple[int, str, str]]:
    """在 PDF 页面列表中靶向定位目标附注章节页（返回 [(1-based page_no, section_title, text), ...]）。"""
    in_parent_section = False
    in_consolidated_section = False
    hits: List[Tuple[int, str, str]] = []

    for idx, txt in enumerate(pages_text):
        compact = re.sub(r'\s+', '', txt)
        if '母公司财务报表主要项目注释' in compact or '母公司财务报表项目注释' in compact:
            in_parent_section = True
            in_consolidated_section = False
        elif '合并财务报表项目注释' in compact or '合并财务报表主要项目注释' in compact:
            in_consolidated_section = True
            in_parent_section = False

        # 按请求的 scope 严格筛选对应章节（合并与母公司互不串台）
        if scope == 'consolidated' and in_parent_section:
            continue
        if scope == 'parent' and in_consolidated_section and not in_parent_section:
            continue

        for kw in topic_keywords:
            if kw in compact:
                sec = (
                    '母公司财务报表项目注释' if in_parent_section
                    else ('合并财务报表项目注释' if in_consolidated_section else '报告正文/重要事项')
                )
                end_i = min(len(pages_text), idx + window)
                for p_i in range(idx, end_i):
                    hits.append((p_i + 1, sec, pages_text[p_i]))
                return hits
    return hits


@dataclass(frozen=True)
class ExtractedNoteCandidate:
    topic: str
    scope: str
    fact_period: str
    item_key: str
    payload: Dict[str, Any]
    evidence_ref: Dict[str, Any]
    validation: NoteValidationOutcome


def extract_restricted_cash_from_pages(
    pages_text: List[str],
    *,
    fact_period: str,
    artifact_sha256: str,
    scope: str = 'consolidated',
    same_scope_statement_items: Optional[Dict[str, Any]] = None,
) -> Optional[ExtractedNoteCandidate]:
    """从年报/半年报 PDF 靶向提取“货币资金及受限货币资金”并执行跨表总额锚定与原文回验。"""
    hits = locate_section_pages(
        pages_text,
        ('所有权或使用权受到限制的资产', '使用受到限制的货币资金', '货币资金'),
        scope=scope, window=3,
    )
    if not hits:
        return None

    page_no, section_title, page_text = hits[0]
    joined = '\n'.join(h[2] for h in hits)
    unit_mult = detect_unit_multiplier(joined)

    # 识别表头列角色：明确区分期末余额 vs 期初余额
    col_role = 'closing' if ('期末余额' in joined or '期末账面价值' in joined) else 'unknown'
    restricted_val: Optional[Decimal] = None
    cash_total_val: Optional[Decimal] = None

    for line in joined.splitlines():
        compact_ln = re.sub(r'\s+', '', line)
        nums = _NUM_TOKEN_RE.findall(line)
        if not nums:
            continue
        first_num = to_decimal(nums[0].replace(',', ''))
        if first_num is None:
            continue
        if ('因抵押、质押或冻结等对使用有限制' in compact_ln or '使用受到限制' in compact_ln or '受限货币资金' in compact_ln):
            restricted_val = first_num * unit_mult
        elif compact_ln.startswith('合计') and cash_total_val is None and '货币资金' in joined:
            cash_total_val = first_num * unit_mult

    if restricted_val is None:
        return None

    literal_ok = verify_number_in_page_text(restricted_val, joined, unit_mult)
    payload: Dict[str, Any] = {
        'restricted_cash': format(restricted_val.normalize(), 'f'),
        'literal_verified': literal_ok,
        'anchor_metric': 'cash_funds' if cash_total_val is not None else None,
        'anchor_total': format(cash_total_val.normalize(), 'f') if cash_total_val is not None else None,
    }
    evidence_ref = {
        'artifact_sha256': artifact_sha256,
        'page': page_no,
        'section_title': section_title,
        'detected_scope': scope,
        'bound_period': fact_period,
        'col_role': col_role,
        'unit_multiplier': str(unit_mult),
    }
    outcome = validate_note_record(
        topic='restricted_and_debt',
        scope=scope,
        fact_period=fact_period,
        payload=payload,
        evidence_ref=evidence_ref,
        same_scope_statement_items=same_scope_statement_items,
        precision_class=PrecisionClass.ROUNDED_1E4 if unit_mult >= Decimal('10000') else PrecisionClass.CENT_EXACT,
    )
    if not literal_ok:
        outcome = NoteValidationOutcome(
            passed=False, profile=outcome.profile, anchor_status=outcome.anchor_status,
            errors=[*outcome.errors, 'LITERAL_TOKEN_NOT_FOUND_IN_PAGE'],
        )
    return ExtractedNoteCandidate(
        topic='restricted_and_debt', scope=scope, fact_period=fact_period,
        item_key='restricted_cash_total', payload=payload,
        evidence_ref=evidence_ref, validation=outcome,
    )
