"""两级公告文档角色分类器与短季报安全 PDF 内容结构复验（V1.3 §4.4.2 / P0-5 闭环）。

第一关（标题前置角色分类）：在抽取年度/报告期前先识别并拦截提示性公告、问询函回复、
监事会/董事会审核意见、说明会、预约、延期、取消、英文版、摘要与纯更正说明，
同时放行正式定期报告及《（更正后）全文》《（修订版）》。

第二关（PDF 正文内容结构复验）：严禁仅凭“总页数 <= 3”一票否决极简正式季报！
仅当“前 15 页（不足则全文）未检出财务主表表头结构 AND（命中非正文文本套话 OR 总页数 <= 4）”
时才降级为 NON_REPORT。
"""

from __future__ import annotations

import logging
import re
from pathlib import Path
from typing import Optional, Tuple

from .contracts import ClassificationResult, DocRole

logger = logging.getLogger(__name__)

NN_TO_MMDD = {'01': '0331', '02': '0630', '03': '0930', '04': '1231'}

_TITLE_PATTERNS = [
    (re.compile(r'(\d{4})\s*年\s*年度报告'), '04'),
    (re.compile(r'(\d{4})\s*年\s*半年度报告'), '02'),
    (re.compile(r'(\d{4})\s*年\s*中期报告'), '02'),
    (re.compile(r'(\d{4})\s*年\s*第[一1]季度报告'), '01'),
    (re.compile(r'(\d{4})\s*年\s*一季度报告'), '01'),
    (re.compile(r'(\d{4})\s*年\s*第[三3]季度报告'), '03'),
    (re.compile(r'(\d{4})\s*年\s*三季度报告'), '03'),
]

_REVISION_MARKS = ('更新版', '修订版', '更正后', '重述', '修订稿')

# 顺序敏感：严格前置识别所有非正文角色（100% 覆盖审计确认的 9 份误收样本模式）
_NON_REPORT_PATTERNS = [
    ('NOTICE', re.compile(r'提示性公告|披露的提示|披露提示|关于.*披露公告')),
    ('INQUIRY_REPLY', re.compile(r'问询函|核查意见|监管工作函|事后审核.*回复|回复的公告|回复公告')),
    ('SUPERVISORY_OPINION', re.compile(r'审核意见|书面审核|监事会.*意见|独立董事.*意见|董事会.*决议')),
    ('BRIEFING_OR_SCHEDULE', re.compile(r'业绩说明会|说明会|预约披露|预约情况|延期披露|延期回复|取消')),
    ('ENGLISH_VERSION', re.compile(r'英文版|英文|English', re.IGNORECASE)),
]

_SUMMARY_RE = re.compile(r'摘要')
_EXPRESS_RE = re.compile(r'业绩快报')
_FORECAST_RE = re.compile(r'业绩预告')
_CORRECTION_NOTICE_RE = re.compile(r'更正公告|更正说明|补充更正公告|补充公告|修订说明')
_FULL_TEXT_HINT_RE = re.compile(r'全文|报告\s*\(\s*(?:更正后|修订版|更新版)\s*\)')

# 正文三表结构锚点（第二关内容复验）
_STATEMENT_HEADER_RE = re.compile(r'资产负债表|利润表|现金流量表')
_STATEMENT_LINE_RE = re.compile(
    r'营业(?:总)?收入|资产总计|归属于(?:上市公司|母公司)(?:股东|所有者)的(?:净利润|所有者权益)'
    r'|经营活动产生的现金流量净额|基本每股收益'
)
_NON_REPORT_BODY_RE = re.compile(
    r'特此公告|提示性公告|事后审核问询函|书面审核意见|监管问询函|核查意见|召开.*董事会.*审议通过.*议案'
)


def _extract_period(t: str) -> Tuple[Optional[int], Optional[str]]:
    for pat, nn in _TITLE_PATTERNS:
        m = pat.search(t)
        if m:
            return int(m.group(1)), nn
    return None, None


def classify_announcement_title(title: str, ann_type: Optional[str] = None) -> ClassificationResult:
    """第一关：基于公告标题与类型的严格前置角色分类。"""
    if not title or not str(title).strip():
        return ClassificationResult(role=DocRole.NON_REPORT, sub_reason='EMPTY_TITLE')

    t = str(title).replace('（', '(').replace('）', ')').strip()
    year, nn = _extract_period(t)
    period_end = f'{year}{NN_TO_MMDD[nn]}' if (year and nn) else None

    # 1. 强制优先识别非正文公告（提示/问询/核查/审核意见/说明会/英文/取消）
    for reason, pat in _NON_REPORT_PATTERNS:
        if pat.search(t):
            return ClassificationResult(
                role=DocRole.NON_REPORT, sub_reason=reason,
                year=year, nn=nn, period_end=period_end,
            )

    # 2. 摘要单独归类（可用于披露日辅助证据，绝不占正文槽位）
    if _SUMMARY_RE.search(t):
        return ClassificationResult(
            role=DocRole.SUMMARY, sub_reason='SUMMARY',
            year=year, nn=nn, period_end=period_end,
        )

    # 3. 业绩快报 / 业绩预告
    if ann_type == '业绩快报' or _EXPRESS_RE.search(t):
        return ClassificationResult(
            role=DocRole.EXPRESS, sub_reason='EXPRESS',
            year=year, nn=nn, period_end=period_end,
        )
    if ann_type == '业绩预告' or _FORECAST_RE.search(t):
        return ClassificationResult(
            role=DocRole.FORECAST, sub_reason='FORECAST',
            year=year, nn=nn, period_end=period_end,
        )

    # 4. 纯更正公告/更正说明 vs 更正后全文
    if _CORRECTION_NOTICE_RE.search(t) and not _FULL_TEXT_HINT_RE.search(t):
        return ClassificationResult(
            role=DocRole.CORRECTION_NOTICE, sub_reason='CORRECTION_NOTICE',
            year=year, nn=nn, period_end=period_end,
        )

    # 5. 正式定期报告正文（含更正后/修订版/更新版全文）
    if year is not None and nn is not None:
        is_revision = any(k in t for k in _REVISION_MARKS)
        return ClassificationResult(
            role=DocRole.FULL_REPORT,
            sub_reason='FULL_REPORT_REVISED' if is_revision else 'FULL_REPORT_ORIGINAL',
            year=year, nn=nn, is_revision=is_revision, period_end=period_end,
        )

    return ClassificationResult(role=DocRole.NON_REPORT, sub_reason='UNMATCHED_TITLE')


def _read_pdf_head_pages(pdf_path: Path, max_pages: int = 15) -> Tuple[int, str]:
    """提取 PDF 总页数及前 max_pages 页纯文本（优先 fitz，回退 pypdf）。"""
    try:
        import fitz  # type: ignore
        with fitz.open(str(pdf_path)) as doc:
            total = len(doc)
            chunks = [doc[i].get_text('text') or '' for i in range(min(total, max_pages))]
            return total, '\n'.join(chunks)
    except ImportError:
        pass

    from pypdf import PdfReader
    reader = PdfReader(str(pdf_path))
    total = len(reader.pages)
    chunks = []
    for i in range(min(total, max_pages)):
        try:
            chunks.append(reader.pages[i].extract_text() or '')
        except Exception:
            chunks.append('')
    return total, '\n'.join(chunks)


def verify_pdf_full_report_content(
    pdf_path: Path,
    title_result: Optional[ClassificationResult] = None,
    max_pages: int = 15,
) -> ClassificationResult:
    """第二关：PDF 内容三表表头结构复验（绝不凭总页数 <= 4 一票否决极简季报！）。

    降级条件（AND 组合）：
    - 未检出财务主表结构（三表表头或核心财务指标行）
    - AND（命中非正文文本套话 OR 总页数 <= 4）
    只要检出合法财务主表结构，即便 2~4 页极简正式季报也 100% 放行！
    """
    base = title_result or ClassificationResult(role=DocRole.FULL_REPORT, sub_reason='UNCLASSIFIED')
    if base.role != DocRole.FULL_REPORT:
        return base

    try:
        pages, head_text = _read_pdf_head_pages(pdf_path, max_pages=max_pages)
    except Exception as e:
        logger.warning(f'PDF 内容复验打开失败 {pdf_path}: {e}')
        return ClassificationResult(
            role=DocRole.NON_REPORT, sub_reason=f'PDF_CORRUPT_OR_UNREADABLE:{type(e).__name__}',
            year=base.year, nn=base.nn, is_revision=base.is_revision,
            period_end=base.period_end, content_verified=False, pages=None,
        )

    compact = re.sub(r'\s+', '', head_text)
    has_statement_header = bool(_STATEMENT_HEADER_RE.search(compact))
    has_statement_lines = len(_STATEMENT_LINE_RE.findall(compact)) >= 2
    has_financial_structure = has_statement_header or has_statement_lines
    has_non_report_boilerplate = bool(_NON_REPORT_BODY_RE.search(compact))

    # 核心护栏（P0-5）：只要有合法财报主表结构，短季报（2~4 页）正常通过；
    # 仅在缺乏主表结构 AND（含非正文套话 OR 极短页数）时才降级拦截！
    if not has_financial_structure and (has_non_report_boilerplate or pages <= 4):
        return ClassificationResult(
            role=DocRole.NON_REPORT,
            sub_reason='CONTENT_NO_STATEMENT_NON_REPORT',
            year=base.year, nn=base.nn, is_revision=base.is_revision,
            period_end=base.period_end, content_verified=False, pages=pages,
        )

    return ClassificationResult(
        role=DocRole.FULL_REPORT,
        sub_reason=base.sub_reason,
        year=base.year, nn=base.nn, is_revision=base.is_revision,
        period_end=base.period_end, content_verified=has_financial_structure, pages=pages,
    )
