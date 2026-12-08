"""报告渲染层（复盘报告层方案 §5.4，M1）。

块模型（sections 产出 → renderer 消费）::

    {'type': 'heading', 'text': str, 'level': 2|3}
    {'type': 'para',    'text': str}
    {'type': 'bullets', 'items': [str]}
    {'type': 'table',   'headers': [str], 'rows': [[str]]}
    {'type': 'note',    'text': str}          # 口径说明/待补标注

约定：
- MD 为源 → 同名 .html（内联 CSS、表格斑马纹、零外部依赖）；
- **正文不出现运行时间戳**（数据时点以 as_of 表达），生成耗时等元信息写
  ``daily_review_YYYYMMDD.meta.json`` → 同锚定日重复生成逐字节一致（§3.10）；
- 缺数据章节渲染「⏳ 待补：{缺什么}（{原因}）」，禁止留空或编造。
"""

from __future__ import annotations

import html
import re
from typing import Any, Dict, List


def blocks_to_markdown(blocks: List[Dict[str, Any]]) -> str:
    """块序列 → Markdown 文本"""
    lines: List[str] = []
    for b in blocks:
        t = b['type']
        if t == 'heading':
            lines.append('#' * int(b.get('level', 3)) + ' ' + b['text'])
            lines.append('')
        elif t == 'para':
            lines.append(b['text'])
            lines.append('')
        elif t == 'bullets':
            for item in b['items']:
                lines.append(f'- {item}')
            lines.append('')
        elif t == 'table':
            headers = [str(h) for h in b['headers']]
            lines.append('| ' + ' | '.join(headers) + ' |')
            lines.append('|' + '|'.join(['---'] * len(headers)) + '|')
            for row in b['rows']:
                lines.append('| ' + ' | '.join(_cell(v) for v in row) + ' |')
            lines.append('')
        elif t == 'note':
            lines.append(f'> {b["text"]}')
            lines.append('')
        else:
            raise ValueError(f'未知块类型: {t}')
    return '\n'.join(lines).rstrip() + '\n'


_HTML_CSS = """
body { font-family: -apple-system, 'PingFang SC', 'Microsoft YaHei', sans-serif;
       margin: 0; padding: 24px; color: #1f2328; background: #fafbfc; line-height: 1.6; }
#content { max-width: 1100px; margin: 0 auto; background: #fff;
           padding: 32px 40px; border-radius: 8px; box-shadow: 0 1px 4px rgba(0,0,0,.08); }
h1 { font-size: 1.5em; border-bottom: 2px solid #d0d7de; padding-bottom: 8px; }
h2 { font-size: 1.25em; border-bottom: 1px solid #d0d7de; padding-bottom: 6px; margin-top: 2em; }
h3 { font-size: 1.1em; margin-top: 1.5em; }
table { border-collapse: collapse; width: 100%; margin: 12px 0; font-size: 0.92em; }
th, td { border: 1px solid #d0d7de; padding: 6px 10px; text-align: left; }
th { background: #f6f8fa; }
tbody tr:nth-child(even) { background: #f6f8fa; }
blockquote { border-left: 4px solid #d0d7de; margin: 8px 0; padding: 4px 14px; color: #57606a; }
code { background: #f6f8fa; padding: 1px 5px; border-radius: 4px; }
"""


#: inline bold 单一出处（V4.4 T1）：六维 html 与 digest note 装配共用，
#: 防"同一语义两处实现"再漂移（20261023 评价发现六维侧缺席——note 块
#: 字面 `**` 泄漏，两句核心风险声明未加粗）。
#: 内容首尾须非空白（CommonMark flanking 规则）——否则同一行内两个孤立
#: `**` 会跨文本误配对（"2 ** 3 = 8 与 ** 前缀"被误转 strong）
_MD_BOLD = re.compile(r'\*\*(\S(?:.*?\S)?)\*\*')
_MD_CODE = re.compile(r'`([^`\n]+)`')


def md_bold(text: str) -> str:
    """`**x**` → `<strong>x</strong>`；不成对/空白贴边的 `**` 原样保留。

    只做替换不做转义——转义语义两侧不同（六维 `_render_block` 与 digest
    `_inline` 各自先 escape 再调本函数，顺序与 digest 既有行为一致）。
    """
    return _MD_BOLD.sub(r'<strong>\1</strong>', text)


def md_inline(escaped_text: str) -> str:
    """已 HTML 转义文本 → 支持 `` `code` `` 与 `**bold**`（T4 2026-12-02）。

    代码段优先保护：反引号内部的 `*` 不触发粗体配对，避免代码/公式符号误转义。
    """
    parts: List[str] = []
    last = 0
    for m in _MD_CODE.finditer(escaped_text):
        parts.append(md_bold(escaped_text[last:m.start()]))
        parts.append(f'<code>{m.group(1)}</code>')
        last = m.end()
    parts.append(md_bold(escaped_text[last:]))
    return ''.join(parts)


def blocks_to_html(title: str, blocks: List[Dict[str, Any]]) -> str:
    """块序列 → 独立 HTML（内联 CSS，零外部依赖）"""
    parts = [_render_block(b) for b in blocks]
    return ('<!DOCTYPE html>\n<html lang="zh-CN">\n<head>\n<meta charset="utf-8">\n'
            f'<title>{html.escape(title)}</title>\n<style>{_HTML_CSS}</style>\n</head>\n'
            '<body><div id="content">\n'
            + '\n'.join(parts)
            + '\n</div></body>\n</html>\n')


def _render_block(b: Dict[str, Any]) -> str:
    t = b['type']
    if t == 'heading':
        level = min(int(b.get('level', 3)), 6)
        return f'<h{level}>{md_bold(html.escape(b["text"]))}</h{level}>'
    if t == 'para':
        return f'<p>{md_bold(html.escape(b["text"]))}</p>'
    if t == 'bullets':
        lis = ''.join(f'<li>{md_bold(html.escape(i))}</li>' for i in b['items'])
        return f'<ul>{lis}</ul>'
    if t == 'table':
        # V4.4 T1：th/td 同套 md_bold（先转义后替换）——单元格 bold 为对称
        # 防御路径（digest 表格单元格同此行为），当前生产单元格暂无 bold 用法
        heads = ''.join(f'<th>{md_bold(html.escape(str(h)))}</th>'
                        for h in b['headers'])
        body_rows = []
        for row in b['rows']:
            tds = ''.join(f'<td>{md_bold(html.escape(_cell(v)))}</td>'
                          for v in row)
            body_rows.append(f'<tr>{tds}</tr>')
        return (f'<table><thead><tr>{heads}</tr></thead>'
                f'<tbody>{"".join(body_rows)}</tbody></table>')
    if t == 'note':
        return f'<blockquote>{md_bold(html.escape(b["text"]))}</blockquote>'
    raise ValueError(f'未知块类型: {t}')


def _cell(v: Any) -> str:
    """单元格取值：None/NaN → '—'；数字保留展示精度"""
    if v is None:
        return '—'
    try:
        import math
        if isinstance(v, float) and math.isnan(v):
            return '—'
    except (TypeError, ValueError):  # pragma: no cover
        pass
    if isinstance(v, float):
        text = f'{v:,.2f}'.rstrip('0').rstrip('.')
        return text if not text.endswith('.') else text + '0'
    if isinstance(v, bool):
        return '是' if v else '否'
    return str(v)


def missing_note(what: str, why: str = '') -> Dict[str, Any]:
    """缺数据章节的统一「待补」标注（§5.3 缺数据标注规范）"""
    suffix = f'（{why}）' if why else ''
    return {'type': 'note', 'text': f'⏳ 待补：{what}{suffix}'}
