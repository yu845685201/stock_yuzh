"""新浪外汇历史日 K：原始交易日期与日线收盘，不代表盘后快照。"""
from __future__ import annotations

import json
import re
from datetime import datetime
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Dict, List, Optional

from .http_collector_base import HttpCollectorBase

_FOREX_URL = 'https://vip.stock.finance.sina.com.cn/forex/api/jsonp.php/var%20a=/NewForexService.getDayKLine'
_SYMBOLS = frozenset(('fx_susdcny', 'fx_susdcnh', 'fx_shkdcny'))
_JSONP = re.compile(r'^\s*(?:/\*.*?\*/\s*)?var\s+a\s*=\s*\(("(?:[^"\\]|\\.)*")\)\s*;?\s*$', re.S)


def _parse_date(value: str, *, parameter: bool = False) -> str:
    text = str(value).strip()
    try:
        fmt = '%Y%m%d' if parameter else '%Y-%m-%d'
        parsed = datetime.strptime(text, fmt)
    except (ValueError, TypeError) as exc:
        raise ValueError('无效的外汇历史日期') from exc
    if parsed.strftime(fmt) != text:
        raise ValueError('无效的外汇历史日期')
    return parsed.strftime('%Y%m%d')


class SinaForexHistorySource(HttpCollectorBase):
    """同源新浪历史日 K，HTTP 异常、拦截和坏响应均显式抛出。"""

    def __init__(self, config: Dict[str, Any]):
        review = (config or {}).get('review_sync', {}) or {}
        super().__init__(config, 'sina_forex_history',
                         interval_seconds=float(review.get('sina_interval', 1.0)),
                         referer='https://finance.sina.com.cn/')

    def fetch_daily(self, symbol: str, start_date: Optional[str] = None,
                    end_date: Optional[str] = None) -> List[Dict[str, Any]]:
        """返回升序历史日线；上下界含端点。调用方应将 end_date 限制到已完成日。

        涨跌幅相对于源中上一根日线收盘，先计算再裁剪窗口；第一根无前收时为 None。
        ``[]`` 仅表示源明确返回空串或区间无数据；异常响应直接抛出。
        """
        if symbol not in _SYMBOLS:
            raise ValueError(f'不支持的外汇代码: {symbol}')
        start = _parse_date(start_date, parameter=True) if start_date else None
        end = _parse_date(end_date, parameter=True) if end_date else None
        if start and end and start > end:
            raise ValueError('开始日期晚于结束日期')
        text = self.get_text(_FOREX_URL, params={'symbol': symbol})
        match = _JSONP.fullmatch(text)
        if not match:
            raise ValueError('新浪外汇历史响应格式异常')
        try:
            raw = json.loads(match.group(1))
        except (TypeError, json.JSONDecodeError) as exc:
            raise ValueError('新浪外汇历史响应无法解码') from exc
        if not isinstance(raw, str):
            raise ValueError('新浪外汇历史响应不是字符串')
        records = []
        seen = set()
        for segment in raw.split('|'):
            if not segment.strip():
                continue
            fields = segment.split(',')
            if len(fields) < 5:
                raise ValueError('新浪外汇历史行字段不足')
            day = _parse_date(fields[0])
            if day in seen:
                raise ValueError('新浪外汇历史日期重复')
            seen.add(day)
            try:
                op, low, high, close = (Decimal(v.strip()) for v in fields[1:5])
            except InvalidOperation as exc:
                raise ValueError('新浪外汇历史价格格式异常') from exc
            prices = (op, low, high, close)
            if (any(not p.is_finite() or p <= 0 for p in prices)
                    or low > high or not low <= close <= high):
                raise ValueError('新浪外汇历史价格无效')
            records.append((day, close))
        records.sort(key=lambda item: item[0])
        result = []
        prev = None
        for day, close in records:
            change = (((close / prev - 1) * 100).quantize(Decimal('0.0001'), rounding=ROUND_HALF_UP)
                      if prev is not None else None)
            if (start is None or day >= start) and (end is None or day <= end):
                result.append({'trade_date': day, 'close': close, 'change_pct': change})
            prev = close
        return result
