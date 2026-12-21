"""港美指数与 A50 的市场日线历史读取；不写入数据库。"""
from __future__ import annotations

import json
from datetime import datetime, timedelta
from decimal import Decimal, InvalidOperation, ROUND_HALF_UP
from typing import Any, Dict, List, Optional

from .ifzq_source import IfzqSource
from .sina_source import GLOBAL_FUTURES_KLINE_URL, SinaSource


class OverseasFullHistorySource:
    """按源实际交易日期分页；异常和不可信的页必须显式失败。"""

    INDEX_CODES = frozenset(('usDJI', 'usIXIC', 'usINX', 'hkHSI'))
    FUTURES_CODE = 'CHA50CFD'
    PAGE_SIZE = 800

    def __init__(self, config: Dict[str, Any]):
        self.ifzq = IfzqSource(config)
        self.sina = SinaSource(config)

    @staticmethod
    def _day(value: str) -> str:
        text = str(value)
        try:
            dt = datetime.strptime(text, '%Y%m%d')
        except (TypeError, ValueError) as exc:
            raise ValueError(f'无效日期: {value!r}') from exc
        if dt.strftime('%Y%m%d') != text:
            raise ValueError(f'无效日期: {value!r}')
        return text

    @classmethod
    def _validate(cls, rows: List[Dict[str, Any]], *, end: Optional[str] = None) -> None:
        previous = None
        for row in rows:
            day = cls._day(row.get('trade_date'))
            if previous is not None and day <= previous:
                raise ValueError('日线日期重复或乱序')
            if end and day > end:
                raise ValueError('日线分页越过结束日期')
            try:
                close = Decimal(str(row['close']))
            except (KeyError, InvalidOperation, TypeError, ValueError) as exc:
                raise ValueError('日线收盘价无效') from exc
            if not close.is_finite() or close <= 0:
                raise ValueError('日线收盘价无效')
            previous = day

    def _index_rows(self, code: str, start: Optional[str], end: str) -> List[Dict[str, Any]]:
        cursor = end
        pages: List[List[Dict[str, Any]]] = []
        # 以 end 向前分页，不传 start：美股接口会忽略 start，港股不受分窗截断。
        while True:
            end_iso = f'{cursor[:4]}-{cursor[4:6]}-{cursor[6:]}'
            parsed = self.ifzq.fetch_daily(code, end=end_iso, count=self.PAGE_SIZE)
            if parsed.get('skipped_rows'):
                raise ValueError(f'{code} 日线包含无法解析的行')
            rows = parsed['rows']
            if len(rows) > self.PAGE_SIZE:
                raise ValueError(f'{code} 日线页超过上限')
            self._validate(rows, end=cursor)
            if not rows:
                break
            pages.append(rows)
            earliest = rows[0]['trade_date']
            # 至少多获取一根前收，确保窗口首行涨跌幅按上一交易日计算。
            if start and earliest < start:
                break
            prior = datetime.strptime(earliest, '%Y%m%d') - timedelta(days=1)
            next_cursor = prior.strftime('%Y%m%d')
            if next_cursor >= cursor:
                raise ValueError(f'{code} 日线分页未前进')
            cursor = next_cursor
        return [row for page in reversed(pages) for row in page]

    def _futures_rows(self, code: str) -> List[Dict[str, Any]]:
        # 该接口一次返回全部历史；核对解析行数，防止上游坏行被静默跳过。
        text = self.sina.get_text(GLOBAL_FUTURES_KLINE_URL, params={'symbol': code})
        first, last = text.find('['), text.rfind(']')
        if first < 0 or last <= first:
            raise ValueError('A50 日线响应无可解析数组')
        try:
            payload = json.loads(text[first:last + 1])
        except json.JSONDecodeError as exc:
            raise ValueError('A50 日线响应无效') from exc
        if not isinstance(payload, list):
            raise ValueError('A50 日线响应不是数组')
        rows = self.sina.parse_global_futures_daily(text)
        if len(rows) != len(payload):
            raise ValueError('A50 日线包含无法解析的行')
        self._validate(rows)
        return rows

    def fetch_daily(self, code: str, start_date: Optional[str] = None,
                    end_date: Optional[str] = None) -> List[Dict[str, Any]]:
        """按指定上下界返回升序收盘价；调用方提供已结束的 end_date。"""
        if code not in self.INDEX_CODES and code != self.FUTURES_CODE:
            raise ValueError(f'不支持的外围代码: {code}')
        start = self._day(start_date) if start_date else None
        end = self._day(end_date) if end_date else datetime.now().strftime('%Y%m%d')
        if start and start > end:
            raise ValueError('开始日期晚于结束日期')
        rows = self._futures_rows(code) if code == self.FUTURES_CODE else self._index_rows(code, start, end)
        self._validate(rows)
        source = 'sina_futures' if code == self.FUTURES_CODE else 'ifzq'
        result: List[Dict[str, Any]] = []
        previous = None
        for item in rows:
            day = item['trade_date']
            close = Decimal(str(item['close']))
            change = (((close / previous - 1) * 100).quantize(Decimal('0.0001'), rounding=ROUND_HALF_UP)
                      if previous is not None else None)
            if (start is None or day >= start) and day <= end:
                result.append({'trade_date': day, 'close': close, 'change_pct': change, 'source': source})
            previous = close
        return result
