"""将有日期证据的外围历史日收盘补入快照表，绝不覆盖已有行。

历史收盘不是历史时点快照：写入时保留实际补采时间并标明数据来源与口径。
源端未返回某个日期无法据此判定为休市或采集完整，须由调用方继续做覆盖校验。
"""
from __future__ import annotations

from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from decimal import Decimal, InvalidOperation
from typing import Any, Dict, Iterable, Optional

# 目标快照代码 -> (现有日K代码, 展示名)
KLINE_MARKETS = {
    'gb_dji': ('usDJI', '道琼斯'),
    'gb_ixic': ('usIXIC', '纳斯达克'),
    'gb_$inx': ('usINX', '标普500'),
    'rt_hkHSI': ('hkHSI', '恒生指数'),
    'hf_CHA50CFD': ('CHA50CFD', '富时A50期货'),
}
FX_MARKETS = {
    'fx_susdcnh': '离岸人民币',
    'fx_susdcny': '美元兑人民币',
    'fx_shkdcny': '港元兑人民币',
}


def _date(value: Any) -> str:
    text = str(value).strip().replace('-', '').replace('/', '')
    if len(text) != 8:
        raise ValueError(f'非法日期: {value!r}')
    return datetime.strptime(text, '%Y%m%d').strftime('%Y%m%d')


def _positive(value: Any) -> Decimal:
    try:
        number = Decimal(str(value))
    except (InvalidOperation, ValueError, TypeError):
        raise ValueError(f'非法价格: {value!r}') from None
    if not number.is_finite() or number <= 0:
        raise ValueError(f'非法价格: {value!r}')
    return number


class OverseasMarketBackfill:
    """按源日期补缺；汇率源 fetch_daily(code, start, end) 返回日线列表。"""

    def __init__(self, db: Any, fx_source: Optional[Any] = None, index_source: Optional[Any] = None):
        self.db = db
        self.fx_source = fx_source
        self.index_source = index_source

    def _daily_rows(self, code: str, start: str, end: str):
        kline_code, _ = KLINE_MARKETS[code]
        rows = self.db.execute_query(
            """SELECT trade_date, close, source FROM overseas_kline_day
               WHERE market_code = %s AND trade_date BETWEEN %s AND %s
               ORDER BY trade_date""", (kline_code, start, end))
        return rows

    def _source_rows(self, code: str, start: str, end: str):
        if code in KLINE_MARKETS:
            local = self._daily_rows(code, start, end)
            if self.index_source is None:
                return local, None, '未配置历史指数源，仅检查本地日K覆盖'
            try:
                history = self.index_source.fetch_daily(KLINE_MARKETS[code][0], start, end)
                if not isinstance(history, list) or not history:
                    raise ValueError('历史指数源没有返回有效记录')
                source = 'sina_global_futures' if code == 'hf_CHA50CFD' else 'tencent_ifzq'
                dates = {_date(row.get('trade_date')) for row in history}
                # 历史源为优先口径，仅在其缺日时用已入库日K补充。
                combined = [row for row in local if _date(row.get('trade_date')) not in dates]
                combined.extend({**row, 'source': row.get('source') or source} for row in history)
                return combined, None, None
            except Exception as exc:
                return local, None, f'历史指数源失败，仅检查本地日K: {exc}'
        if self.fx_source is None:
            raise RuntimeError('未配置汇率历史数据源')
        rows = self.fx_source.fetch_daily(code, start, end)
        if not isinstance(rows, list):
            raise ValueError('汇率历史数据源返回结构无效')
        return rows, 'sina_forex_daily', None

    def run(self, start_date: str, end_date: str, codes: Optional[Iterable[str]] = None,
            dry_run: bool = False) -> Dict[str, Any]:
        start, end = _date(start_date), _date(end_date)
        if start > end:
            raise ValueError('开始日期不得晚于结束日期')
        targets = list(dict.fromkeys(codes if codes is not None else [*KLINE_MARKETS, *FX_MARKETS]))
        unknown = [code for code in targets if code not in KLINE_MARKETS and code not in FX_MARKETS]
        if unknown:
            raise ValueError(f'不支持的市场代码: {unknown}')
        results: Dict[str, Dict[str, Any]] = {}
        for code in targets:
            summary = results[code] = {'status': 'error', 'source_rows': 0,
                                       'inserted': 0, 'existing': 0, 'error': None,
                                       'coverage': 'source_observations_only'}
            try:
                tz = ZoneInfo('America/New_York' if code.startswith('gb_') else 'Asia/Shanghai')
                # 源不保证当日最后一根已收盘；保守至市场当地昨日。
                last_closed = (datetime.now(timezone.utc).astimezone(tz).date() - timedelta(days=1)).strftime('%Y%m%d')
                effective_end = min(end, last_closed)
                summary['effective_end'] = effective_end
                if start > effective_end:
                    summary['status'] = 'not_due'
                    continue
                source_rows, default_source, source_warning = self._source_rows(code, start, effective_end)
                summary['source_warning'] = source_warning
                valid: Dict[str, Dict[str, Any]] = {}
                for raw in source_rows:
                    day = _date(raw.get('trade_date'))
                    if day > effective_end:
                        continue
                    value = _positive(raw.get('close'))
                    # 同源同日冲突时禁止静默选择一个值。
                    if day in valid and valid[day]['close'] != value:
                        raise ValueError(f'{code} {day} 同日存在不同收盘价')
                    source = raw.get('source') or default_source
                    if not source:
                        raise ValueError(f'{code} {day} 缺少来源标识')
                    valid[day] = {'close': value, 'source': str(source),
                                  'change_pct': raw.get('change_pct')}
                selected = [day for day in sorted(valid) if start <= day <= effective_end]
                summary['source_rows'] = len(selected)
                if not selected:
                    raise ValueError('区间内无有效历史行情；无法证明数据完整')
                with self.db.get_connection() as conn:
                    try:
                        with conn.cursor() as cur:
                            cur.execute("SELECT trade_date FROM overseas_market_daily WHERE market_code=%s AND trade_date BETWEEN %s AND %s", (code, start, effective_end))
                            existing = {str(r[0]) for r in cur.fetchall()}
                            summary['existing'] = sum(day in existing for day in selected)
                            to_insert = [day for day in selected if day not in existing]
                            summary['missing'] = len(to_insert)
                            if not dry_run:
                                name = KLINE_MARKETS[code][1] if code in KLINE_MARKETS else FX_MARKETS[code]
                                observed = datetime.now(timezone.utc)
                                for day in to_insert:
                                    item = valid[day]
                                    # 本地日K可能有缺口，不能把相邻两条记录
                                    # 当作连续交易日计算日涨跌幅。无来源数值则留空。
                                    pct = item['change_pct']
                                    cur.execute("""INSERT INTO overseas_market_daily
                                         (trade_date, market_code, market_name, close, change_pct,
                                          observed_at, source, price_kind)
                                         VALUES (%s,%s,%s,%s,%s,%s,%s,%s)
                                         ON CONFLICT (trade_date, market_code) DO NOTHING""",
                                        (day, code, name, item['close'], pct, observed,
                                         item['source'], 'historical_close'))
                                    summary['inserted'] += cur.rowcount
                        if not dry_run:
                            conn.commit()
                    except Exception:
                        conn.rollback()
                        raise
                summary['source_first_date'], summary['source_last_date'] = selected[0], selected[-1]
                # 边缘长缺口不可自行推定休市，留待补；内部缺口仍须源端和市场日历佐证。
                last_gap = (datetime.strptime(effective_end, '%Y%m%d') - datetime.strptime(selected[-1], '%Y%m%d')).days
                summary['status'] = 'partial' if source_warning or last_gap > 7 else 'ok'
                if summary['status'] == 'partial':
                    summary['error'] = source_warning or '源数据边界覆盖不足，未补齐的日期待核实'

            except Exception as exc:
                summary['inserted'] = 0
                summary['error'] = str(exc)
        return {'success': all(row['status'] in ('ok', 'not_due') for row in results.values()) and bool(results),
                'start_date': start, 'end_date': end, 'dry_run': dry_run, 'markets': results}
