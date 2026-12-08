"""Captured trend series shared by report and digest."""

from typing import List, Tuple
import logging

logger = logging.getLogger(__name__)


def _sparkline_series(reader, as_of: str) -> List[Tuple[str, List[float], List[str]]]:
    """迷你走势序列：上证指数 + 上证剔科创（trade_index_info）+ 恒生指数（overseas_kline_day）。"""
    out: List[Tuple[str, List[float], List[str]]] = []
    try:
        rows = reader._query(
            "SELECT trade_date, close FROM trade_index_info "
            "WHERE index_name = '上证指数' AND trade_date <= %s AND close IS NOT NULL "
            "ORDER BY trade_date DESC LIMIT 60",
            (as_of,),
        )
        if len(rows) >= 2:
            rows = list(reversed(rows))
            out.append(("上证指数", [float(r[1]) for r in rows], [str(r[0]) for r in rows]))
    except Exception as e:  # noqa: BLE001 —— 走势图为增强项，缺数据跳过
        logger.warning("digest 上证走势读取失败: %s", e)
    try:
        rows = reader._query(
            "SELECT trade_date, close FROM trade_index_info "
            "WHERE ts_code = 'sh.990001' AND trade_date <= %s AND close IS NOT NULL "
            "ORDER BY trade_date DESC LIMIT 60",
            (as_of,),
        )
        if len(rows) >= 2:
            rows = list(reversed(rows))
            out.append(("上证剔科创", [float(r[1]) for r in rows], [str(r[0]) for r in rows]))
    except Exception as e:  # noqa: BLE001
        logger.debug("digest 上证剔科创走势读取失败: %s", e)
    try:
        rows = reader._query(
            "SELECT trade_date, close FROM overseas_kline_day "
            "WHERE market_code = 'hkHSI' AND trade_date <= %s AND close IS NOT NULL "
            "ORDER BY trade_date DESC LIMIT 60",
            (as_of,),
        )
        if len(rows) >= 2:
            rows = list(reversed(rows))
            out.append(("恒生指数", [float(r[1]) for r in rows], [str(r[0]) for r in rows]))
    except Exception as e:  # noqa: BLE001
        logger.warning("digest 恒指走势读取失败: %s", e)
    return out
