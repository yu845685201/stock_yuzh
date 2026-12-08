"""
外围市场同步（方案 4.14，M1；新浪 hq.sinajs.cn 唯一来源，无兜底）

- 批量逗号拼接 1-2 请求拿全部市场；代码清单配置化（review_sync.sina_markets）
- 口径标注：北京时间盘后取到的美股为昨夜收盘（T-1），汇率为最新值——报告按此标注
- 失败处理：重试 1 次（基类 3 次网络重试已覆盖）后标"待补"（轻量数据，不做复杂恢复）
"""

import logging
from datetime import datetime, timezone
from typing import Any, Dict, List, Optional

from ..config.config_manager import ConfigManager
from ..data_sources.sina_source import SinaSource
from ..database.connection import DatabaseConnection
from .review_common import latest_closed_trade_date, write_review_report

logger = logging.getLogger(__name__)


def _norm_ymd(val: Optional[str]) -> Optional[str]:
    if not val:
        return None
    s = str(val).strip().replace('-', '').replace('/', '')[:8]
    return s if (len(s) == 8 and s.isdigit()) else None


class OverseasManager:
    """外围市场：新浪批量报价 -> overseas_market_daily"""

    def __init__(self, config_manager: ConfigManager):
        self.config_manager = config_manager
        self.config = config_manager.load_config()
        self.db = DatabaseConnection(config_manager)
        self.db.ensure_review_tables()
        self.source = SinaSource(self.config)
        review = self.config.get('review_sync', {}) or {}
        self.markets: List[Dict[str, str]] = list(review.get('sina_markets', []) or [])

    def execute(self, trade_date: Optional[str] = None, dry_run: bool = False) -> Dict[str, Any]:
        """执行采集（T-08：优先按标的实际市场报价日期 quote_date 落库，避免周末把周五收盘打上
        周日日历日；无报价日时回退 trade_date / 最近已收盘交易日，同时写入 observed_at）。"""
        started = datetime.now()
        observed_at = datetime.now(timezone.utc)
        if trade_date:
            fallback_date = _norm_ymd(trade_date) or datetime.now().strftime('%Y%m%d')
        else:
            try:
                fallback_date = _norm_ymd(latest_closed_trade_date(self.db)) or datetime.now().strftime('%Y%m%d')
            except Exception:
                fallback_date = datetime.now().strftime('%Y%m%d')
        today_ymd = datetime.now().strftime('%Y%m%d')
        stats: Dict[str, Any] = {
            'trade_date': fallback_date, 'markets_total': len(self.markets),
            'markets_ok': 0, 'rows': 0, 'missing': [],
        }
        result: Dict[str, Any] = {'success': False, 'stats': stats, 'errors': [], 'blocked': False}
        try:
            if not self.markets:
                result['errors'].append('外围市场清单为空（config review_sync.sina_markets）')
                return result
            quotes = self.source.fetch_markets(self.markets)
            rows = []
            for q in quotes:
                if q.get('close') is None:
                    stats['missing'].append(q['market_code'])
                    continue
                q_ymd = _norm_ymd(q.get('quote_date'))
                # 市场真实报价日优先（不大于今日），无报价日回退 fallback_date
                row_date = q_ymd if (q_ymd and q_ymd <= today_ymd) else fallback_date
                change_pct = q.get('change_pct')
                # hf_ 外盘期货（T20）：快照无昨结/昨收字段，change_pct 用本地昨收自算；
                # 首条入库无昨收 → 如实留空（数据真实性原则）
                if change_pct is None and q['market_code'].startswith('hf_'):
                    prev = self._fetch_prev_close(q['market_code'], row_date)
                    if prev:
                        change_pct = round((float(q['close']) - prev) / prev * 100, 4)
                        stats.setdefault('self_calc_pct', []).append(q['market_code'])
                rows.append({
                    'trade_date': row_date,
                    'market_code': q['market_code'],
                    'market_name': q.get('market_name'),
                    'close': q.get('close'),
                    'change_pct': change_pct,
                    'observed_at': observed_at,
                })
            stats['rows'] = len(rows)
            stats['markets_ok'] = len(rows)
            if rows:
                stats['data_date_max'] = max(r['trade_date'] for r in rows)
            if not dry_run and rows:
                self.db.upsert_overseas_markets(rows)
            result['success'] = len(rows) > 0
            if stats['missing']:
                result['errors'].append(f'无报价代码: {stats["missing"]}（标待补）')
        finally:
            result['duration'] = (datetime.now() - started).total_seconds()
            result['report_path'] = self._write_report(result)
        return result

    def _fetch_prev_close(self, market_code: str, trade_date: str) -> Optional[float]:
        """同市场最近一条已入库收盘价（trade_date < 当前），无则 None（首条留空）"""
        rows = self.db.execute_query(
            "SELECT close FROM overseas_market_daily WHERE market_code = %s "
            "AND trade_date < %s AND close IS NOT NULL ORDER BY trade_date DESC LIMIT 1",
            (market_code, trade_date))
        if rows and rows[0].get('close') is not None:
            return float(rows[0]['close'])
        return None

    def _write_report(self, result: Dict[str, Any]) -> Optional[str]:
        stats = result['stats']
        lines = [
            f"- 数据日期（A 股交易日）：{stats['trade_date']}",
            f"- 口径：美股为昨夜收盘（T-1），汇率/美元指数为最新值",
            f"- 市场：{stats['markets_total']} 个（成功 {stats['markets_ok']}，缺失 {len(stats['missing'])}）",
        ]
        if stats['missing']:
            lines.append(f"- 缺失清单：{stats['missing']}（标待补）")
        status = '成功' if result['success'] else '失败（待补）'
        return write_review_report('外围市场同步报告', 'overseas_market_sync_report',
                                   status, lines, result.get('duration'))
