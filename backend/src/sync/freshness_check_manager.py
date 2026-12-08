"""
数据新鲜度巡检（F1，数据采集链路风险修复方案 V1.0）

对全部日频/周频数据表做 max(日期列) 巡检：与"最近已收盘交易日"基准日（P-11 口径，
review_common.latest_closed_trade_date）比对，超限亮红灯。目的：让不在盘后编排内的
源（macro/option/north_flow 等）断更时也能被发现——2026-11-18 实测 macro 静默停更
26 天、option 停 2 个交易日、north_flow 源死 2 年均无机制感知。

规则来源：review_sync.freshness_rules（config 可覆盖）；缺省用 DEFAULT_RULES。
专项规则：base_trade_calendar 的 max(calendar_date) 须 ≥ 今天+30 自然日（服务 2027
跨年保障 F7），不足即红灯。

豁免：exempt=true 的表只灰显不计红灯（north_flow_detail_daily 源侧 2024-08 起停披露，
hkex_connect_manager.py 已注明）。

用法：
    manager = FreshnessCheckManager(cm); result = manager.execute()
    # result: {'success': 无红灯, 'red': [...], 'yellow': [...], 'rows': [...],
    #          'report_path': ..., 'base_date': 'YYYYMMDD'}
"""

import logging
from datetime import date, datetime, timedelta
from typing import Any, Dict, List, Optional

from ..config.config_manager import ConfigManager
from .review_common import latest_closed_trade_date, write_review_report

logger = logging.getLogger(__name__)

# 缺省巡检规则：table / date_column / freq / max_lag_days / label / exempt
# lag 计算：基准日（最近已收盘交易日）- 表内 MAX(date_column)，单位自然日
DEFAULT_RULES: List[Dict[str, Any]] = [
    {'table': 'his_kline_day', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '全市场日K'},
    # 排除 99xxxx 本地自算衍生指数，防止衍生行掩盖官方指数（如 000001）断更
    {'table': 'trade_index_info', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3,
     'label': '指数日K', 'where_clause': "LEFT(COALESCE(index_code, ''), 2) <> '99'"},
    {'table': 'money_flow_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '分笔资金流'},
    {'table': 'lhb_stock_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '龙虎榜'},
    {'table': 'margin_trade_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '两融'},
    {'table': 'hkex_connect_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '互联互通'},
    {'table': 'news_telegraph', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '市场要闻'},
    {'table': 'sentiment_metrics_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '情绪指标'},
    {'table': 'stock_valuation_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': 'PE/PB自算'},
    {'table': 'limit_seal_stats_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '封板统计'},
    {'table': 'etf_scale_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': 'ETF份额'},
    {'table': 'announcement_daily', 'date_column': 'ann_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '公告清单'},
    {'table': 'index_valuation_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '指数估值'},
    {'table': 'option_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': 'ETF期权'},
    {'table': 'macro_indicator_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3, 'label': '宏观指标'},
    {'table': 'overseas_market_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 5, 'label': '外围市场'},
    {'table': 'overseas_kline_day', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 5, 'label': '外围日K'},
    {'table': 'north_flow_detail_daily', 'date_column': 'trade_date', 'freq': 'daily', 'max_lag_days': 3,
     'label': '北向个股明细', 'exempt': True},  # 源侧 2024-08-19 起停披露（hkex_connect_manager 已注明），灰显不计红
]
# 专项规则：交易日历覆盖度（max(calendar_date) ≥ 今天+30 自然日，服务 F7 跨年保障）
CALENDAR_MIN_AHEAD_DAYS = 30


def _to_date(value: Any) -> Optional[date]:
    """表内日期值归一为 date：兼容 'YYYYMMDD' / 'YYYY-MM-DD' / datetime / date / Decimal-like"""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.date()
    if isinstance(value, date):
        return value
    s = str(value).strip()
    if len(s) >= 8 and s[:8].isdigit():
        if len(s) >= 10 and '-' in s:
            s = s[:10].replace('-', '')
        try:
            return date(int(s[0:4]), int(s[4:6]), int(s[6:8]))
        except ValueError:
            return None
    if len(s) >= 10 and '-' in s:
        try:
            return date(int(s[0:4]), int(s[5:7]), int(s[8:10]))
        except ValueError:
            return None
    return None


class FreshnessCheckManager:
    """数据新鲜度巡检（只读，不写任何业务表）"""

    def __init__(self, config_manager: Optional[ConfigManager] = None):
        self.config_manager = config_manager or ConfigManager()
        self.logger = logging.getLogger(__name__)

    def _load_rules(self) -> List[Dict[str, Any]]:
        rules = self.config_manager.get('review_sync.freshness_rules', None)
        if isinstance(rules, list) and rules:
            return rules
        return DEFAULT_RULES

    def execute(self, dry_run: bool = False) -> Dict[str, Any]:
        started = datetime.now()
        db = DatabaseFacade(self.config_manager)
        base_str = latest_closed_trade_date(db)
        base_date = _to_date(base_str) or date.today()
        rules = self._load_rules()

        rows: List[Dict[str, Any]] = []
        red: List[Dict[str, Any]] = []
        yellow: List[Dict[str, Any]] = []

        for rule in rules:
            table = rule.get('table')
            col = rule.get('date_column')
            label = rule.get('label') or table
            exempt = bool(rule.get('exempt', False))
            max_lag = int(rule.get('max_lag_days', 3))
            entry = {'table': table, 'label': label, 'date_column': col,
                     'max_date': None, 'lag_days': None, 'status': '未知',
                     'exempt': exempt, 'max_lag_days': max_lag}
            if not table or not col:
                entry['status'] = '错误'
                entry['detail'] = '规则缺 table/date_column'
                red.append(entry)
                rows.append(entry)
                continue
            where_clause = rule.get('where_clause')
            try:
                sql = f'SELECT MAX({col}) AS mx FROM {table}'
                if where_clause:
                    sql += f' WHERE {where_clause}'
                r = db.execute_query(sql)
                mx_raw = r[0]['mx'] if r else None
            except Exception as e:
                entry['status'] = '错误'
                entry['detail'] = str(e)[:120]
                red.append(entry)
                rows.append(entry)
                continue
            mx_date = _to_date(mx_raw)
            entry['max_date'] = mx_date.strftime('%Y%m%d') if mx_date else None
            if mx_date is None:
                entry['status'] = '红灯'
                entry['lag_days'] = None
                entry['detail'] = '表内无数据'
                red.append(entry)
            else:
                lag = (base_date - mx_date).days
                entry['lag_days'] = lag
                if exempt:
                    entry['status'] = '豁免'
                elif lag > max_lag:
                    entry['status'] = '红灯'
                    red.append(entry)
                elif lag > 0:
                    entry['status'] = '黄灯'
                    yellow.append(entry)
                else:
                    entry['status'] = '绿灯'
            rows.append(entry)

        # 专项：T-07 细粒度新鲜度巡检（按交易所 / 按指标 / 按注册代码组穿透单表 MAX 掩盖）
        self._append_granular_checks(db, base_date, rows, red, yellow)

        # 专项：交易日历覆盖度（F7 跨年保障）
        cal_entry = {'table': 'base_trade_calendar', 'label': '交易日历覆盖',
                     'date_column': 'calendar_date', 'max_date': None,
                     'lag_days': None, 'status': '未知', 'exempt': False,
                     'max_lag_days': -CALENDAR_MIN_AHEAD_DAYS}
        try:
            r = db.execute_query('SELECT MAX(calendar_date) AS mx FROM base_trade_calendar')
            mx_date = _to_date(r[0]['mx']) if r else None
            if mx_date:
                cal_entry['max_date'] = mx_date.strftime('%Y%m%d')
                ahead = (mx_date - date.today()).days
                cal_entry['lag_days'] = -ahead  # 负数=超前天数
                if ahead >= CALENDAR_MIN_AHEAD_DAYS:
                    cal_entry['status'] = '绿灯'
                else:
                    cal_entry['status'] = '红灯'
                    red.append(cal_entry)
            else:
                cal_entry['status'] = '红灯'
                cal_entry['detail'] = '日历表无数据'
                red.append(cal_entry)
        except Exception as e:
            cal_entry['status'] = '错误'
            cal_entry['detail'] = str(e)[:120]
            red.append(cal_entry)
        rows.append(cal_entry)

        # 专项：复权因子 divergent 比例监控（§8 批次 C——候选=权益重建独立口径，
        # divergent 占比跳变=官方因子被修订/出错的早期信号；基线 2026-11-26 ≈ 44%）
        DIV_BASELINE = 44.0
        DIV_ALERT_PP = 10.0   # 相对基线跳变 10 个百分点即告警
        div_entry = {'table': 'adjust_factor_candidate', 'label': '复权因子口径校验',
                     'date_column': 'update_time', 'max_date': None,
                     'lag_days': None, 'status': '未知', 'exempt': False,
                     'max_lag_days': 0}
        try:
            r = db.execute_query(
                "SELECT check_result, COUNT(*) AS n FROM adjust_factor_candidate "
                "WHERE check_result IS NOT NULL GROUP BY check_result")
            cnt = {x['check_result']: x['n'] for x in r}
            total = sum(cnt.values())
            if total:
                div_pct = round(cnt.get('divergent', 0) * 100.0 / total, 2)
                div_entry['max_date'] = datetime.now().strftime('%Y%m%d')
                div_entry['lag_days'] = 0
                div_entry['detail'] = (f'官方对比 {total} 行：divergent {div_pct}%'
                                       f'（基线 {DIV_BASELINE}%）/ match '
                                       f'{round(cnt.get("match", 0) * 100.0 / total, 1)}%')
                if abs(div_pct - DIV_BASELINE) <= DIV_ALERT_PP:
                    div_entry['status'] = '绿灯'
                else:
                    div_entry['status'] = '红灯'
                    div_entry['detail'] += f'——跳变超 {DIV_ALERT_PP}pp，官方因子可能被修订，排查'
                    red.append(div_entry)
            else:
                div_entry['status'] = '黄灯'
                div_entry['detail'] = '无已评校验行（候选未校验）'
        except Exception as e:
            div_entry['status'] = '错误'
            div_entry['detail'] = str(e)[:120]
        rows.append(div_entry)

        red_n = len(red)
        status = '正常' if red_n == 0 else f'红灯 {red_n} 项'
        lines = self._render(base_str, rows, red, yellow)
        report_path = write_review_report('数据新鲜度巡检报告', 'freshness_check_report',
                                          status, lines,
                                          duration_seconds=(datetime.now() - started).total_seconds())
        return {
            'success': red_n == 0,
            'base_date': base_str.replace('-', ''),
            'red': red,
            'yellow': yellow,
            'rows': rows,
            'report_path': report_path,
            'duration': round((datetime.now() - started).total_seconds(), 1),
        }

    def _append_granular_checks(self, db: Any, base_date: date,
                                rows: List[Dict[str, Any]],
                                red: List[Dict[str, Any]],
                                yellow: List[Dict[str, Any]]) -> None:
        """T-07 细粒度新鲜度巡检：穿透单表 MAX(trade_date) 的四个高频盲区。

        1. ``margin_trade_daily``：分沪(sh.%)/深(sz.%)，并结合 ``expected_margin_exchange_due_at``
           识别周末/盘后未到期（NOT_DUE 不亮红）；
        2. ``etf_scale_daily``：分 sse/szse 交易所，避免上交所新日掩盖深交所断连旧日；
        3. ``macro_indicator_daily``：分指标按频度校验（SHIBOR 日频 ≤5d，月频 ≤50d），
           另增未接入的 ``chinabond_yield_curve`` 豁免行；
        4. ``overseas_kline_day``：按配置注册的指数/港股池检查最小最新日与滞后清单。
        """
        from datetime import timezone as _tz
        from .source_expectations import expected_margin_exchange_due_at
        from .review_common import prev_trade_date

        base_ymd = base_date.strftime('%Y%m%d')
        now_utc = datetime.now(_tz.utc)
        cfg = self.config_manager.load_config() if hasattr(self.config_manager, 'load_config') else {}
        prev_ymd = prev_trade_date(db, base_ymd) or base_ymd
        prev_dt = _to_date(prev_ymd) or base_date

        # 1) 两融分所检查
        try:
            mr = db.execute_query(
                "SELECT "
                "MAX(CASE WHEN ts_code LIKE 'sh.%%' THEN trade_date END) AS sse_mx, "
                "MAX(CASE WHEN ts_code LIKE 'sz.%%' THEN trade_date END) AS szse_mx "
                "FROM margin_trade_daily"
            )
            if mr:
                for ex, col_k, cn in (('sse', 'sse_mx', '两融(沪市)'), ('szse', 'szse_mx', '两融(深市)')):
                    mx = _to_date(mr[0].get(col_k))
                    due_at = expected_margin_exchange_due_at(
                        ex, base_ymd, db=db, config=cfg)
                    # 未到本所 base_date 发布窗口 → 期望日退回上一交易日 prev_dt
                    eff_base = base_date if (due_at is None or now_utc >= due_at) else prev_dt
                    not_due_note = (
                        f'{base_ymd}未到发布窗口({due_at.strftime("%m-%d %H:%M")})，按 {eff_base.strftime("%Y%m%d")} 验收'
                        if (due_at is not None and now_utc < due_at) else ''
                    )
                    entry = {
                        'table': f'margin_trade_daily[{ex}]', 'label': cn,
                        'date_column': 'trade_date',
                        'max_date': mx.strftime('%Y%m%d') if mx else None,
                        'lag_days': (eff_base - mx).days if mx else None,
                        'status': '绿灯', 'exempt': False, 'max_lag_days': 3,
                    }
                    if not_due_note:
                        entry['detail'] = not_due_note
                    if mx is None:
                        entry['status'] = '红灯'
                        entry['detail'] = '无数据'
                        red.append(entry)
                    elif (eff_base - mx).days > 3:
                        entry['status'] = '红灯'
                        red.append(entry)
                    elif (eff_base - mx).days > 0:
                        entry['status'] = '黄灯'
                        yellow.append(entry)
                    rows.append(entry)
        except Exception as e:
            self.logger.debug(f'两融分所巡检跳过: {e}')

        # 2) ETF 份额分所检查
        try:
            er = db.execute_query(
                "SELECT LOWER(exchange) AS ex, MAX(trade_date) AS mx "
                "FROM etf_scale_daily GROUP BY LOWER(exchange)"
            )
            by_ex = {str(r['ex']): _to_date(r['mx']) for r in (er or []) if r.get('ex')}
            if by_ex:
                for ex, cn in (('sse', 'ETF份额(沪市)'), ('szse', 'ETF份额(深市)')):
                    mx = by_ex.get(ex)
                    lag = (base_date - mx).days if mx else None
                    entry = {
                        'table': f'etf_scale_daily[{ex}]', 'label': cn,
                        'date_column': 'trade_date',
                        'max_date': mx.strftime('%Y%m%d') if mx else None,
                        'lag_days': lag, 'status': '绿灯', 'exempt': False, 'max_lag_days': 3,
                    }
                    if mx is None or (lag is not None and lag > 3):
                        entry['status'] = '红灯'
                        red.append(entry)
                    elif lag is not None and lag > 0:
                        entry['status'] = '黄灯'
                        yellow.append(entry)
                    rows.append(entry)
        except Exception as e:
            self.logger.debug(f'ETF 分所巡检跳过: {e}')

        # 3) 宏观逐指标按频度校验 + 中债曲线豁免行
        try:
            mcr = db.execute_query(
                "SELECT indicator_code, MAX(trade_date) AS mx "
                "FROM macro_indicator_daily GROUP BY indicator_code"
            )
            if mcr:
                daily_codes = {'SHIBOR_ON', 'SHIBOR_1W', 'SHIBOR_2W', 'SHIBOR_1M',
                               'SHIBOR_3M', 'SHIBOR_6M', 'SHIBOR_9M', 'SHIBOR_1Y'}
                stale_items = []
                min_dt = None
                for r in mcr:
                    code = str(r['indicator_code'])
                    mx = _to_date(r['mx'])
                    if mx is None:
                        stale_items.append(f'{code}(空)')
                        continue
                    if min_dt is None or mx < min_dt:
                        min_dt = mx
                    lim = 5 if code in daily_codes else 50
                    if (base_date - mx).days > lim:
                        stale_items.append(f'{code}({mx.strftime("%Y%m%d")})')
                entry = {
                    'table': 'macro_indicator_daily[per_indicator]',
                    'label': '宏观逐指标新鲜度',
                    'date_column': 'trade_date',
                    'max_date': min_dt.strftime('%Y%m%d') if min_dt else None,
                    'lag_days': (base_date - min_dt).days if min_dt else None,
                    'status': '红灯' if stale_items else '绿灯',
                    'exempt': False, 'max_lag_days': 50,
                }
                if stale_items:
                    entry['detail'] = f'滞后 {len(stale_items)} 项: ' + ', '.join(stale_items[:6])
                    red.append(entry)
                rows.append(entry)
        except Exception as e:
            self.logger.debug(f'宏观逐指标巡检跳过: {e}')

        # 中债国债收益率曲线（未接入明确豁免）
        rows.append({
            'table': 'chinabond_yield_curve', 'label': '中债国债收益率曲线',
            'date_column': 'trade_date', 'max_date': None, 'lag_days': None,
            'status': '豁免', 'exempt': True, 'max_lag_days': 3,
            'detail': '站点反爬未接入，豁免留痕',
        })

        # 4) 外围日K按注册标的组检查最小最新日（避免恒指/美指新日掩盖滞后港股）
        try:
            review_cfg = (cfg.get('review_sync') or {}) if isinstance(cfg, dict) else {}
            reg_codes = [
                e.get('code') for e in (
                    list(review_cfg.get('overseas_kline_indices') or [])
                    + list(review_cfg.get('overseas_kline_stocks') or [])
                )
                if isinstance(e, dict) and e.get('code')
            ]
            if reg_codes:
                okr = db.execute_query(
                    "SELECT market_code, MAX(trade_date) AS mx "
                    "FROM overseas_kline_day WHERE market_code = ANY(%s) GROUP BY market_code",
                    (reg_codes,),
                )
                by_code = {str(r['market_code']): _to_date(r['mx']) for r in (okr or [])}
                lag_codes = []
                min_dt = None
                for c in reg_codes:
                    mx = by_code.get(c)
                    if mx is None:
                        lag_codes.append(f'{c}(缺)')
                        continue
                    if min_dt is None or mx < min_dt:
                        min_dt = mx
                    if (base_date - mx).days > 5:
                        lag_codes.append(f'{c}({mx.strftime("%Y%m%d")})')
                entry = {
                    'table': 'overseas_kline_day[registered]',
                    'label': '外围日K(全注册标的最小日)',
                    'date_column': 'trade_date',
                    'max_date': min_dt.strftime('%Y%m%d') if min_dt else None,
                    'lag_days': (base_date - min_dt).days if min_dt else None,
                    'status': '红灯' if lag_codes else '绿灯',
                    'exempt': False, 'max_lag_days': 5,
                }
                if lag_codes:
                    entry['detail'] = f'滞后 {len(lag_codes)}/{len(reg_codes)} 标的: ' + ', '.join(lag_codes[:6])
                    red.append(entry)
                rows.append(entry)
        except Exception as e:
            self.logger.debug(f'外围日K按组巡检跳过: {e}')

    def _render(self, base_str: str, rows: List[Dict[str, Any]],
                red: List[Dict], yellow: List[Dict]) -> List[str]:
        lines = [
            f'- 基准日（最近已收盘交易日）: {base_str}',
            f'- 红灯 {len(red)} 项 / 黄灯 {len(yellow)} 项',
            '',
            '| 表 | 名称 | 最新数据日 | 滞后自然日 | 阈值 | 状态 |',
            '| --- | --- | --- | --- | --- | --- |',
        ]
        for r in rows:
            lines.append(
                f"| {r['table']} | {r['label']} | {r.get('max_date') or '-'} | "
                f"{r.get('lag_days') if r.get('lag_days') is not None else '-'} | "
                f"{r['max_lag_days']} | {r['status']}{'（' + r.get('detail', '') + '）' if r.get('detail') else ''} |"
            )
        if red:
            lines.append('')
            lines.append('**红灯处置**：对应源补采（编排内源重跑 `sync-review-all --sources=<源>`；'
                         '编排外源跑对应 sync-* 命令）；north_flow_detail_daily 为源侧停披露豁免项，不计红。')
        return lines


class DatabaseFacade:
    """最小 DB 门面：只暴露 execute_query，便于巡检在无完整 DatabaseConnection 场景复用"""

    def __init__(self, config_manager: ConfigManager):
        from ..database import DatabaseConnection
        self._db = DatabaseConnection(config_manager)

    def execute_query(self, query: str, params: tuple = None) -> List[Dict[str, Any]]:
        return self._db.execute_query(query, params)

    # F2 数据日校验复用同一门面
    def fetch_one(self, query: str, params: tuple = None) -> Optional[Dict[str, Any]]:
        return self._db.fetch_one(query, params)
