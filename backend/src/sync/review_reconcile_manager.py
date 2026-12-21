"""
盘后日频数据对账与下游联动补齐（轻量高 ROI 版，零新增控制表）

职责（对给定一个或多个交易日）：
1. 盘后包对拍（可选，复用 TdxOfficialSource 本地 zip 缓存）：
   - 识别 A 股有成交缺口（包内 volume>0 & amount>0 而 his_kline_day 缺失，分沪深 / 北交）；
   - 识别 raw_close 偏差 > 0.01 元、volume 偏差 > 100 股（1 手零股容差）；
2. 下游缺口扫描（直查 PG）：
   - money_flow_daily：his_kline_day (amount > 0) LEFT JOIN money_flow_daily IS NULL；
   - stock_valuation_daily：his_kline_day LEFT JOIN stock_valuation_daily IS NULL；
   - sentiment_metrics_daily：当日情绪行是否存在。
3. 修复执行（仅 apply=True）：
   - 沪深日K缺口/价格偏差/成交量偏差 → SyncManager.sync_kline_day(ts_codes=..., force=True)；
   - 北交日K缺口/偏差 → BjKlineManager.execute(trade_date=ymd, days_back=0)；
   - 资金流缺口（按修复后的 his_kline_day 重算）→ MoneyFlowManager.execute(trade_date=ymd, codes=...)；
   - 估值缺口（或当日日K发生补修 / 强制重算）→ ValuationCalcManager.execute(trade_date=ymd)；
   - 情绪指标（当日缺失或任一日K发生补修 / 强制重算）→ SentimentMetricsManager.execute(start_date=最早变动日, end_date=最新日K日)。
4. 复核验证：apply=True 时复用内存中的盘后包重跑一遍检查，产出修复前后对比与报告。
"""

import logging
from datetime import datetime
from typing import Any, Dict, List, Optional

from ..config.config_manager import ConfigManager
from ..data_sources.tdx_official_source import TdxOfficialSource
from ..database.connection import DatabaseConnection
from .bj_kline_manager import (
    AUDIT_DIFF_TOLERANCE,
    AUDIT_VOLUME_TOLERANCE,
    _AUDIT_STOCK_PREFIXES,
    _BJ_NON_STOCK_PREFIXES,
    audit_kline_against_package,
)
from .review_common import latest_closed_trade_date, validate_bj_stock_code, write_review_report

logger = logging.getLogger(__name__)


def _normalize_ymd(value: str) -> str:
    s = str(value or '').strip().replace('-', '')
    if len(s) != 8 or not s.isdigit():
        raise ValueError(f'非法交易日: {value!r}，应为 yyyyMMdd')
    return s


def _count_package_traded_stocks(package: List[Dict[str, Any]]) -> int:
    """统计盘后包中当日有成交（volume>0 且 amount>0）的沪深北 A 股总数。"""
    n = 0
    for item in package or []:
        market = item.get('market')
        code = str(item.get('code') or '').strip()
        if market in _AUDIT_STOCK_PREFIXES:
            if not code.startswith(_AUDIT_STOCK_PREFIXES[market]):
                continue
        elif market == 'bj':
            if code[:3] in _BJ_NON_STOCK_PREFIXES:
                continue
            try:
                validate_bj_stock_code(code)
            except ValueError:
                continue
        else:
            continue
        if int(item.get('volume') or 0) > 0 and float(item.get('amount') or 0.0) > 0:
            n += 1
    return n


class ReviewReconcileManager:
    """盘后日频数据对账与下游联动补齐"""

    def __init__(self, config_manager: ConfigManager):
        self.config_manager = config_manager
        self.config = config_manager.load_config()
        self.db = DatabaseConnection(config_manager)
        self.db.ensure_review_tables()
        self.official_source = TdxOfficialSource(self.config)

    # ---------- 单日只读体检 ----------

    def inspect_day(self, ymd: str,
                    package: Optional[List[Dict[str, Any]]] = None,
                    package_status: str = 'ok') -> Dict[str, Any]:
        """对单个交易日执行只读体检，返回结构化缺口清单与计数。"""
        ymd = _normalize_ymd(ymd)
        db_kline = self.db.fetch_all(
            "SELECT ts_code, stock_code, raw_close, volume, amount "
            "FROM his_kline_day WHERE trade_date = %s",
            (ymd,))
        kline_rows = len(db_kline)
        kline_traded_rows = sum(1 for r in db_kline if float(r.get('amount') or 0) > 0)

        missing_traded_sh_sz: List[str] = []
        missing_traded_bj: List[str] = []
        missing_untraded: List[str] = []
        price_diff_codes: List[str] = []
        volume_diff_codes: List[str] = []
        package_traded_stocks = 0

        if package is not None:
            package_traded_stocks = _count_package_traded_stocks(package)
            diffs = audit_kline_against_package(
                package, db_kline, ymd, include_bj=True,
                price_tol=AUDIT_DIFF_TOLERANCE, volume_tol=AUDIT_VOLUME_TOLERANCE)
            for d in diffs:
                ts_code = d.get('ts_code') or f"{d['market']}.{d['code']}"
                kind = d.get('kind')
                if kind == 'missing':
                    if d.get('traded'):
                        if d.get('market') == 'bj':
                            missing_traded_bj.append(ts_code)
                        else:
                            missing_traded_sh_sz.append(ts_code)
                    else:
                        missing_untraded.append(ts_code)
                elif kind == 'price_diff':
                    price_diff_codes.append(ts_code)
                elif kind == 'volume_diff':
                    volume_diff_codes.append(ts_code)

        missing_traded_sh_sz = sorted(set(missing_traded_sh_sz))
        missing_traded_bj = sorted(set(missing_traded_bj))
        missing_untraded = sorted(set(missing_untraded))
        price_diff_codes = sorted(set(price_diff_codes))
        volume_diff_codes = sorted(set(volume_diff_codes))

        missing_money_flow = self.db.fetch_missing_money_flow_codes(ymd)
        missing_valuation = self.db.fetch_missing_valuation_codes(ymd)
        sentiment_row = self.db.fetch_sentiment_row(ymd)
        sentiment_exists = sentiment_row is not None
        sentiment_stock_count = (
            int(sentiment_row['stock_count'])
            if sentiment_row is not None and sentiment_row.get('stock_count') is not None
            else None
        )
        sentiment_stale = (
            (not sentiment_exists)
            or (sentiment_stock_count is not None and sentiment_stock_count != kline_rows)
        )

        clean = (
            len(missing_traded_sh_sz) == 0
            and len(missing_traded_bj) == 0
            and len(price_diff_codes) == 0
            and len(volume_diff_codes) == 0
            and len(missing_money_flow) == 0
            and len(missing_valuation) == 0
            and (not sentiment_stale)
            and kline_rows > 0
        )
        return {
            'trade_date': ymd,
            'package_status': package_status,
            'package_traded_stocks': package_traded_stocks,
            'kline_rows': kline_rows,
            'kline_traded_rows': kline_traded_rows,
            'missing_traded_sh_sz': missing_traded_sh_sz,
            'missing_traded_bj': missing_traded_bj,
            'missing_untraded': missing_untraded,
            'price_diff_codes': price_diff_codes,
            'volume_diff_codes': volume_diff_codes,
            'missing_money_flow': missing_money_flow,
            'missing_valuation': missing_valuation,
            'sentiment_exists': sentiment_exists,
            'sentiment_stock_count': sentiment_stock_count,
            'sentiment_stale': sentiment_stale,
            'clean': clean,
        }

    # ---------- 主流程 ----------

    def execute(self,
                trade_date: Optional[str] = None,
                trade_dates: Optional[List[str]] = None,
                apply: bool = False,
                skip_package: bool = False,
                save_to_csv: bool = False,
                recompute_valuation: bool = False,
                recompute_sentiment: bool = False) -> Dict[str, Any]:
        """执行盘后对账；apply=False 仅只读体检，apply=True 按缺口联动修复并复核。"""
        started = datetime.now()
        dates = self._resolve_dates(trade_date, trade_dates)
        result: Dict[str, Any] = {
            'success': False,
            'apply': apply,
            'dates': dates,
            'days': {},
            'sentiment_recomputed': None,
            'errors': [],
            'clean': False,
            'report_path': None,
        }
        if not dates:
            result['errors'].append('未解析到有效交易日')
            result['duration'] = (datetime.now() - started).total_seconds()
            return result

        packages: Dict[str, Optional[List[Dict[str, Any]]]] = {}
        pkg_status_map: Dict[str, str] = {}
        earliest_sentiment_date: Optional[str] = None

        for ymd in dates:
            pkg, pkg_status = self._load_package(ymd, skip_package)
            packages[ymd] = pkg
            pkg_status_map[ymd] = pkg_status

            before = self.inspect_day(ymd, package=pkg, package_status=pkg_status)
            day_rec: Dict[str, Any] = {
                'before': before,
                'actions': {},
                'after': before,
            }
            result['days'][ymd] = day_rec

            if not apply:
                continue

            kline_changed = False
            # 1) 沪深日K缺口/价格偏差/成交量偏差修复
            sh_sz_price_vol = [
                c for c in (before['price_diff_codes'] + before['volume_diff_codes'])
                if not c.startswith('bj.')
            ]
            sh_sz_repair = sorted(set(before['missing_traded_sh_sz']) | set(sh_sz_price_vol))
            if sh_sz_repair:
                kline_res = self._repair_sh_sz_kline(ymd, sh_sz_repair, save_to_csv=save_to_csv)
                day_rec['actions']['kline_sh_sz'] = {
                    'requested': len(sh_sz_repair),
                    'success': bool(kline_res.get('success')),
                    'db_rows': int(kline_res.get('db_rows') or 0),
                    'failed_stocks': int(kline_res.get('failed_stocks') or 0),
                }
                if kline_res.get('db_rows'):
                    kline_changed = True
                if not kline_res.get('success'):
                    result['errors'].append(
                        f'{ymd} 沪深日K补修未完全成功: failed={kline_res.get("failed_stocks")} '
                        f'errors={kline_res.get("errors")}')

            # 2) 北交日K缺口/偏差修复
            bj_price_vol = [
                c for c in (before['price_diff_codes'] + before['volume_diff_codes'])
                if c.startswith('bj.')
            ]
            bj_repair = sorted(set(before['missing_traded_bj']) | set(bj_price_vol))
            if bj_repair:
                bj_res = self._repair_bj_kline(ymd)
                day_rec['actions']['kline_bj'] = {
                    'requested': len(bj_repair),
                    'success': bool(bj_res.get('success')),
                    'rows': int((bj_res.get('stats') or {}).get('rows') or 0),
                }
                if (bj_res.get('stats') or {}).get('rows'):
                    kline_changed = True
                if not bj_res.get('success'):
                    result['errors'].append(f'{ymd} 北交日K补修失败: {bj_res.get("errors")}')

            # 3) 资金流缺口补采（基于补修后的 his_kline_day 重算缺口）
            mf_missing = self.db.fetch_missing_money_flow_codes(ymd)
            if mf_missing:
                mf_res = self._repair_money_flow(ymd, mf_missing)
                mf_stats = mf_res.get('stats') or {}
                day_rec['actions']['money_flow'] = {
                    'requested': len(mf_missing),
                    'success': bool(mf_res.get('success')),
                    'stocks_ok': int(mf_stats.get('stocks_ok') or 0),
                    'stocks_failed': int(mf_stats.get('stocks_failed') or 0),
                    'rows': int(mf_stats.get('rows') or 0),
                }
                if not mf_res.get('success'):
                    result['errors'].append(
                        f'{ymd} 资金流补采部分失败: ok={mf_stats.get("stocks_ok")} '
                        f'failed={mf_stats.get("stocks_failed")}')

            # 4) 估值自算缺口补齐 / 重算
            val_missing = self.db.fetch_missing_valuation_codes(ymd)
            if val_missing or kline_changed or recompute_valuation:
                val_res = self._recompute_valuation(ymd)
                val_stats = val_res.get('stats') or {}
                day_rec['actions']['valuation'] = {
                    'missing_before': len(val_missing),
                    'success': bool(val_res.get('success')),
                    'rows': int(val_stats.get('rows') or 0),
                }
                if not val_res.get('success'):
                    result['errors'].append(f'{ymd} 估值重算失败: {val_res.get("errors")}')

            # 5) 标记情绪指标重算起点（缺失、stock_count 与日K不一致、日K补修或强制重算均触发）
            if before['sentiment_stale'] or kline_changed or recompute_sentiment:
                if earliest_sentiment_date is None or ymd < earliest_sentiment_date:
                    earliest_sentiment_date = ymd

        # 6) 情绪指标级联重算（从最早变动日一直算到库内最新日K日，保证次日溢价/晋级率链条一致）
        if apply and earliest_sentiment_date is not None:
            latest_kline = self._latest_kline_date()
            end_sent = max(dates[-1], latest_kline) if latest_kline else dates[-1]
            sent_res = self._recompute_sentiment(earliest_sentiment_date, end_sent)
            sent_stats = sent_res.get('stats') or {}
            result['sentiment_recomputed'] = {
                'start_date': earliest_sentiment_date,
                'end_date': end_sent,
                'success': bool(sent_res.get('success')),
                'days_done': int(sent_stats.get('days_done') or 0),
                'rows': int(sent_stats.get('rows') or 0),
            }
            if not sent_res.get('success'):
                result['errors'].append(f'情绪指标重算失败: {sent_res.get("errors")}')

        # 7) apply 后复核体检
        if apply:
            for ymd in dates:
                result['days'][ymd]['after'] = self.inspect_day(
                    ymd, package=packages[ymd], package_status=pkg_status_map[ymd])

        # 8) 落盘结构化对账清单（tmp/kline_day_reconcile_<ymd>.json），供 coverage.py 消费
        reconcile_manifests: Dict[str, str] = {}
        for ymd in dates:
            snap = result['days'][ymd]['after'] if apply else result['days'][ymd]['before']
            try:
                reconcile_manifests[ymd] = self._save_reconcile_manifest(ymd, snap, applied=apply)
            except Exception as e:
                logger.warning(f'{ymd} 对账清单落盘失败（不影响对账主结果）: {e}')
        result['reconcile_manifests'] = reconcile_manifests

        all_clean = all(result['days'][d]['after']['clean'] for d in dates)
        result['clean'] = all_clean
        result['success'] = (not result['errors']) and (all_clean if apply else True)
        result['duration'] = (datetime.now() - started).total_seconds()
        result['report_path'] = self._write_report(result)
        return result

    def _save_reconcile_manifest(self, ymd: str, inspect_res: Dict[str, Any],
                                 applied: bool = False) -> str:
        """落盘单日盘后包对账清单（tmp/kline_day_reconcile_<ymd>.json）。"""
        from .review_common import save_manifest, tmp_dir
        missing_untraded = sorted(set(inspect_res.get('missing_untraded') or []))
        missing_untraded_names: Dict[str, str] = {}
        if missing_untraded:
            # 对账名单通常很小，一次回查即可把首页质量说明从代码补成代码+简称。
            try:
                rows = self.db.fetch_all(
                    "SELECT ts_code, stock_name FROM base_stock_info "
                    "WHERE ts_code = ANY(%s)", (missing_untraded,))
                for row in rows or []:
                    code = str(row.get('ts_code') or '').strip()
                    name = str(row.get('stock_name') or '').strip()
                    if code and name:
                        missing_untraded_names[code] = name
            except Exception as exc:  # 名称增强失败不应影响对账主结果落盘
                logger.warning('%s 对账缺口简称回查失败（保留代码）: %s', ymd, exc)
        payload = {
            'trade_date': ymd,
            'applied': bool(applied),
            'package_status': inspect_res.get('package_status'),
            'package_traded_stocks': int(inspect_res.get('package_traded_stocks') or 0),
            'kline_rows': int(inspect_res.get('kline_rows') or 0),
            'kline_traded_rows': int(inspect_res.get('kline_traded_rows') or 0),
            'missing_traded': sorted(
                set(inspect_res.get('missing_traded_sh_sz') or [])
                | set(inspect_res.get('missing_traded_bj') or [])
            ),
            'missing_untraded': missing_untraded,
            'missing_untraded_names': missing_untraded_names,
            'price_diff_codes': sorted(set(inspect_res.get('price_diff_codes') or [])),
            'volume_diff_codes': sorted(set(inspect_res.get('volume_diff_codes') or [])),
            'clean': bool(inspect_res.get('clean')),
            'updated_at': datetime.now().isoformat(timespec='seconds'),
        }
        path = tmp_dir() / f'kline_day_reconcile_{ymd}.json'
        save_manifest(path, payload)
        return str(path)

    # ---------- 委托执行（便于单测 mock） ----------

    def _load_package(self, ymd: str, skip_package: bool) -> tuple:
        if skip_package:
            return None, 'skipped'
        try:
            return self.official_source.fetch_daily_package(ymd), 'ok'
        except ValueError as e:
            logger.info(f'{ymd} 盘后包未发布，跳过包对拍（仅执行库内下游对账）: {e}')
            return None, 'unpublished'
        except Exception as e:
            logger.warning(f'{ymd} 盘后包读取失败，降级为库内下游对账: {e}')
            return None, f'error:{e}'

    def _repair_sh_sz_kline(self, ymd: str, ts_codes: List[str],
                            save_to_csv: bool = False) -> Dict[str, Any]:
        from .sync_manager import SyncManager
        return SyncManager(self.config_manager).sync_kline_day(
            init_mode=False, start_date=ymd, end_date=ymd,
            ts_codes=ts_codes, save_to_csv=save_to_csv, save_to_db=True, force=True)

    def _repair_bj_kline(self, ymd: str) -> Dict[str, Any]:
        from .bj_kline_manager import BjKlineManager
        return BjKlineManager(self.config_manager).execute(trade_date=ymd, days_back=0)

    def _repair_money_flow(self, ymd: str, codes: List[str]) -> Dict[str, Any]:
        from .money_flow_manager import MoneyFlowManager
        return MoneyFlowManager(self.config_manager).execute(trade_date=ymd, codes=codes)

    def _recompute_valuation(self, ymd: str) -> Dict[str, Any]:
        from .valuation_calc_manager import ValuationCalcManager
        return ValuationCalcManager(self.config_manager).execute(trade_date=ymd)

    def _recompute_sentiment(self, start_date: str, end_date: str) -> Dict[str, Any]:
        from .sentiment_metrics_manager import SentimentMetricsManager
        return SentimentMetricsManager(self.config_manager).execute(
            start_date=start_date, end_date=end_date)

    def _latest_kline_date(self) -> Optional[str]:
        rows = self.db.execute_query("SELECT MAX(trade_date) AS d FROM his_kline_day")
        if rows and rows[0].get('d'):
            return str(rows[0]['d']).replace('-', '')[:8]
        return None

    def _resolve_dates(self, trade_date: Optional[str],
                       trade_dates: Optional[List[str]]) -> List[str]:
        raw: List[str] = []
        if trade_dates:
            raw.extend(trade_dates)
        elif trade_date:
            raw.extend(p.strip() for p in str(trade_date).split(',') if p.strip())
        else:
            raw.append(latest_closed_trade_date(self.db))
        return sorted({_normalize_ymd(d) for d in raw})

    def _write_report(self, result: Dict[str, Any]) -> Optional[str]:
        mode = '执行修复' if result['apply'] else '只读体检'
        lines = [
            f"- 模式：{mode}；目标日期：{', '.join(result['dates'])}；"
            f"全部达标：{'是' if result['clean'] else '否'}",
            '',
            '| 交易日 | 盘后包 | 日K(有成交) | 缺口(沪深/北交) | 价差 | 量差(>100股) | 缺资金流 | 缺估值 | 情绪表 | 状态 |',
            '|---|---|---:|---|---:|---:|---:|---:|---|---|',
        ]
        for ymd in result['dates']:
            rec = result['days'][ymd]
            snap = rec['after'] if result['apply'] else rec['before']
            sent_txt = '缺' if not snap['sentiment_exists'] else (
                f"滞后({snap['sentiment_stock_count']}/{snap['kline_rows']})"
                if snap.get('sentiment_stale') else '一致'
            )
            lines.append(
                f"| {ymd} | {snap['package_status']} | {snap['kline_rows']}({snap['kline_traded_rows']}) "
                f"| {len(snap['missing_traded_sh_sz'])}/{len(snap['missing_traded_bj'])} "
                f"| {len(snap['price_diff_codes'])} | {len(snap['volume_diff_codes'])} "
                f"| {len(snap['missing_money_flow'])} | {len(snap['missing_valuation'])} "
                f"| {sent_txt} "
                f"| {'✓' if snap['clean'] else '✗'} |"
            )
        if result.get('sentiment_recomputed'):
            sr = result['sentiment_recomputed']
            lines.append('')
            lines.append(
                f"- 情绪指标级联重算：{sr['start_date']}~{sr['end_date']}，"
                f"完成 {sr['days_done']} 日（{'成功' if sr['success'] else '失败'}）"
            )
        if result['errors']:
            lines.append('')
            lines.append(f"- 错误：{result['errors']}")
        status = '完成' if result['success'] else '存在未清零缺口/错误'
        return write_review_report('盘后日频数据对账报告', 'review_reconcile_report',
                                   status, lines, result.get('duration'))
