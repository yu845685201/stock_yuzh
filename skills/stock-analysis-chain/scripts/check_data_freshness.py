#!/usr/bin/env python3
"""数据新鲜度前置检查（stock-analysis-chain skill 第 1 步）。

比较 his_kline_day 的最新交易日与 base_trade_calendar 的最近交易日，
输出「落后交易日数」，供 agent 判断是否需要先补数。

用法（无需 cd，脚本自行定位项目）：
    <stock_yuzh>/.venv/bin/python <skill>/scripts/check_data_freshness.py
"""

from __future__ import annotations

import sys
from datetime import datetime, timedelta, timezone
from pathlib import Path

# 定位 <repo_base>/stock_yuzh/backend → 供 src.* 导入
_HERE = Path(__file__).resolve().parent
#: skill 位于 <base>/.workbuddy/skills/ 时逐级向上即可命中；被安装到
#: ~/.workbuddy/skills/ 等外部位置时向上查找必然落空，回落到显式路径。
_FALLBACK_BACKEND = Path(
    "/Users/yuzh/develop/os/os_yuzh/04_工具/stock_yuzh_base/stock_yuzh/backend"
)


def _locate_backend() -> Path:
    for parent in _HERE.parents:
        candidate = parent / "stock_yuzh" / "backend"
        if (candidate / "run_cli.py").is_file():
            return candidate
    if (_FALLBACK_BACKEND / "run_cli.py").is_file():
        return _FALLBACK_BACKEND
    raise SystemExit(
        "未找到 backend 目录（已逐级向上查找，并回落到默认路径）。\n"
        f"  查找起点: {_HERE}\n  默认路径: {_FALLBACK_BACKEND}"
    )


REPO_BACKEND = _locate_backend()
sys.path.insert(0, str(REPO_BACKEND))


def main() -> int:
    from src.config import ConfigManager
    from src.analysis.data_reader import DataReader

    # 北京时间固定 UTC+8，避免 Python 3.8 环境缺少标准库 zoneinfo。
    now = datetime.now(timezone(timedelta(hours=8)))
    today = now.strftime("%Y%m%d")
    with DataReader(ConfigManager()) as reader:
        min_complete_rows = reader._min_complete_rows
        complete, raw_latest, raw_count = reader.latest_complete_trade_date()
        latest = complete
        # 交易日历会预排到年底，必须用「今天」作为上界，否则会误报落后几十天
        calendar_last = reader.last_trading_day(on_or_before=today)
        if not latest:
            print("K线最新交易日: （his_kline_day 为空）")
            print("结论: 无数据，需先跑 sync_kline_day")
            return 2

        # 盘中当日是交易日时，盘后复盘应到日仍是上一交易日；不能把当日
        # 零星 K 线当作已收盘数据。
        expected = calendar_last
        before_close = now.hour < 15 or (now.hour == 15 and now.minute < 30)
        if before_close and calendar_last == today:
            expected = reader.last_trading_day(
                on_or_before=(now - timedelta(days=1)).strftime("%Y%m%d"))

        lag = 0
        if expected:
            rows = reader._query(
                """
                SELECT COUNT(*) FROM base_trade_calendar
                WHERE is_trading_day = 1 AND calendar_date > %s AND calendar_date <= %s
                """,
                (f"{latest[:4]}-{latest[4:6]}-{latest[6:]}",
                 f"{expected[:4]}-{expected[4:6]}-{expected[6:]}"),
            )
            lag = int(rows[0][0]) if rows else 0

        complete_count = 0
        if latest:
            count_rows = reader._query(
                "SELECT COUNT(*) FROM his_kline_day WHERE trade_date = %s",
                (latest,),
            )
            complete_count = int(count_rows[0][0]) if count_rows else 0

    print(f"最新完整K线交易日: {latest}（{complete_count} 行）")
    if raw_latest and latest and raw_latest > latest:
        # 文案按场景区分：仅"盘中 + 零星日就是今天"才叫未收盘；
        # 收盘后或历史残缺日是"待同步补齐"，避免 15:30 后误报盘中。
        if before_close and raw_latest == today:
            print(f"零星未完整日期提示: {raw_latest}（{raw_count} 行 < {min_complete_rows}，"
                  "盘中未收盘已自动忽略）")
        else:
            print(f"零星未完整日期提示: {raw_latest}（{raw_count} 行 < {min_complete_rows}，"
                  "未达完整日行数门槛（待同步补齐），缺省锚定已自动跳过）")
    print(f"日历最近交易日: {calendar_last or '（日历无数据）'}")
    if before_close and calendar_last == today and expected:
        print(f"盘后复盘应到基准日: {expected}（当前 {now:%H:%M} 未达 15:30 收盘时点）")
    print(f"落后交易日数: {lag}")
    if lag == 0:
        print("结论: 数据新鲜，可直接跑分析链")
    else:
        print(f"结论: 落后 {lag} 个交易日，建议先提示用户跑 sync_kline_day（不自动同步）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
