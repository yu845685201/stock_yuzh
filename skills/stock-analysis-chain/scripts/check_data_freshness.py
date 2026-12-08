#!/usr/bin/env python3
"""数据新鲜度前置检查（stock-analysis-chain skill 第 1 步）。

比较 his_kline_day 的最新交易日与 base_trade_calendar 的最近交易日，
输出「落后交易日数」，供 agent 判断是否需要先补数。

用法（无需 cd，脚本自行定位项目）：
    <stock_yuzh>/.venv/bin/python <skill>/scripts/check_data_freshness.py
"""

from __future__ import annotations

import sys
from datetime import datetime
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

    today = datetime.now().strftime("%Y%m%d")
    with DataReader(ConfigManager()) as reader:
        latest = reader.latest_trade_date()
        # 交易日历会预排到年底，必须用「今天」作为上界，否则会误报落后几十天
        calendar_last = reader.last_trading_day(on_or_before=today)
        if not latest:
            print("K线最新交易日: （his_kline_day 为空）")
            print("结论: 无数据，需先跑 sync_kline_day")
            return 2

        lag = 0
        if calendar_last:
            rows = reader._query(
                """
                SELECT COUNT(*) FROM base_trade_calendar
                WHERE is_trading_day = 1 AND calendar_date > %s AND calendar_date <= %s
                """,
                (f"{latest[:4]}-{latest[4:6]}-{latest[6:]}", f"{calendar_last[:4]}-{calendar_last[4:6]}-{calendar_last[6:]}"),
            )
            lag = int(rows[0][0]) if rows else 0

    print(f"最新K线交易日: {latest}")
    print(f"日历最近交易日: {calendar_last or '（日历无数据）'}")
    print(f"落后交易日数: {lag}")
    if lag == 0:
        print("结论: 数据新鲜，可直接跑分析链")
    else:
        print(f"结论: 落后 {lag} 个交易日，建议先提示用户跑 sync_kline_day（不自动同步）")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
