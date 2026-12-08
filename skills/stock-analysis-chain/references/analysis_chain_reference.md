# 股票技术分析链 · 详细参考

> 对应实现：`stock_yuzh/backend/src/analysis/`（方案 `doc/技术分析链方案设计.MD` V1.1）
> 代码内的权威登记表是 `stock_yuzh/backend/src/analysis/README.MD`，本文件是其技能侧摘要。

## 1. 分析模块目录

完整口径见权威登记表 `backend/src/analysis/README.MD`（模块清单以该表为准）；常用如下：

**daily_review 链（25 模块列，2026-10-24 起含缠论背驰买点列；R1-R4 为 2026-10-18 合入）**：

| 英文名 | 中文名 | 返回值 | 参数 |
|---|---|---|---|
| limit_up_today | 是否涨停 | 是 / 否 / 数据不足 | 无 |
| consecutive_limit_up | 连续涨停数 | 整数（≥0，0=锚定日未涨停）/ 数据不足 | max_lookback=60 |
| limit_down_today | 是否跌停 | 是 / 否 / 数据不足 | 无 |
| burst_limit | 是否炸板 | 是 / 否 / 数据不足 | 无 |
| limit_up_premium | 昨日涨停今日溢价 | 数值（%，2位）/ 否 / 数据不足 | 无 |
| big_mover | 大涨大跌 | 大涨 / 大跌 / 否 / 数据不足 | up_pct=5.0, down_pct=-5.0 |
| volume_surge | 放量倍数 | 数值（倍，4位）/ 数据不足 | window=5 |
| volume_trend | 量能趋势档位 | 连续放量 / 放量 / 温和 / 缩量 / 数据不足 | 连续阈值=3 |
| new_high_low | 60日新高新低 | 新高 / 新低 / 否 / 数据不足 | window=60 |
| money_trend | 资金趋势 | 理由串（如「净流入1.20亿/连3天」）/ 否 / 数据不足 | 依赖 env mf_history_map（money_flow_daily 近 10 行） |

**转天候选 R1~R4 4 模块**（2026-10-18 起为 daily_review 链 R 列，原独立候选链已删除；
理由串 / 否 / 数据不足；谓词与报告层第六章共用 `candidate_rules`，链须配
`env: a_share_candidates`）：
`r1_ladder_relay`（梯队接力）/ `r2_mainline_follow`（主线跟随）/ `r3_trend_new_high`
（趋势新高）/ `r4_institution_seat`（机构席位）。**P4-1（2026-10-25）起四模块均带链侧
VETO 入口**（env `cand_veto_map` 与报告层出池同源；R1/R2 另有反抽板
veto——近 3 日高位板放量长阴后的涨停即否）。

**外围域模块**（hk_stock_review / overseas_index_scan 链）：
`big_mover` / `chg_5d` / `chg_20d`（5日/20日累计%）/ `volume_surge` / `new_high_low` /
`position_60d`（60日位置%）/ `ah_5d_diff`（AH 5日差）/ `ah_premium`（AH溢价%）。

**报告层四期新增（2026-10-07，非链模块，登记在 review/ 下）**：`money_effect.py`
（赚钱效应五组）/ `verifier.py`（昨日预期核验）/ `sections/yesterday_review.py`
（〇昨日核验章节）/ `sync/news_telegraph_manager.py`（新浪 7x24 要闻采集）——
链 CSV 逐字节不受影响。

**周期性校准工具（2026-10-17 补登记，非每日）**：`review/sentiment_calibration.py`
（四态判据网格搜索，只读产出阈值提案）+ CLI `review backfill-sentiment`
（回填 sentiment_metrics_daily，与报告层同口径）/ `review calibrate-sentiment`
（跑校准）。每日情绪读数由报告层独立重算、不依赖该表；使用时机与解读纪律见
SKILL.md B6。

新增模块后必须登记 `backend/src/analysis/README.MD`，否则 `analyze list-modules` 会告警。

## 2. 涨停判定口径

```
涨停 ⟺ change_rate ≥ 阈值(板块, 制度, ST) ∧ close ≥ high
```

制度分段阈值：

| 板块 / 状态 | 阈值 | 生效区间 |
|---|---|---|
| 主板（60/00）非 ST | change_rate ≥ 9.90 | 1996-12-16 起 |
| 主板 ST | ≥ 4.90 | 1996-12-16 起 |
| 创业板（30） | ≥ 19.90 | 2020-08-24 起（此前 10%，ST 5%） |
| 科创板（68） | ≥ 19.90 | 2019-07-22 起 |
| 北交所（4/8/92） | ≥ 29.90 | 2021-11-15 起 |
| — | 无涨跌停制度 | 1996-12-16 前 → 数据不足 |

几点必须知道的语义：

- `close ≥ high` 是**逻辑必要条件**（收于涨停 ⟹ 收盘价即当日最高价），加到纯阈值法上
  可把历史日期的精确率从 5.7%~34.5% 提升到 100%，且召回率不变。
- 阈值法**不设上限**：`change_rate` 超过制度上限时仍按「≥ 阈值」判为涨停。
  这类行必然同时被预检标记为「前复权断裂」，属数据问题而非判定问题。
- 上市首日（`trade_date == list_date`）不判定 → 数据不足。
- 锚定日无 K 线（停牌）→ 数据不足，不会用旧数据冒充当日。
- 停牌造成的行缺失不打断连板计数（按可得行连续计数）。

## 3. 数据预检（存疑）规则

| 规则 | 判定 | 输出格式 |
|---|---|---|
| 前复权断裂 | `\|change_rate\| > 制度上限 + 0.6 个百分点` | `20260331前复权断裂(涨跌幅10.65%超出制度上限±10.00%)` |
| 单日缺行 | 交易日历内孤立缺行 | `20260429缺日(上一交易日20260428)` |
| 连续缺行 | ≥2 交易日缺行 → **疑似停牌**，不计入存疑 | 记入 `.meta.json` 的 `precheck` |

设计依据（实测，uat 库 16,492,243 行）：

- 方案原定的断裂规则（`close[t-1]` vs `preclose[t]` 相对差 > 0.1%）**恒不触发**：
  全表 `preclose == lag(close)` 占 **99.987%**，二者相对差恒为 0。
- 停牌缺口若一律判存疑，会使 8.7% 的股票被标记（实测 452/5200），淹没真正的数据问题；
  连续缺行呈明显 5 日 / 10 日 / 20 日簇（典型停牌形态），故单列。
  如需回到方案原文行为：`--missing-day-mode all`，或改 `analysis.missing_day_mode`。
- 断裂检测只能捕捉「超过上限」的断裂，属**存疑下界**；轻度基准偏移不会被标记。

## 4. 实测数据健康度（决定结论可信度）

主板非 ST 行中 `|change_rate|` 突破制度上限（±10.5%）的比例：

| 年份 | 2008 | 2015 | 2020 | 2022 | 2023 | 2024 | 2025 | 2026 |
|---|---|---|---|---|---|---|---|---|
| 占比 | 15.17% | 8.04% | 1.61% | 0.79% | 0.25% | 0.40% | 0.13% | 0.01% |

结论：**锚定日/近期判定可信，历史回看可信度随年份递减**。
`--as-of` 回看时必须把这一点写进解读。

对照参考：`raw_close`（未复权）序列的越界比例全期仅 0.02%~0.6%，是干净的原始价格序列。

## 5. 分析窗口（lookback）

在链 YAML 配置，**默认最近 1 年**：

| 写法 | 含义 |
|---|---|
| `1y` / `2y` | 自然年（`20260923` − `1y` = `20250923`） |
| `6m` / `3m` | 自然月 |
| `250d` / `120d` | 交易日数（按 `base_trade_calendar` 精确回溯） |
| `250`（纯数字） | 交易日数 |
| `0` / `all` | 全历史（约 1,650 万行 / 3 GB 内存，慎用） |

- 实际窗口 = `max(链 lookback, 各模块 effective_lookback())`；被扩展时
  `.meta.json.window_expanded_by_modules = true`，CLI 提示「因模块回看需求扩展」。
- 非法写法在链加载阶段即报错。
- CLI 一次性覆盖：`--lookback 6m`。
- 实测规模（锚定日 20260923）：`1y` → 243 交易日 / 14 秒；`6m` → 128；`250d` → 251。

## 6. 输出物

| 文件 | 内容 |
|---|---|
| `<链名>_<锚定日>.csv` | UTF-8 with BOM；列：股票代码, 股票名称, 是否存疑, 存疑原因, 模块列…；按股票代码排序 |
| `<链名>_<锚定日>.progress.json` | status/total/done/percent/elapsed/eta/warnings/csv/error |
| `<链名>_<锚定日>.meta.json` | 模块、耗时、股票数、存疑数、`lookback` / `window_start` / `window_trading_days` / `window_expanded_by_modules`、precheck 统计（断裂/缺行/停牌） |

输出目录：`analysis.output_dir`（默认 `stock_yuzh/data/analysis`）。

## 7. 性能与约束

- 默认窗口 1y（243 交易日）实测 COPY 0.8s + 解析 0.7s / 内存约 260 MB；
  单链全市场端到端 **13~20 秒**。
- 对数据库**只读**，不触发任何 `sync_*`；无默认链，必须显式指定 `--chain`/`--modules`。
- 同一锚定日重复运行，CSV **逐字节一致**（已验证 SHA-256 相同）。

## 8. CLI 速查

```bash
cd <repo>/stock_yuzh/backend
export NO_PROXY=127.0.0.1,localhost
PY=../.venv/bin/python

$PY run_cli.py analyze run --chain limit_up_scan                        # 执行链（默认窗口 1y）
$PY run_cli.py analyze run --chain limit_up_scan --lookback 6m          # 临时覆盖分析窗口
$PY run_cli.py analyze run --modules limit_up_today --as-of 20150901    # 临时链 + 历史锚定日
$PY run_cli.py analyze run --chain limit_up_scan --missing-day-mode all # 回到方案原文缺行口径
$PY run_cli.py analyze list-chains
$PY run_cli.py analyze list-modules
$PY run_cli.py analyze progress --chain limit_up_scan [--json]
```

对应单测：`cd stock_yuzh/backend && ../.venv/bin/python -m pytest test/analysis -q`（109 例）。
