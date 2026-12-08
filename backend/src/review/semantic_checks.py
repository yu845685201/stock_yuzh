"""Controlled claims; unrestricted prose never gains a verified label."""

import re


def check_semantics(note, bundle, predictions=None, manifest=None):
    errors = []
    bindings = []
    unverified = []
    conditional = []
    facts = bundle["facts"]
    # {{fact:ID}} resolves only to the frozen value, never a caller supplied value.
    for m in re.finditer(r"\{\{fact:([^}]+)\}\}", note):
        key = m.group(1)
        if key not in facts:
            errors.append("UNKNOWN_FACT:" + key)
        else:
            bindings.append(
                {"source_span": list(m.span()), "fact_ids": [key], "verification": "VERIFIED"}
            )
    for sentence in re.split(r"[。；;\n]", note):
        if not sentence.strip():
            continue
        is_cond = bool(
            re.search(
                r"若|如果|假如|一旦|可能|尚未|未出现|并未|没有|不是|不属于|未触发|未形成|未金叉|未死叉|昨日|前日|此前|历史",
                sentence,
            )
        )
        matched = False
        for code, row in bundle.get("lexicon", {}).items():
            if not (
                (row.get("name") and row["name"] in sentence)
                or code in sentence
                or re.search(
                    r"(?<![0-9])" + re.escape(code.split(".")[-1]) + r"(?![0-9])", sentence
                )
            ):
                continue
            for indicator in ("MACD", "KDJ", "RSI", "OBV", "均线"):
                if indicator not in sentence:
                    continue
                actual = str(row["states"].get(indicator) or "")
                state = next(
                    (
                        s
                        for s in (
                            "零轴上多头",
                            "零轴下空头",
                            "多头排列",
                            "空头排列",
                            "金叉",
                            "死叉",
                            "超买",
                            "超卖",
                        )
                        if s in sentence
                    ),
                    None,
                )
                if not state:
                    continue
                matched = True
                # Only unambiguous single-entity controlled declaratives are asserted.
                names = [
                    v.get("name")
                    for v in bundle.get("lexicon", {}).values()
                    if v.get("name") and v["name"] in sentence
                ]
                if (
                    is_cond
                    or (len(set(names)) > 1 and not re.search(r"均现|均为|均出现", sentence))
                    or any(x in sentence for x in ("KDJ", "RSI", "OBV"))
                    and indicator == "MACD"
                ):
                    (conditional if is_cond else unverified).append(
                        {
                            "text": sentence,
                            "verification": "CONDITIONAL" if is_cond else "UNVERIFIED_CLAIM",
                        }
                    )
                elif not actual or actual in ("None", "nan", "数据不足"):
                    unverified.append(
                        {
                            "text": sentence,
                            "verification": "UNVERIFIED_CLAIM",
                            "reason": "MISSING_INDICATOR_STATE",
                        }
                    )
                elif state not in actual:
                    errors.append(f"STATE_CONFLICT:{code}:{indicator}:{state}!={actual}")
                else:
                    bindings.append(
                        {
                            "subject_ids": [code],
                            "metric_id": indicator,
                            "state": state,
                            "verification": "VERIFIED",
                            "text": sentence,
                        }
                    )
        if (
            not is_cond
            and bundle.get("current_scenario") in ("无新观测", "待核")
            and re.search(r"暂处\s*P2|确认触发\s*P2|已处平稳|当前.*平稳情景", sentence)
        ):
            errors.append("SCENARIO_UNSUPPORTED")
        quality = bundle.get("evidence_quality") or {}
        if not is_cond and quality.get("claim.capital.etf_flow") in ("UNAVAILABLE", "PENDING"):
            if re.search(r"ETF.*(净申购|净赎回|资金净流入|资金净流出)", sentence, re.I):
                errors.append("UNAVAILABLE_ETF_DIRECTION")
        if not matched and "{{fact:" not in sentence:
            unverified.append({"text": sentence, "verification": "UNVERIFIED_CLAIM"})
    if predictions is not None:
        for scope, g in bundle.get("candidate_groups", {}).items():
            if scope == "THEME_TRACK":
                continue
            codes = sorted(
                str(x.get("ts_code") or x.get("code"))
                for x in (predictions.get("candidates") or {}).get(scope, [])
            )
            if codes != g["ts_codes"]:
                errors.append("CANDIDATE_SET_CONFLICT:" + scope)
    right = [bundle["candidate_groups"].get(k, {}) for k in ("R1", "R2", "R3", "R4")]
    if not any(g.get("n_total") for g in right) and re.search(r"正式入选|建议买入|买入条件", note):
        errors.append("EMPTY_FORMAL_POOL_ACTION")
    return {
        "passed": not errors,
        "ok": not errors,
        "errors": errors,
        "bindings": bindings,
        "unverified": unverified,
        "conditional": conditional,
        "resolver_version": "v1.2",
    }


def resolve_facts(note, bundle):
    def repl(m):
        key = m.group(1)
        if key not in bundle["facts"]:
            raise ValueError("UNKNOWN_FACT:" + key)
        v = bundle["facts"][key]["value"]
        return str(v) if v is not None else "待核"

    return re.sub(r"\{\{fact:([^}]+)\}\}", repl, note)


def fixed_fact_markdown(bundle, agg=None):
    labels = {
        "scenario.current.state": "当前盘前情景",
        "verification.previous_date": "昨日核验锚定日",
        "verification.status": "昨日核验可用性",
        "sentiment.limit_up_count": "涨停家数",
        "sentiment.burst_rate": "炸板率",
        "sentiment.max_streak": "空间板高度",
        "sentiment.premium_mean": "昨日涨停溢价（%）",
        "coverage.n_expected": "应到股票数",
        "coverage.n_observed": "已采集股票数",
        "coverage.n_missing": "缺行股票数",
        "coverage.up_ratio_valid": "已交易样本上涨占比",
        "coverage.available": "当日覆盖可用性",
        "claim.market.breadth.quality": "当日广度证据",
        "claim.capital.etf_flow.quality": "ETF申赎方向证据",
        "claim.overseas.pre_open_scenario.quality": "盘前情景证据",
        "claim.macro.turning_point.quality": "宏观当期拐点证据",
        "claim.candidates.chan.quality": "缠论信号证据",
    }
    rows = []
    sections = [
        ("昨日核验", ("verification.",)),
        ("正式候选与跟踪池", ("pool.",)),
        ("盘前情景", ("scenario.",)),
        ("情绪读数", ("sentiment.",)),
        ("数据质量", ("coverage.", "claim.")),
    ]
    for title, prefixes in sections:
        rows.extend(["## " + title + "（冻结事实）", "", "| 项目 | 数值/状态 |", "|---|---|"])
        for key, fact in bundle["facts"].items():
            if not key.startswith(prefixes):
                continue
            if key.startswith("pool."):
                label = key.split(".")[1] + " 池人数"
            else:
                label = labels.get(key)
                if label is None:
                    continue
            value = fact["value"] if fact["value"] is not None else "待核"
            if isinstance(value, float) and key in (
                "sentiment.burst_rate",
                "coverage.up_ratio_valid",
            ):
                value = f"{value:.1%}"
            rows.append(f"| {label} | {value} {fact.get('state','')} |")
        rows.append("")
    return "\n".join(rows)
