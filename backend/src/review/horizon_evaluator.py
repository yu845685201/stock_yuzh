"""Mature frozen samples, one evaluation price coordinate, immutable results."""

import math
import statistics
from .execution_review import execution_status


def _number(v):
    return v is not None and math.isfinite(float(v)) and float(v) > 0


def evaluate_horizons(
    cohorts, bars, sessions, through, result_snapshot_id, horizons=(1, 5, 20, 60)
):
    days = sorted(set(sessions))
    index = {(r["ts_code"], str(r["trade_date"])): r for r in bars}
    results = []
    for name, cohort in cohorts.items():
        anchor = cohort["anchor_date"]
        codes = cohort.get("ts_codes") or []
        if anchor not in days:
            raise ValueError("Anchor missing from trading calendar")
        at = days.index(anchor)
        for h in horizons:
            end = days[at + h] if at + h < len(days) else None
            entry = days[at + 1] if at + 1 < len(days) else None
            samples = []
            for code in codes:
                s = {
                    "ts_code": code,
                    "execution_status": "NOT_MATURED",
                    "signal_cc": None,
                    "observation_oc": None,
                    "overnight_co": None,
                    "mae_oc": None,
                    "mfe_oc": None,
                    "invalidation_touch": None,
                }
                if end is None or end > through:
                    samples.append(s)
                    continue
                base = index.get((code, anchor))
                finish = index.get((code, end))
                opening = index.get((code, entry))
                s["execution_status"] = "INSUFFICIENT_EXECUTION_DATA"
                s["reason"] = "MISSING_PRICE"
                # close/open/high/low are read together at evaluation, already in one adjusted coordinate.
                if base and finish and _number(base.get("close")) and _number(finish.get("close")):
                    s["signal_cc"] = 100 * (float(finish["close"]) / float(base["close"]) - 1)
                if opening and _number(opening.get("open")) and base and _number(base.get("close")):
                    s["overnight_co"] = 100 * (float(opening["open"]) / float(base["close"]) - 1)
                stop = (cohort.get("invalidation_raw") or {}).get(code)
                base_factor = (base or {}).get("adj_factor")
                entry_factor = (opening or {}).get("adj_factor")
                entry_stop = (
                    float(stop) * float(base_factor) / float(entry_factor)
                    if stop is not None and _number(base_factor) and _number(entry_factor)
                    else None
                )
                if stop is not None and entry_stop is None:
                    s["reason"] = "MISSING_INVALIDATION_COORDINATE"
                else:
                    s["execution_status"], s["reason"] = execution_status(opening, entry_stop)
                if (
                    s["execution_status"] == "OBSERVABLE"
                    and finish
                    and _number(finish.get("close"))
                ):
                    op = float(opening["open"])
                    s["observation_oc"] = 100 * (float(finish["close"]) / op - 1)
                    window = [index.get((code, d)) for d in days[at + 1 : at + h + 1]]
                    if all(r and _number(r.get("low")) and _number(r.get("high")) for r in window):
                        s["mae_oc"] = 100 * (min(float(r["low"]) for r in window) / op - 1)
                        s["mfe_oc"] = 100 * (max(float(r["high"]) for r in window) / op - 1)
                    if (
                        stop is not None
                        and _number(base_factor)
                        and all(
                            r and _number(r.get("raw_low")) and _number(r.get("adj_factor"))
                            for r in window
                        )
                    ):
                        s["invalidation_touch"] = any(
                            float(r["raw_low"])
                            <= float(stop) * float(base_factor) / float(r["adj_factor"])
                            for r in window
                        )
                samples.append(s)
            counts = {
                state: sum(s["execution_status"] == state for s in samples)
                for state in (
                    "OBSERVABLE",
                    "NOT_TRADABLE",
                    "INSUFFICIENT_EXECUTION_DATA",
                    "NOT_MATURED",
                )
            }
            assert sum(counts.values()) == len(codes)
            vals = [s["signal_cc"] for s in samples if s["signal_cc"] is not None]
            results.append(
                {
                    "cohort": name,
                    "horizon": f"{h}d",
                    "anchor_date": anchor,
                    "evaluation_date": end,
                    "result_snapshot_id": result_snapshot_id,
                    "n_total": len(codes),
                    "counts": counts,
                    "samples": samples,
                    "signal_cc_median": statistics.median(vals) if vals else None,
                    "n_signal_sessions": 1 if codes else 0,
                    "n_stock_obs": len(codes),
                    "metric_version": "review-v1.2",
                }
            )
    return results
