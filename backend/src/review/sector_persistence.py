"""Frozen deterministic leaders and complete-window relative returns."""

import math
import statistics
from .input_evidence import content_hash


def freeze_sector_leaders(anchor_date, rows, sector_id):
    valid = [r for r in rows if r.get("pct_chg") is not None and math.isfinite(float(r["pct_chg"]))]
    valid.sort(
        key=lambda r: (-float(r["pct_chg"]), -float(r.get("amount") or 0), str(r["ts_code"]))
    )
    n = len(valid)
    k = min(5, max(2, math.ceil(0.2 * n))) if n >= 10 else 0
    codes = [r["ts_code"] for r in valid]
    return {
        "anchor_date": anchor_date,
        "sector_id": sector_id,
        "split_status": "SPLIT" if k else "SMALL_SAMPLE_UNSPLIT",
        "leaders": codes[:k] if k else [],
        "followers": codes[k:] if k else [],
        "member_hash": content_hash(codes),
    }


def relative_persistence(sector_returns, benchmark_returns, sessions):
    rel = {
        d: sector_returns[d] - benchmark_returns[d]
        for d in sessions
        if sector_returns.get(d) is not None and benchmark_returns.get(d) is not None
    }
    out = {"relative_return_1d": rel.get(sessions[-1]) if sessions else None}
    for n in (5, 10):
        days = sessions[-n:]
        vals = [rel[d] for d in days if d in rel]
        out[f"positive_rel_days_{n}"] = sum(x > 0 for x in vals)
        out[f"valid_days_{n}"] = len(vals)
        out[f"expected_days_{n}"] = n
    days = sessions[-5:]
    out["relative_return_5d"] = (
        100
        * (
            math.prod(1 + sector_returns[d] / 100 for d in days)
            - math.prod(1 + benchmark_returns[d] / 100 for d in days)
        )
        if len(days) == 5 and all(d in rel for d in days)
        else None
    )
    streak = 0
    gap = False
    for d in reversed(sessions):
        if d not in rel:
            gap = True
            break
        if rel[d] <= 0:
            break
        streak += 1
    out.update(relative_lead_streak=streak, streak_capped_by_gap=gap)
    return out


def evaluate_sector_followup(cohort, cs_today):
    from .return_metrics import evaluate_cohort, median_precise

    result = {"anchor_date": cohort["anchor_date"], "split_status": cohort["split_status"]}
    if cohort["split_status"] != "SPLIT":
        return result
    for group in ("leaders", "followers"):
        rows = evaluate_cohort(cohort[group], cs_today)
        vals = rows["changes"]
        rows.update(
            median=median_precise(vals),
            positive_ratio=sum(v > 0 for v in vals) / len(vals) if vals else None,
        )
        result[group] = rows
    return result


def flow_persistence(rows, membership_by_session, sessions):
    """Never blend across source calibration boundaries or zero-fill missing days."""
    industry_days = {}
    notes = set()
    for date, code, net, note in rows:
        industry = (membership_by_session.get(str(date)) or {}).get(str(code))
        if industry is None or net is None:
            continue
        notes.add(str(note or "UNKNOWN"))
        key = (industry, str(date))
        industry_days[key] = industry_days.get(key, 0.0) + float(net)
    valid_basis = len(notes) == 1 and all("全市场" in note for note in notes)
    result = {}
    for industry in sorted({i for day in membership_by_session.values() for i in day.values()}):
        values = [industry_days[(industry, d)] for d in sessions if (industry, d) in industry_days]
        complete = (
            len(sessions) == 5 and len(values) == 5 and valid_basis and min(sessions) >= "20260917"
        )
        result[industry] = {
            "flow_inflow_days_5": sum(v > 0 for v in values) if complete else None,
            "flow_valid_days": len(values),
            "flow_calibration_status": (
                "COMPARABLE" if complete else "INCOMPLETE_OR_CALIBRATION_BOUNDARY"
            ),
        }
    return result
