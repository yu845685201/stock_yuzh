"""Exhaustive required/optional evidence propagation."""


def propagate(required, optional=()):
    if any(x not in ("AVAILABLE", "LIMITED", "PENDING", "NOT_DUE", "NO_NEW_OBS") for x in required):
        return "UNAVAILABLE"
    if any(x in ("PENDING", "NOT_DUE", "NO_NEW_OBS") for x in required):
        return "PENDING"
    if any(x != "AVAILABLE" for x in list(required) + list(optional)):
        return "LIMITED"
    return "AVAILABLE"


def evaluate_evidence_quality(agg):
    from .contracts import data

    ca = data(agg.get("capital_anchors"))
    etf = ca.get("etf") or ca.get("etf_flow") or {}
    as_of = str(agg.get("as_of") or "")
    etf_ok = (
        etf.get("date") == as_of and not etf.get("partial") and etf.get("chg_yi_fen") is not None
    )
    macro = ca.get("macro") or {}
    scenario = data(agg.get("verification")).get("scenario") or {}
    chan = agg.get("chan") or {}
    parity = data(chan).get("parity") or {}
    return {
        "claim.market.breadth": (
            "AVAILABLE" if (agg.get("coverage") or {}).get("available") else "UNAVAILABLE"
        ),
        "claim.capital.etf_flow": "AVAILABLE" if etf_ok else "UNAVAILABLE",
        "claim.overseas.pre_open_scenario": (
            "AVAILABLE" if scenario.get("triggered") in ("P1", "P2", "P3", "分歧") else "PENDING"
        ),
        "claim.macro.turning_point": (
            "AVAILABLE" if macro and not macro.get("any_stale") else "UNAVAILABLE"
        ),
        "claim.candidates.chan": (
            "UNAVAILABLE"
            if not chan.get("available") or parity.get("status") == "MISMATCH"
            else (
                "LIMITED" if not parity or parity.get("status") == "NOT_COMPARABLE" else "AVAILABLE"
            )
        ),
    }
