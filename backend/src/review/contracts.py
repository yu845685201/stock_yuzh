"""Stable facts and four-state candidate contracts."""

from .input_evidence import content_hash, encode


def data(result):
    if result is None:
        return {}
    return (result.get("data") if hasattr(result, "get") else getattr(result, "data", None)) or {}


def candidate_groups(agg):
    pub = agg.get("candidate_publication") or {}
    result = {}
    for scope in ("R1", "R2", "R3", "R4", "CHAN", "THEME_TRACK"):
        p = (
            (pub.get("pools") or {}).get(scope, {})
            if scope.startswith("R")
            else pub.get("chan" if scope == "CHAN" else "theme_watch", {})
        )
        if isinstance(p, list):
            p = {"published": p}
        items = p.get("published") or []
        status = p.get("publication_status") or ("PUBLISHED" if items else "VALID_EMPTY")
        if scope == "CHAN":
            chan = agg.get("chan") or {}
            if chan.get("available") is False:
                status = "UNAVAILABLE"
            parity = data(chan).get("parity") or {}
            if parity.get("status") == "MISMATCH":
                status = "WITHHELD"
        if scope.startswith("R") and (
            pub.get("veto_locked") or (pub.get("adx_gate") or {}).get("stale")
        ):
            status = "WITHHELD"
        codes = (
            sorted(str(x.get("ts_code") or x.get("code")) for x in items)
            if status in ("PUBLISHED", "VALID_EMPTY")
            else []
        )
        if len(codes) != len(set(codes)):
            raise ValueError("Duplicate candidate identity: " + scope)
        result[scope] = {
            "scope": scope,
            "publication_status": status,
            "ts_codes": codes,
            "n_total": len(codes) if status in ("PUBLISHED", "VALID_EMPTY") else None,
            "member_hash": content_hash(codes),
            "raw_hit_count": p.get("n_raw", len(items)),
            "eligible_count": p.get("n_eligible", len(items)),
            "withheld_reasons": p.get("close_reason"),
        }
    return result


def build_fact_bundle(agg):
    facts = {}

    def add(key, value, **meta):
        facts[key] = {"fact_id": key, "value": value, "anchor_date": agg["as_of"], **meta}

    for name, g in candidate_groups(agg).items():
        add(
            "pool." + name + ".count",
            g["n_total"],
            state=g["publication_status"],
            scope=name,
            unit="stock",
            member_hash=g["member_hash"],
        )
    sent = data(agg.get("sentiment"))
    for key in ("limit_up_count", "burst_rate", "max_streak", "premium_mean"):
        add("sentiment." + key, sent.get(key))
    for key, value in (agg.get("coverage") or {}).items():
        if isinstance(value, (str, int, float, bool)) or value is None:
            add("coverage." + key, value)
    scenario = data(agg.get("verification")).get("scenario") or {}
    state = scenario.get("triggered") or (
        "无新观测" if scenario.get("completeness") == "无新观测" else "待核"
    )
    add("scenario.current.state", state)
    verification = data(agg.get("verification"))
    add("verification.previous_date", verification.get("prev_date") or agg.get("prev_date"))
    add(
        "verification.status",
        "AVAILABLE" if (agg.get("verification") or {}).get("available") else "UNAVAILABLE",
    )
    for claim, status in (agg.get("evidence_quality") or {}).items():
        add(claim + ".quality", status)
    lex = {}
    for row in data(agg.get("indicators")).get("stock_states", []):
        code = str(row.get("ts_code") or row.get("code"))
        lex[code] = {
            "name": row.get("股票名称") or row.get("name"),
            "states": {
                k: row.get(v)
                for k, v in {
                    "MACD": "MACD状态",
                    "KDJ": "KDJ状态",
                    "RSI": "RSI状态",
                    "OBV": "OBV趋势",
                    "均线": "均线排列",
                }.items()
            },
        }
    return {
        "schema_version": "review-facts-v1.2",
        "anchor_date": agg["as_of"],
        "facts": facts,
        "evidence_quality": agg.get("evidence_quality") or {},
        "candidate_groups": candidate_groups(agg),
        "lexicon": lex,
        "current_scenario": state,
    }
