"""Events retain provenance. Weak theme matches do not establish causality."""

from datetime import datetime, time, timezone
from zoneinfo import ZoneInfo
from .input_evidence import content_hash


def rank_event_evidence(events, input_cutoff_at):
    cutoff = datetime.fromisoformat(str(input_cutoff_at))
    unique = {}
    for e in events:
        published = e.get("published_at") or e.get("time")
        seen = e.get("first_seen_at")
        if not published or not seen:
            continue
        p = datetime.fromisoformat(str(published))
        s = datetime.fromisoformat(str(seen))
        if not p.tzinfo:
            p = p.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
        if not s.tzinfo:
            s = s.replace(tzinfo=ZoneInfo("Asia/Shanghai"))
        if e.get("time_precision") == "DATE_ONLY":
            p = p.replace(hour=23, minute=59, second=59, microsecond=999999)
        if p > cutoff or s > cutoff:
            continue
        key = content_hash(" ".join(str(e.get("title") or "").split()))
        row = dict(
            e, content_hash=key, source_url=e.get("source_url"), causality="UNVERIFIED_NARRATIVE"
        )
        if key not in unique or str(row["published_at"]) < str(unique[key]["published_at"]):
            unique[key] = row
    return sorted(
        unique.values(),
        key=lambda e: (
            bool(e.get("direct_ts_codes")),
            bool(e.get("matched_themes")),
            e.get("importance", 0),
            str(e.get("published_at")),
            e["content_hash"],
        ),
        reverse=True,
    )


STATIC_TAGS = {"股权激励", "融资融券", "专精特新", "沪股通", "深股通"}
NEGATIVE_TAGS = {"业绩预降", "续亏", "预亏", "业绩下降"}
POSITIVE_TAGS = {"业绩预升", "扭亏", "预增"}


def classify_tag(name):
    if name in STATIC_TAGS:
        return {"kind": "STATIC_ATTRIBUTE", "polarity": "NEUTRAL", "catalyst_eligible": False}
    if name in NEGATIVE_TAGS:
        return {"kind": "PERFORMANCE_STATE", "polarity": "NEGATIVE", "catalyst_eligible": False}
    if name in POSITIVE_TAGS:
        return {"kind": "PERFORMANCE_STATE", "polarity": "POSITIVE", "catalyst_eligible": False}
    return {"kind": "INDUSTRY_THEME", "polarity": "NEUTRAL", "catalyst_eligible": False}
