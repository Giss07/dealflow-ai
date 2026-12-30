"""
Price drops for a for-sale listing, from the Zillow detail's priceHistory that
search_distressed already fetches for every listing (no extra API calls).

Only the current time on the market counts: history before the last sale, or
before a listing that was taken down for more than STALE_GAP_DAYS, belongs to
an earlier listing. A relist after a fallen-through pending sale is the same
listing.
"""

from datetime import datetime

STALE_GAP_DAYS = 180
LISTED = ("listed for sale", "listed")
ENDS = ("sold",)


def _day(s):
    try:
        return datetime.strptime(str(s)[:10], "%Y-%m-%d")
    except ValueError:
        return None


def summarize(detail, current_price=None):
    """{'original_price', 'current_price', 'listed_date', 'drops', 'drop_amount',
    'drop_pct', 'changes': [{date, price}]} or None when the history is missing."""
    hist = (detail or {}).get("priceHistory") or []
    events = sorted((e for e in hist if _day(e.get("date"))), key=lambda e: e["date"])
    if not events:
        return None
    # where the current listing began: the first "Listed for sale" after the last
    # sale, or after a long gap since a removed listing
    start = None
    for i, e in enumerate(events):
        ev = str(e.get("event") or "").lower()
        if ev.startswith(ENDS):
            start = None
            continue
        if ev in LISTED:
            if start is None:
                start = i
            else:
                prev_removed = next((p for p in reversed(events[start:i])
                                     if str(p.get("event") or "").lower() == "listing removed"), None)
                if prev_removed and (_day(e["date"]) - _day(prev_removed["date"])).days > STALE_GAP_DAYS:
                    start = i
    if start is None:
        return None
    run = events[start:]
    original = run[0].get("price")
    current = current_price or next((e.get("price") for e in reversed(run) if e.get("price")), None)
    changes = [{"date": e["date"], "price": e.get("price")} for e in run
               if str(e.get("event") or "").lower() == "price change" and (e.get("priceChangeRate") or 0) < 0
               and e.get("price")]
    if not original or not current:
        return None
    drop = max(0, original - current)
    # Zillow sometimes leaves the cuts out of the history (26501 Mainsail Ln: listed at
    # $329,000, now $269,900, no "Price change" rows) — that still counts as one drop.
    drops = len(changes) or (1 if drop > 0 else 0)
    return {"original_price": original, "current_price": current, "listed_date": run[0]["date"],
            "drops": drops, "drop_amount": drop, "drop_pct": (drop / original) if original else 0.0,
            "changes": changes}
