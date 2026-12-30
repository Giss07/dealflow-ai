"""
Original vs current list price and price drops (listing_history.summarize),
from the Zillow priceHistory search_distressed already fetches.

Run: python test_listing_history.py
"""

import os
import sys

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


import listing_history as lh   # noqa: E402


def ev(date, event, price, rate=0):
    return {"date": date, "event": event, "price": price, "priceChangeRate": rate}


print("\n=== Price drops ===")
# 1074 E Cole Ave, Fresno (real history, 12/30/2026)
cole = {"priceHistory": [ev("2021-06-17", "Sold", 640000), ev("2022-08-09", "Listing removed", None),
                         ev("2026-07-21", "Listed for sale", 749000, .17), ev("2026-08-17", "Price change", 730000, -.025),
                         ev("2026-09-09", "Price change", 715000, -.02), ev("2026-10-02", "Price change", 699000, -.022),
                         ev("2026-10-19", "Pending sale", 699000), ev("2026-11-23", "Listed for sale", 699000)]}
s = lh.summarize(cole, 699000)
check("Cole Ave: listed 7/21 at $749,000, now $699,000, 3 drops, $50,000 (6.7%)",
      s["original_price"] == 749000 and s["current_price"] == 699000 and s["listed_date"] == "2026-07-21"
      and s["drops"] == 3 and s["drop_amount"] == 50000 and round(s["drop_pct"] * 100, 1) == 6.7, s)
check("a relist after a fallen-through pending is the same listing", s["listed_date"] == "2026-07-21")
check("an earlier sale isn't part of it", all(c["date"] >= "2026-07-21" for c in s["changes"]))

# 26501 Mainsail Ln, Helendale: no "Price change" rows, but listed at $329,000, now $269,900
mainsail = {"priceHistory": [ev("2020-01-13", "Listed for sale", 265000), ev("2020-02-20", "Price change", 260000, -.019),
                             ev("2020-07-29", "Sold", 260000), ev("2023-03-08", "Sold", 287851),
                             ev("2025-06-23", "Listed for sale", 329000)]}
s = lh.summarize(mainsail, 269900)
check("Zillow left the cuts out → still 1 drop, $59,100 (18.0%)",
      s["drops"] == 1 and s["drop_amount"] == 59100 and round(s["drop_pct"] * 100, 1) == 18.0
      and s["original_price"] == 329000, s)

s = lh.summarize({"priceHistory": [ev("2026-11-01", "Listed for sale", 500000)]}, 500000)
check("no change → 0 drops", s["drops"] == 0 and s["drop_amount"] == 0)
s = lh.summarize({"priceHistory": [ev("2026-11-01", "Listed for sale", 500000), ev("2026-11-20", "Price change", 520000, .04)]}, 520000)
check("a price increase isn't a drop", s["drops"] == 0 and s["drop_amount"] == 0, s)
s = lh.summarize({"priceHistory": [ev("2025-01-10", "Listed for sale", 600000), ev("2025-02-10", "Price change", 580000, -.03),
                                   ev("2025-03-01", "Listing removed", None), ev("2026-11-01", "Listed for sale", 550000)]}, 550000)
check("taken down 20 months, then relisted → a new listing (no old drops)",
      s["listed_date"] == "2026-11-01" and s["drops"] == 0, s)
s = lh.summarize({"priceHistory": [ev("2026-09-01", "Listed for sale", 600000), ev("2026-09-20", "Listing removed", None),
                                   ev("2026-10-05", "Listed for sale", 575000)]}, 575000)
check("taken down 2 weeks, relisted lower → the same listing, counted as a drop",
      s["listed_date"] == "2026-09-01" and s["drop_amount"] == 25000 and s["drops"] == 1, s)
check("no history → None", lh.summarize({}, 100000) is None and lh.summarize(None, 1) is None)

print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
sys.exit(1 if FAILS else 0)
