"""
Analyze Address page: one property (listed or off-market) through the
Distressed Deals card — start / poll, asking price, off-market, Add to
Tracker from an analysis, and Zillow-link parsing.

Run: python test_analyze_page.py   (no network: the lookup and the sheet are stubbed)
"""

import json
import os
import sys
import tempfile
import threading
import time
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
_TMP_DB = os.path.join(tempfile.mkdtemp(), "analyze.db")
os.environ["DATABASE_URL"] = f"sqlite:///{_TMP_DB}"
os.environ["DASHBOARD_PASSWORD"] = ""

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


import mcp_server as real_mcp                   # noqa: E402  (link parsing only; no calls out)


def listing(address, price, for_sale=True, status="FOR_SALE", arv=648_000, rehab=54_000, mao=461_400):
    comps = [("1648 N Althea Ave", 645_000, 1630, 396), ("19449 Lurelane St", 635_000, 1700, 380),
             ("1730 N Vista Ave", 648_000, 1750, 371)]
    return {
        "address": address, "price": price, "beds": 4, "baths": 2, "sqft": 1800, "year": 1981,
        "days": 12 if for_sale else None, "type": "SINGLE_FAMILY", "home_status": status, "for_sale": for_sale,
        "distress_signals": [],
        "analysis": {
            "arv": arv, "mao": mao, "profit_at_mao": 64_000, "confidence": "OK", "comp_flags": [],
            "rehab": {"tier": "light", "per_sqft": 30, "amount": rehab, "reason": "light"},
            "comps_used": 3, "home_type": "SINGLE_FAMILY", "year_built": 1981,
            "arv_explain": "Median $645,000 (1648 N Althea Ave) + size adj $67,300 (170 sqft × $396) = $712,300 → capped at highest comp $648,000",
            "arv_calc": {"median_comp": "1648 N Althea Ave, Rialto, CA 92376"},
            "zillow_url": "https://www.zillow.com/homedetails/x/",
            "comps": [{"address": f"{a}, Rialto, CA 92376", "sold_price": p, "sold_date": "2026-10-01", "sqft": sq,
                       "price_per_sqft": round(p / sq, 1), "distance_mi": 0.2 + k / 10, "remodeled": "UNKNOWN",
                       "in_arv": True, "listed_ppsf": pp, "url": ""} for k, (a, p, sq, pp) in enumerate(comps)],
            "excluded_comps": [],
        },
    }


LOOKUPS = {
    "1485 N Fillmore Ave, Rialto, CA 92376": ("92376", listing("1485 N Fillmore Ave, Rialto, CA 92376", 600_000)),
    "1648 N Althea Ave, Rialto, CA 92376": ("92376", listing("1648 N Althea Ave, Rialto, CA 92376", None, False,
                                                             "RECENTLY_SOLD", rehab=48_900, mao=466_400)),
}
release = threading.Event()
release.set()


def fake_analyze(query):
    release.wait(10)
    hit = LOOKUPS.get(query)
    if not hit:
        return json.dumps({"status": "not_found", "error": f"Zillow has no property at “{query}”"})
    return json.dumps({"status": "ok", "zip": hit[0], "listing": hit[1]})


sys.modules["mcp_server"] = types.SimpleNamespace(analyze_address=fake_analyze, search_distressed=lambda z: "{}")
import tracker_sheet                            # noqa: E402
tracker_sheet.find_property = lambda a, force=False: None
WRITES = []
tracker_sheet.add_property = lambda *a, **k: WRITES.append((a, k)) or {"status": "added", "row": 190, "tab": "T"}
import app as webapp                            # noqa: E402

client = webapp.app.test_client()


def run(query, asking=None):
    r = client.post("/api/analyze", json={"query": query, "asking": asking})
    if r.status_code != 200:
        return r, None
    aid = r.get_json()["id"]
    end = time.time() + 10
    while time.time() < end:
        d = client.get(f"/api/analyze/{aid}").get_json()
        if d["status"] != "running":
            return r, d
        time.sleep(0.05)
    return r, d


def test_page():
    print("\n=== Page, tab and input ===")
    r = client.get("/analyze")
    check("GET /analyze renders the page with the shared card",
          r.status_code == 200 and b"Analyze Address" in r.data and b"function cardHtml" in r.data
          and b"Asking price" in r.data and b"analysis_id" in r.data)
    check("Pass is off on this page", b"const SHOW_PASS = false" in r.data)
    check("dashboard has the tab next to Distressed Deals",
          b'href="/distressed"' in client.get("/").data and b'href="/analyze"' in client.get("/").data)
    check("Distressed Deals links to it", b'href="/analyze"' in client.get("/distressed").data)
    check("no address → 400", client.post("/api/analyze", json={"query": " "}).status_code == 400)
    check("bad asking price → 400",
          client.post("/api/analyze", json={"query": "1 Main St, X, CA 90001", "asking": "abc"}).status_code == 400)


def test_listed_with_asking():
    print("\n=== A listed house, with a wholesaler's asking price ===")
    release.clear()
    r = client.post("/api/analyze", json={"query": "1485 N Fillmore Ave, Rialto, CA 92376", "asking": 480000})
    aid = r.get_json()["id"]
    check("starts and reports running", client.get(f"/api/analyze/{aid}").get_json()["status"] == "running")
    release.set()
    end = time.time() + 10
    while (d := client.get(f"/api/analyze/{aid}").get_json())["status"] == "running" and time.time() < end:
        time.sleep(0.05)
    c = d["card"]
    check("completes with a card", d["status"] == "completed" and c is not None, d.get("error"))
    check("same numbers as Distressed Deals: ARV, rehab, max offer with the $15k fee",
          c["arv"] == 648_000 and c["rehab"] == 54_000 and c["mao"] == 461_400, (c["arv"], c["rehab"], c["mao"]))
    check("asking price on the card", c["asking_price"] == 480_000)
    check("listed: not off-market, list price kept", c["off_market"] is False and c["list_price"] == 600_000)
    check("comps and the default tracker pick are there",
          len(c["comps"]) == 3 and c["tracker_comps"][0].startswith("1648 N Althea Ave"))
    r = client.post(f"/api/analyze/{aid}/asking", json={"asking": 450000})
    check("asking price can be changed without a new lookup",
          r.status_code == 200 and client.get(f"/api/analyze/{aid}").get_json()["card"]["asking_price"] == 450_000)
    client.post(f"/api/analyze/{aid}/asking", json={"asking": None})
    check("…and cleared", client.get(f"/api/analyze/{aid}").get_json()["card"]["asking_price"] is None)

    r = client.post("/api/distressed/tracker", json={"analysis_id": aid, "zip": "92376",
                                                     "address": c["address"], "offer": 455_000, "rehab": 60_000})
    check("Add to Tracker works from an analysis", r.status_code == 200 and r.get_json()["row"] == 190, r.get_json())
    a, _ = WRITES[-1]
    check("it writes the analysis's address, ARV, offer, edited rehab and comps",
          a[0] == c["address"] and a[2] == 648_000 and a[3] == 455_000 and a[4] == 60_000
          and a[5][0][0].startswith("1648 N Althea Ave"), a)
    check("then the card shows Sent to tracker", client.get(f"/api/analyze/{aid}").get_json()["card"]["decision"] == "sent")
    r = client.post("/api/distressed/tracker", json={"analysis_id": aid, "zip": "92335",
                                                     "address": c["address"], "offer": 455_000})
    check("a mismatched ZIP / address → 404, nothing written", r.status_code == 404 and len(WRITES) == 1)


def test_off_market():
    print("\n=== An off-market house ===")
    _, d = run("1648 N Althea Ave, Rialto, CA 92376")
    c = d["card"]
    check("completes", d["status"] == "completed")
    check("off-market: no list price, still a max offer",
          c["off_market"] is True and c["list_price"] is None and c["mao"] == 466_400 and c["home_status"] == "RECENTLY_SOLD")
    check("no list price → no deal tag (nothing to compare to)", c["deal_tag"] is None)
    _, d = run("1648 N Althea Ave, Rialto, CA 92376", asking=430_000)
    check("with an asking price the card compares against it", d["card"]["asking_price"] == 430_000)


def test_not_found_and_recent():
    print("\n=== Not found, recent list ===")
    _, d = run("1 Nowhere Rd, Nowhere, CA 90000")
    check("unknown address → failed with Zillow's answer", d["status"] == "failed" and "no property" in d["error"])
    rec = client.get("/api/analyze/recent").get_json()["analyses"]
    check("recent lists newest first with the max offer",
          rec[0]["status"] == "failed" and any(x["mao"] == 466_400 for x in rec), rec[:2])


def test_link_parsing():
    print("\n=== Zillow links ===")
    f = real_mcp.address_from_query
    check("homedetails link → address + zpid",
          f("https://www.zillow.com/homedetails/1485-N-Fillmore-Ave-Rialto-CA-92376/17348905_zpid/")
          == ("1485 N Fillmore Ave Rialto, CA 92376", "17348905"))
    check("link with a query string", f("zillow.com/homedetails/9098-Alder-Ave-Fontana-CA-92335/123_zpid/?utm=x")[1] == "123")
    check("plain address passes through, spaces tidied",
          f("  1485 N Fillmore Ave,   Rialto, CA 92376 ") == ("1485 N Fillmore Ave, Rialto, CA 92376", None))


if __name__ == "__main__":
    test_page()
    test_listed_with_asking()
    test_off_market()
    test_not_found_and_recent()
    test_link_parsing()
    print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
    sys.stdout.flush()
    os._exit(1 if FAILS else 0)
