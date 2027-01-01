"""
"+ Add my own comp" (my_comps.py + the comp picker): lookup from the Zillow
source, typed-in sales, saved by property, on Distressed Deals and Analyze
Address cards, in the ARV with the same rule (and the same result in the page
and on the server), pickable / anchorable for Add to Tracker, removed by reset.

Run: python test_my_comps.py   (no network: Zillow, the sheet and the search are stubbed)
"""

import json
import os
import subprocess
import sys
import tempfile
import time
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'mine.db')}"
os.environ["DASHBOARD_PASSWORD"] = ""

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


SUBJECT = "1485 N Fillmore Ave, Rialto, CA 92376"
COMPS = [("1648 N Althea Ave, Rialto, CA 92376", 645000, 1630, 396), ("19449 Lurelane St, Rialto, CA 92376", 635000, 1566, 405),
         ("1730 N Vista Ave, Rialto, CA 92376", 648000, 1748, 371)]


def listing():
    return {"address": SUBJECT, "price": 600000, "days": 12, "beds": 4, "baths": 2, "sqft": 1800, "distress_signals": [],
            "analysis": {"arv": 648000, "mao": 461400, "profit_at_mao": 64000, "confidence": "OK", "comp_flags": [],
                         "rehab": {"tier": "light", "amount": 54000}, "home_type": "SINGLE_FAMILY",
                         "arv_calc": {"median_comp": COMPS[0][0]}, "zillow_url": "https://z/fillmore",
                         "comps": [{"address": a, "sold_price": p, "sold_date": "2026-09-01", "sqft": s, "price_per_sqft": round(p / s, 1),
                                    "distance_mi": 0.3, "remodeled": "UNKNOWN", "in_arv": True, "listed_ppsf": pp, "url": ""}
                                   for a, p, s, pp in COMPS],
                         "excluded_comps": []}}


DETAILS = {
    SUBJECT: {"zpid": 1, "latitude": 34.1265, "longitude": -117.38388},
    "2000 N Sold Ave, Rialto, CA 92376": {"zpid": 2, "streetAddress": "2000 N Sold Ave", "city": "Rialto", "state": "CA",
                                           "zipcode": "92376", "livingArea": 1700, "bedrooms": 4, "latitude": 34.1300,
                                           "longitude": -117.3800, "hdpUrl": "/homedetails/2000-N-Sold-Ave/2_zpid/",
                                           "priceHistory": [{"date": "2026-11-20", "event": "Sold", "price": 700000, "pricePerSquareFoot": 412},
                                                            {"date": "2026-10-01", "event": "Listed for sale", "price": 690000}]},
    "3 Never Sold Ct, Rialto, CA 92376": {"zpid": 3, "streetAddress": "3 Never Sold Ct", "city": "Rialto", "state": "CA",
                                          "zipcode": "92376", "livingArea": 1500, "latitude": 34.13, "longitude": -117.38,
                                          "priceHistory": [{"date": "2026-10-01", "event": "Listed for sale", "price": 500000}]},
}
fake_mcp = types.SimpleNamespace(
    search_distressed=lambda z: json.dumps({"status": "ok", "zip": z, "count": 1, "listings": [listing()]}),
    _call_openweb_ninja_address=lambda a: DETAILS.get(a),
    _detail_cached=lambda a: DETAILS.get(a))
sys.modules["mcp_server"] = fake_mcp
import tracker_sheet                                   # noqa: E402
tracker_sheet.find_property = lambda *a, **k: None
WRITES = []
tracker_sheet.add_property = lambda *a, **k: WRITES.append(a) or {"status": "added", "row": 200, "tab": "T"}
import distressed_page                                 # noqa: E402
distressed_page.SEARCH_ATTEMPTS = 1
import app as webapp                                   # noqa: E402
from flip_analysis import arv_calculation              # noqa: E402

client = webapp.app.test_client()


def search():
    sid = client.post("/api/distressed/search", json={"zips": "92376"}).get_json()["id"]
    end = time.time() + 10
    while time.time() < end:
        d = client.get(f"/api/distressed/search/{sid}").get_json()
        if d["status"] != "running":
            return sid, d["cards"][0]
        time.sleep(0.05)


print("\n=== Look up a comp ===")
r = client.post("/api/comps/lookup", json={"address": "2000 N Sold Ave, Rialto, CA 92376", "subject": SUBJECT}).get_json()
check("found: sold price, date, sqft, $/sqft, Zillow $/sqft, distance, link",
      r["found"] and r["sold_price"] == 700000 and r["sold_date"] == "2026-11-20" and r["sqft"] == 1700
      and r["price_per_sqft"] == 411.8 and r["listed_ppsf"] == 412 and 0.2 < r["distance_mi"] < 0.5
      and r["url"].endswith("2_zpid/"), r)
r = client.post("/api/comps/lookup", json={"address": "3 Never Sold Ct, Rialto, CA 92376", "subject": SUBJECT}).get_json()
check("no sale on Zillow → not found, sqft still filled, type the rest", not r["found"] and r["sqft"] == 1500 and "type" in r["note"], r)
r = client.post("/api/comps/lookup", json={"address": "9 Nowhere, X, CA 90000", "subject": SUBJECT}).get_json()
check("unknown address → not found", not r["found"])

print("\n=== Save, show, ARV ===")
sid, card = search()
check("cards start with no comps of mine", card["my_comps"] == [])
mine = {"address": "2000 N Sold Ave, Rialto, CA 92376", "sold_price": 700000, "sold_date": "2026-11-20", "sqft": 1700,
        "distance_mi": 0.31, "listed_ppsf": 412, "url": "https://www.zillow.com/homedetails/2000-N-Sold-Ave/2_zpid/"}
typed = {"address": "3 Never Sold Ct, Rialto, CA 92376", "sold_price": "660,000", "sold_date": "2026-12-01", "sqft": "1500", "typed": True}
check("missing price → 400", client.post("/api/comps/mine", json={"subject": SUBJECT, "comps": [{"address": "1 A St, X"}]}).status_code == 400)
r = client.post("/api/comps/mine", json={"subject": SUBJECT, "comps": [mine, typed]})
saved = r.get_json()["my_comps"]
check("saved (typed one cleaned: $660,000, 1,500 sqft, no Zillow $/sqft)", r.status_code == 200 and len(saved) == 2
      and saved[1]["sold_price"] == 660000 and saved[1]["sqft"] == 1500 and saved[1]["listed_ppsf"] is None and saved[0]["mine"], saved)
check("a duplicate → 400", client.post("/api/comps/mine", json={"subject": SUBJECT, "comps": [mine, mine]}).status_code == 400)
sid2, card = search()
check("still there in a later search (saved by property)", [c["address"] for c in card["my_comps"]] == [mine["address"], typed["address"]])

pool = card["comps"] + card["my_comps"]
py = arv_calculation(card["sqft"], pool, anchor=card["tracker_comps"][0])
js = subprocess.run(["node", "-e", f"""
const F = require('./dashboard/static/flip_calculator.js');
console.log(JSON.stringify(F.arvFromComps({card['sqft']}, {json.dumps(pool)}, {json.dumps(card['tracker_comps'][0])})));"""],
                    capture_output=True, text=True, cwd=os.path.dirname(os.path.abspath(__file__)))
js = json.loads(js.stdout)
check("ARV with my comps: same rule on the server and in the page", py["arv"] == js["arv"] and py["median_comp"] == js["median_comp"],
      (py["arv"], js["arv"], py["explain"]))
check("…and my $700,000 comp raises the cap above the old highest ($648,000)", py["arv"] > 648000, py["explain"])

print("\n=== Add to Tracker ===")
r = client.post("/api/distressed/tracker", json={"search_id": sid2, "zip": "92376", "address": SUBJECT, "offer": 450000,
                                                 "comps": [mine["address"], COMPS[0][0]]})
a = WRITES[-1]
calc = arv_calculation(1800, [saved[0], card["comps"][0]], anchor=mine["address"])
check("my comp as Anchor: written in O with its link, ARV from the chosen comps",
      r.status_code == 200 and a[5][0] == (mine["address"], mine["url"]) and a[2] == calc["arv"], (a[2], a[5]))
r = client.post("/api/distressed/tracker", json={"search_id": sid2, "zip": "92376", "address": SUBJECT, "offer": 450000,
                                                 "arv": py["arv"]})
check("no picks: the page sends the ARV that includes my comps", r.status_code == 200 and WRITES[-1][2] == py["arv"])

print("\n=== Analyze Address, reset ===")
from database import AddressAnalysis, get_session
db = get_session()
row = AddressAnalysis(query=SUBJECT, status="completed", zip_code="92376", result=json.dumps({**listing(), "home_status": "FOR_SALE", "for_sale": True}))
db.add(row); db.commit(); aid = row.id; db.close()
c = client.get(f"/api/analyze/{aid}").get_json()["card"]
check("Analyze Address card has my comps too", len(c["my_comps"]) == 2)
r = client.delete("/api/comps/mine", query_string={"subject": SUBJECT})
check("reset removes my comps", r.status_code == 200 and client.get(f"/api/analyze/{aid}").get_json()["card"]["my_comps"] == [])
page = client.get("/distressed").get_data(as_text=True)
check("picker has '+ Add my own comp', MY COMP badge and remove", "+ Add my own comp" in page and "MY COMP" in page and "removeMyComp" in page)

print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
sys.stdout.flush()
os._exit(1 if FAILS else 0)
