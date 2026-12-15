"""
Wholesaler Deals (wholesaler_deals.py, wholesale_page.py): save → analysis →
my numbers vs theirs and the tag, statuses, the wholesaler list, the sheet row
(comps in their own columns), and that the agent's tracker is never touched.

Run: python test_wholesale.py   (no network: the analysis and both sheets are stubbed)
"""

import json
import os
import sys
import tempfile
import time
import types

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'wholesale.db')}"
os.environ["DASHBOARD_PASSWORD"] = ""
os.environ["WHOLESALER_DEALS_SHEET_ID"] = "TEST-SHEET"

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


def listing(address, mao=461400, arv=648000, rehab=54000):
    return {"address": address, "price": 600000, "beds": 4, "baths": 2, "sqft": 1800, "home_status": "FOR_SALE",
            "for_sale": True, "analysis": {
                "arv": arv, "mao": mao, "profit_at_mao": 65000, "confidence": "OK", "comp_flags": [],
                "rehab": {"tier": "light", "amount": rehab}, "home_type": "SINGLE_FAMILY",
                "arv_explain": "Median $645,000 (1648 N Althea Ave) + size adj …", "zillow_url": "https://z/fillmore",
                "arv_calc": {"median_comp": "1648 N Althea Ave, Rialto, CA 92376"},
                "comps": [{"address": a, "sold_price": p, "sqft": 1700, "distance_mi": d, "url": f"https://z/{n}"}
                          for n, (a, p, d) in enumerate([("1648 N Althea Ave, Rialto, CA 92376", 645000, 0.25),
                                                         ("19449 Lurelane St, Rialto, CA 92376", 635000, 0.38),
                                                         ("1730 N Vista Ave, Rialto, CA 92376", 648000, 0.47)])],
                "excluded_comps": []}}


LOOKUP = {}


def fake_analyze(query):
    hit = LOOKUP.get(query)
    if not hit:
        return json.dumps({"status": "not_found", "error": f"Zillow has no property at “{query}”"})
    return json.dumps({"status": "ok", "zip": "92376", "listing": hit})


sys.modules["mcp_server"] = types.SimpleNamespace(analyze_address=fake_analyze, search_distressed=lambda z: "{}")
import tracker_sheet                                # noqa: E402
TRACKER_CALLS = []
tracker_sheet.find_property = lambda *a, **k: TRACKER_CALLS.append(("find", a)) or None
tracker_sheet.add_property = lambda *a, **k: TRACKER_CALLS.append(("add", a))
import wholesaler_deals as wd                       # noqa: E402


class FakeSheet:
    """The Wholesaler Deals sheet: Deals rows by row number, Wholesalers rows."""
    def __init__(self):
        self.deals = {1: wd.DEAL_HEADER}
        self.people = []

    def get(self, url, params=None):
        if "Deals!A1:A" in url:
            col = [self.deals[r][0] if r in self.deals else "" for r in range(1, max(self.deals) + 1)]
            return Resp({"values": [col]})
        return Resp({})

    def put(self, url, params=None, json=None):
        if "/values/Deals!A" in url:
            self.deals[int(url.rsplit("A", 1)[1])] = json["values"][0]
        elif "/values/Wholesalers!A2" in url:
            self.people = json["values"]
        elif "/values/Wholesalers!A1" in url:
            self.people_header = json["values"][0]
        return Resp({})

    def post(self, url, json=None):
        if "Wholesalers!A2:H:clear" in url:
            self.people = []
        return Resp({})


class Resp:
    def __init__(self, data):
        self.status_code, self._d, self.text = 200, data, ""

    def json(self):
        return self._d


SHEET = FakeSheet()
wd._session = lambda: (SHEET, "https://sheets/TEST")
import app as webapp                                # noqa: E402
client = webapp.app.test_client()


def save(**kw):
    body = {"name": "Tony Flips", "company": "Flip Kings LLC", "phone": "(909) 555-0101", "email": "tony@flipkings.com",
            "source": "Facebook group", "received": "2026-12-15", "address": "1485 N Fillmore Ave, Rialto, CA 92376",
            "asking": 450000, "their_arv": 700000, "their_rehab": 35000, "deadline": "2026-12-18",
            "photos_url": "https://photos.example/fillmore", "notes": "Seller wants a quick close."}
    body.update(kw)
    r = client.post("/api/wholesale/deals", json=body)
    if r.status_code != 200:
        return r, None
    end = time.time() + 10
    while time.time() < end:
        d = next(x for x in client.get("/api/wholesale/deals").get_json()["deals"] if x["id"] == r.get_json()["id"])
        if d["analysis"] != "running" and (d["tag"] or d["error"]):
            return r, d
        time.sleep(0.05)
    return r, d


def test_tags():
    print("\n=== Tags ===")
    check("asking at my max → GOOD DEAL", wd.tag_for(461400, 461400) == "GOOD DEAL")
    check("asking below my max → GOOD DEAL", wd.tag_for(400000, 461400) == "GOOD DEAL")
    check("10% over → NEGOTIATE", wd.tag_for(round(461400 * 1.10), 461400) == "NEGOTIATE")
    check("more than 10% over → PASS", wd.tag_for(round(461400 * 1.10) + 100, 461400) == "PASS")
    check("no max offer → CAN'T PRICE", wd.tag_for(400000, None) == "CAN'T PRICE")


def test_page_and_flow():
    print("\n=== Page, save, analysis ===")
    r = client.get("/wholesaler-deals")
    check("page renders with the form and statuses",
          r.status_code == 200 and b"Wholesaler Deals" in r.data and b"Save &amp; analyze" in r.data and b"Under contract" in r.data)
    check("dashboard tab", b'href="/wholesaler-deals"' in client.get("/").data)
    check("no address → 400", client.post("/api/wholesale/deals", json={"asking": 1, "name": "x"}).status_code == 400)
    check("no asking price → 400", client.post("/api/wholesale/deals", json={"address": "1 Main St, X, CA", "name": "x"}).status_code == 400)
    check("bad photos link → 400", client.post("/api/wholesale/deals", json={
        "address": "1 Main St, X, CA 90001", "asking": 1, "name": "x", "photos_url": "photos"}).status_code == 400)

    LOOKUP["1485 N Fillmore Ave, Rialto, CA 92376"] = listing("1485 N Fillmore Ave, Rialto, CA 92376")
    r, d = save()
    check("saved; analysis ran", r.status_code == 200 and d["analysis"] == "completed", d and d.get("analysis"))
    check("my ARV vs theirs", d["my_arv"] == 648000 and d["their_arv"] == 700000 and d["arv_diff"] == 52000, d)
    check("my max offer vs asking: $11,400 under (2.5%) → GOOD DEAL",
          d["my_mao"] == 461400 and d["gap"] == -11400 and abs(d["gap_pct"] + 11400 / 461400) < 1e-9 and d["tag"] == "GOOD DEAL", d)
    check("status starts at New", d["status"] == "New")
    check("comps kept, anchor first", [c["address"].split(",")[0] for c in d["comps"]] ==
          ["1648 N Althea Ave", "19449 Lurelane St", "1730 N Vista Ave"], d["comps"])

    row = SHEET.deals.get(2)
    h = {k: i for i, k in enumerate(wd.DEAL_HEADER)}
    check("sheet: one row, Deal # first", row and row[0] == d["id"] and len(SHEET.deals) == 2, row)
    check("sheet: their numbers and mine, gap and tag", row[h["Asking Price"]] == 450000 and row[h["My ARV"]] == 648000
          and row[h["ARV Difference"]] == 52000 and row[h["My Max Offer"]] == 461400 and row[h["Gap $"]] == -11400
          and row[h["Gap %"]] == "-2.5%" and row[h["Tag"]] == "GOOD DEAL", row)
    check("sheet: comps in their own columns, linked, with sold prices",
          row[h["Comp 1"]] == '=HYPERLINK("https://z/0", "1648 N Althea Ave")' and row[h["Comp 1 Sold"]] == 645000
          and row[h["Comp 3"]].endswith('"1730 N Vista Ave")') and row[h["Comp 3 Sold"]] == 648000, row[h["Comp 1"]:h["Comp 3 Sold"] + 1])
    check("sheet: wholesaler details, photos link", row[h["Wholesaler"]] == "Tony Flips" and row[h["Source"]] == "Facebook group"
          and row[h["Photos"]].startswith('=HYPERLINK("https://photos.example'), row[:8])

    r = client.post(f"/api/wholesale/deals/{d['id']}/status", json={"status": "Offer made"})
    check("status change saved and in the sheet", r.status_code == 200 and SHEET.deals[2][h["Status"]] == "Offer made"
          and len(SHEET.deals) == 2)
    check("unknown status → 400", client.post(f"/api/wholesale/deals/{d['id']}/status", json={"status": "Maybe"}).status_code == 400)

    LOOKUP["9 Pricey Rd, Rialto, CA 92376"] = listing("9 Pricey Rd, Rialto, CA 92376")
    _, d2 = save(address="9 Pricey Rd, Rialto, CA 92376", asking=540000, name="tony flips", email="", phone="909.555.0101",
                 source="SubTo student")
    check("over 10% → PASS", d2["tag"] == "PASS" and round(d2["gap_pct"] * 100, 1) == 17.0, d2["gap_pct"])
    LOOKUP["7 Close St, Rialto, CA 92376"] = listing("7 Close St, Rialto, CA 92376")
    _, d3 = save(address="7 Close St, Rialto, CA 92376", asking=490000, name="Dana Deals", company="", phone="", email="dana@deals.com")
    check("up to 10% over → NEGOTIATE", d3["tag"] == "NEGOTIATE")
    _, d4 = save(address="1 Nowhere Rd, Nowhere, CA 90000", name="Dana Deals", email="DANA@deals.com")
    check("address not found → shown as failed, no tag", d4["error"] and d4["tag"] is None, d4)

    people = client.get("/api/wholesale/deals").get_json()["wholesalers"]
    tony = next(p for p in people if p["name"] == "Tony Flips")
    dana = next(p for p in people if p["name"] == "Dana Deals")
    check("same wholesaler matched by phone / email (any formatting): 2 people, not 4", len(people) == 2, people)
    check("Tony: 2 deals, 1 good", tony["deals"] == 2 and tony["good"] == 1, tony)
    check("Dana: 2 deals, 0 good", dana["deals"] == 2 and dana["good"] == 0, dana)
    check("SubTo student is an option, right after Facebook group",
          wd.SOURCES[:2] == ["Facebook group", "SubTo student"] and b"<option>SubTo student</option>" in client.get("/wholesaler-deals").data)
    check("…saved on the deal and in the sheet's Source column",
          d2["source"] == "SubTo student" and SHEET.deals[3][wd.DEAL_HEADER.index("Source")] == "SubTo student", SHEET.deals.get(3))
    check("Wholesalers list: where Tony's deals came from", tony["sources"] == "Facebook group 1 · SubTo student 1", tony["sources"])
    check("Wholesalers tab: Came From column and header",
          any(r[0] == "Tony Flips" and r[7] == "Facebook group 1 · SubTo student 1" for r in SHEET.people)
          and SHEET.people_header[-1] == "Came From", SHEET.people)
    check("Wholesalers tab mirrors the list", sorted(r[0] for r in SHEET.people) == ["Dana Deals", "Tony Flips"]
          and any(r[0] == "Tony Flips" and r[4] == 2 and r[5] == 1 for r in SHEET.people), SHEET.people)
    check("the agent's offer tracker was never read or written", TRACKER_CALLS == [], TRACKER_CALLS)


if __name__ == "__main__":
    test_tags()
    test_page_and_flow()
    print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
    sys.stdout.flush()
    os._exit(1 if FAILS else 0)
