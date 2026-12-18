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
        self.formats = []

    def get(self, url, params=None):
        if params and params.get("fields") == "sheets.properties(sheetId,title)":
            return Resp({"sheets": [{"properties": {"sheetId": 7, "title": "Deals"}}, {"properties": {"sheetId": 8, "title": "Wholesalers"}}]})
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
        if url.endswith(":batchUpdate"):
            dels = [r["deleteDimension"]["range"] for r in json["requests"] if "deleteDimension" in r]
            if dels:                                      # delete rows (0-based), shifting the rest up
                rows = [self.deals[k] for k in sorted(self.deals)]
                for rg in sorted(dels, key=lambda x: -x["startIndex"]):
                    del rows[rg["startIndex"]:rg["endIndex"]]
                self.deals = {i + 1: r for i, r in enumerate(rows)}
            else:
                self.formats = json["requests"]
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
    from flip_calculator import max_allowable_offer
    mao0, _ = max_allowable_offer(648000, 54000, wholesale_fee=0)
    check("my max offer uses a $0 wholesale fee here (their asking includes their fee)",
          d["my_mao"] == mao0 == 475700 and d["fee"] == 0 and d["numbers"] == "Auto", d["my_mao"])
    check("vs asking: $25,700 under → GOOD DEAL",
          d["gap"] == -25700 and abs(d["gap_pct"] + 25700 / 475700) < 1e-9 and d["tag"] == "GOOD DEAL", d)
    check("status starts at New", d["status"] == "New")
    check("comps kept, anchor first", [c["address"].split(",")[0] for c in d["comps"]] ==
          ["1648 N Althea Ave", "19449 Lurelane St", "1730 N Vista Ave"], d["comps"])

    row = SHEET.deals.get(2)
    h = {k: i for i, k in enumerate(wd.DEAL_HEADER)}
    check("sheet: one row, Deal # first", row and row[0] == d["id"] and len(SHEET.deals) == 2, row)
    check("sheet: their numbers and mine, gap and tag", row[h["Asking Price"]] == 450000 and row[h["My ARV"]] == 648000
          and row[h["ARV Difference"]] == 52000 and row[h["My Max Offer"]] == 475700 and row[h["Gap $"]] == -25700
          and row[h["Gap %"]] == "-5.4%" and row[h["Tag"]] == "GOOD DEAL" and row[h["Numbers"]] == "Auto"
          and row[h["Wholesale Fee"]] == 0, row)
    check("sheet: comps in their own columns, linked, with sold prices",
          row[h["Comp 1"]] == '=HYPERLINK("https://z/0", "1648 N Althea Ave")' and row[h["Comp 1 Sold"]] == 645000
          and row[h["Comp 3"]].endswith('"1730 N Vista Ave")') and row[h["Comp 3 Sold"]] == 648000
          and row[h["Comps From"]] == "Auto", row[h["Comp 1"]:h["Comp 3 Sold"] + 1])
    check("sheet: wholesaler details, photos link", row[h["Wholesaler"]] == "Tony Flips" and row[h["Source"]] == "Facebook group"
          and row[h["Photos"]].startswith('=HYPERLINK("https://photos.example'), row[:8])

    r = client.post(f"/api/wholesale/deals/{d['id']}/status", json={"status": "Offer made"})
    fmt = {r["repeatCell"]["range"]["startColumnIndex"]: r["repeatCell"]["cell"]["userEnteredFormat"]["numberFormat"]
           for r in SHEET.formats if r["repeatCell"]["range"]["endColumnIndex"] - r["repeatCell"]["range"]["startColumnIndex"] == 1}
    check("sheet: money columns get a whole-number format (never a leftover %)",
          fmt.get(h["My Max Offer"], {}).get("pattern") == "#,##0" and fmt.get(h["Gap $"], {}).get("pattern") == "#,##0"
          and h["Gap %"] not in fmt and all(r["repeatCell"]["range"]["sheetId"] == 7 for r in SHEET.formats), fmt)
    check("status change saved and in the sheet", r.status_code == 200 and SHEET.deals[2][h["Status"]] == "Offer made"
          and len(SHEET.deals) == 2)
    check("unknown status → 400", client.post(f"/api/wholesale/deals/{d['id']}/status", json={"status": "Maybe"}).status_code == 400)

    LOOKUP["9 Pricey Rd, Rialto, CA 92376"] = listing("9 Pricey Rd, Rialto, CA 92376")
    _, d2 = save(address="9 Pricey Rd, Rialto, CA 92376", asking=540000, name="tony flips", email="", phone="909.555.0101",
                 source="SubTo student")
    check("over 10% → PASS", d2["tag"] == "PASS" and round(d2["gap_pct"] * 100, 1) == 13.5, d2["gap_pct"])
    LOOKUP["7 Close St, Rialto, CA 92376"] = listing("7 Close St, Rialto, CA 92376")
    _, d3 = save(address="7 Close St, Rialto, CA 92376", asking=490000, name="Dana Deals", company="", phone="", email="dana@deals.com")
    check("up to 10% over → NEGOTIATE", d3["tag"] == "NEGOTIATE")
    _, d4 = save(address="1 Nowhere Rd, Nowhere, CA 90000", name="Dana Deals", email="DANA@deals.com")
    check("address not found → failed, CAN'T PRICE, numbers can be typed in", d4["error"] and d4["tag"] == "CAN'T PRICE", d4)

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


def test_my_own_numbers():
    print("\n=== Working a deal myself ===")
    from flip_calculator import max_allowable_offer
    h = {k: i for i, k in enumerate(wd.DEAL_HEADER)}
    LOOKUP["3018 Goldsmith St, Santa Monica, CA 90405"] = listing("3018 Goldsmith St, Santa Monica, CA 90405", mao=None, arv=None, rehab=30210)
    _, d = save(address="3018 Goldsmith St, Santa Monica, CA 90405", asking=1050000, their_arv=None, their_rehab=None,
                name="Veronica", company="", phone="", email="", source="SubTo student")
    check("analysis can't price it → CAN'T PRICE, Auto", d["tag"] == "CAN'T PRICE" and d["numbers"] == "Auto", (d["tag"], d["numbers"]))
    r = client.post(f"/api/wholesale/deals/{d['id']}/work", json={"arv": 1400000, "rehab": 150000})
    e = r.get_json()
    mao, _ = max_allowable_offer(1400000, 150000, wholesale_fee=0)
    check("my ARV $1.4M + rehab $150k → max offer from the flip calculator, fee $0",
          r.status_code == 200 and e["my_mao"] == mao and e["my_arv"] == 1400000 and e["my_rehab"] == 150000, e["my_mao"])
    want = wd.tag_for(1050000, mao)
    check(f"…tag and gap vs the $1,050,000 asking ({want})", e["tag"] == want and e["gap"] == 1050000 - mao, (e["tag"], e["gap"]))
    check("…marked Manual", e["numbers"] == "Manual")
    r = client.post(f"/api/wholesale/deals/{d['id']}/work", json={"fee": 15000})
    mao15, _ = max_allowable_offer(1400000, 150000, wholesale_fee=15000)
    check("fee $15,000 → max offer recalculated", r.get_json()["my_mao"] == mao15 and r.get_json()["fee"] == 15000)
    comps = [{"address": "2900 Pearl St, Santa Monica, CA 90405", "sold_price": "1,380,000", "sold_date": "2026-10-02",
              "sqft": 1500, "url": "https://www.redfin.com/x"},
             {"address": "3100 Kansas Ave, Santa Monica, CA 90404", "sold_price": 1420000, "sold_date": "2026-09-15",
              "sqft": "1,620", "url": "https://www.zillow.com/y"}]
    r = client.post(f"/api/wholesale/deals/{d['id']}/work", json={"comps": comps, "photos_url": "https://photos.example/gold",
                                                                    "notes": "Called Veronica — seller flexible on close."})
    e = r.get_json()
    check("comps saved (price / sqft cleaned), average sold under my ARV",
          [c["sold_price"] for c in e["my_comps"]] == [1380000, 1420000] and e["my_comps"][1]["sqft"] == 1620
          and e["avg_comp_sold"] == 1400000, e["my_comps"])
    check("photos link and notes saved", e["photos_url"] == "https://photos.example/gold" and e["notes"].startswith("Called Veronica"))
    check("6 comps → 400", client.post(f"/api/wholesale/deals/{d['id']}/work", json={"comps": comps * 3}).status_code == 400)
    check("comp without a price → 400", client.post(f"/api/wholesale/deals/{d['id']}/work",
                                                    json={"comps": [{"address": "1 A St, X"}]}).status_code == 400)
    check("bad photos link → 400", client.post(f"/api/wholesale/deals/{d['id']}/work", json={"photos_url": "photos"}).status_code == 400)
    again = next(x for x in client.get("/api/wholesale/deals").get_json()["deals"] if x["id"] == d["id"])
    check("kept on refresh", again["my_arv"] == 1400000 and again["fee"] == 15000 and len(again["my_comps"]) == 2
          and again["notes"].startswith("Called Veronica"))
    row = next(r for r in SHEET.deals.values() if r[0] == d["id"])
    check("sheet row: Manual, my ARV / rehab / fee / max offer, tag, avg comp",
          row[h["Numbers"]] == "Manual" and row[h["My ARV"]] == 1400000 and row[h["My Rehab"]] == 150000
          and row[h["Wholesale Fee"]] == 15000 and row[h["My Max Offer"]] == mao15 and row[h["Avg Comp Sold"]] == 1400000, row)
    check("sheet row: my comps in their own columns (address linked, sold, date, sqft), photos, notes",
          row[h["Comps From"]] == "Manual" and row[h["Comp 1"]] == '=HYPERLINK("https://www.redfin.com/x", "2900 Pearl St")'
          and row[h["Comp 1 Sold"]] == 1380000 and row[h["Comp 1 Sold Date"]] == "2026-10-02" and row[h["Comp 2 Sqft"]] == 1620
          and row[h["Comp 3"]] == "" and row[h["Photos"]].startswith('=HYPERLINK("https://photos.example/gold"')
          and row[h["Notes"]].startswith("Called Veronica"), row[h["Comps From"]:h["Comp 3"] + 1])
    client.post(f"/api/wholesale/deals/{d['id']}/work", json={"arv": None, "rehab": None, "fee": None})
    back = next(x for x in client.get("/api/wholesale/deals").get_json()["deals"] if x["id"] == d["id"])
    check("clearing my numbers → back to the analysis (CAN'T PRICE, Auto, fee $0)",
          back["tag"] == "CAN'T PRICE" and back["numbers"] == "Auto" and back["fee"] == 0, (back["tag"], back["numbers"]))

    r = client.post("/api/wholesale/deals", json={"name": "Manny", "address": "77 Manual Way, Fresno, CA 93702",
                                                 "asking": 200000, "mode": "manual"})
    mid = r.get_json()["id"]
    m = next(x for x in client.get("/api/wholesale/deals").get_json()["deals"] if x["id"] == mid)
    check("'I'll enter my own numbers': no analysis, Manual, no tag until numbers",
          r.get_json()["analysis_id"] is None and m["numbers"] == "Manual" and m["tag"] is None and m["analysis"] is None, m)
    e = client.post(f"/api/wholesale/deals/{mid}/work", json={"arv": 300000, "rehab": 40000}).get_json()
    check("…then my numbers give a max offer and a tag", e["my_mao"] and e["tag"] in ("GOOD DEAL", "NEGOTIATE", "PASS"), e["tag"])


def test_watch():
    print("\n=== Watch listing ===")
    import agent_followup
    import wholesale_watch as ww
    h = {k: i for i, k in enumerate(wd.DEAL_HEADER)}
    S = lambda hs, ct=None: {"found": True, "home_status": hs, "contingent_type": ct}
    check("status words", [ww.state_of(x) for x in (S("FOR_SALE"), S("FOR_SALE", "CONTINGENT"), S("FOR_SALE", "UNDER_CONTRACT"),
                                                   S("PENDING"), S("RECENTLY_SOLD"), S("OFF_MARKET"), S("OTHER"))]
          == ["for sale", "contingent", "under contract", "pending", "sold", "off market", "under contract"])
    check("lookup error → None (try again tomorrow)", ww.state_of({"status": "error", "error": "x"}) is None)

    LISTING = {"found": True, "status": "pending", "home_status": "PENDING", "price": 269900, "days": 894,
               "url": "https://www.zillow.com/homedetails/mainsail/", "agent_name": "Chris Lawrence", "agent_email": "",
               "agent_phone": "877-410-2037"}
    agent_followup.check_listing = lambda a: dict(LISTING)
    r = client.post("/api/wholesale/deals", json={"name": "Wendy Wholesale", "address": "26501 Mainsail Ln, Helendale, CA 92342",
                                                 "asking": 265000, "mode": "manual"})
    did = r.get_json()["id"]
    check("Watching is a status; Closed – lost too", "Watching" in wd.STATUSES and "Closed – lost" in wd.STATUSES)
    r = client.post(f"/api/wholesale/deals/{did}/status", json={"status": "Watching"})
    d = r.get_json()["deal"]
    check("Watch listing saves the Zillow status, list price and today's date",
          r.status_code == 200 and d["status"] == "Watching" and d["watch"]["active"] and d["watch"]["status"] == "pending"
          and d["watch"]["price"] == 269900 and d["watch"]["since"] == ww._today(), d["watch"])
    check("card line: 'Watching since … · last checked … · pending · $269,900'",
          d["watch"]["summary"].startswith("Watching since ") and d["watch"]["summary"].endswith("· pending · $269,900"), d["watch"]["summary"])
    row = next(x for x in SHEET.deals.values() if x[0] == did)
    check("sheet: Watch and Watch History columns", row[h["Watch"]].startswith("Watching since")
          and "pending $269,900 (started watching)" in row[h["Watch History"]] and row[h["Status"]] == "Watching", row[h["Watch"]:h["Watch History"] + 1])

    SENT = []
    send = lambda deal, alert: SENT.append((deal.address, alert))
    check("no change → no email", ww.run(send=send) == [("26501 Mainsail Ln, Helendale, CA 92342", None)] and SENT == [])
    LISTING.update(home_status="FOR_SALE", status="for-sale", price=269900, days=896)
    ww.run(send=send)
    check("pending → for sale: 'Back on market – …'", len(SENT) == 1 and SENT[0][1]["subject"] == "Back on market – 26501 Mainsail Ln, Helendale, CA 92342"
          and SENT[0][1]["old_status"] == "pending" and SENT[0][1]["new_status"] == "for sale", SENT[-1][1]["subject"] if SENT else None)
    LISTING.update(price=255000)
    ww.run(send=send)
    check("price drop: 'Price drop – …' with old and new price", len(SENT) == 2 and SENT[1][1]["subject"].startswith("Price drop –")
          and SENT[1][1]["old_price"] == 269900 and SENT[1][1]["new_price"] == 255000)
    LISTING.update(price=260000)
    ww.run(send=send)
    check("price up → no email", len(SENT) == 2)
    LISTING.update(home_status="FOR_SALE", contingent_type="CONTINGENT")
    ww.run(send=send)
    LISTING.update(contingent_type=None, price=249000)
    ww.run(send=send)
    check("contingent → for sale at a lower price: one email, 'Back on market' (mentions the drop)",
          len(SENT) == 3 and SENT[2][1]["subject"].startswith("Back on market –") and SENT[2][1]["events"] == ["back on market", "price drop"])
    import email_sender
    got = []
    email_sender.send_via_resend = lambda to, subj, html, plain=None, **kw: got.append((to, subj, html)) or (True, None)
    ww.send_alert(_deal(did), SENT[2][1])
    to, subj, body = got[-1]
    check("email goes only to the owner", to == [ww.owner_email()] and "natalie" not in str(to).lower() and "christian" not in str(to).lower(), to)
    for want in ("contingent → <b>for sale</b>", "$260,000 → <b>$249,000</b>", "Days on market", "Chris Lawrence",
                 "no email on the listing", "https://www.zillow.com/homedetails/mainsail/", f"/wholesaler-deals#deal-{did}",
                 "/analyze?address=26501%20Mainsail%20Ln"):
        check(f"email has {want!r}", want in body, body[:300])
    LISTING.update(home_status="RECENTLY_SOLD", status="sold", price=262000)
    ww.run(send=send)
    after = next(x for x in client.get("/api/wholesale/deals").get_json()["deals"] if x["id"] == did)
    check("sold → 'Sold – …' email, watching stopped, status Closed – lost",
          SENT[-1][1]["subject"].startswith("Sold –") and after["status"] == "Closed – lost" and not after["watch"]["active"], after["status"])
    n = len(SENT)
    ww.run(send=send)
    check("not checked after that", len(SENT) == n)

    client.post(f"/api/wholesale/deals/{did}/status", json={"status": "Watching"})
    LISTING.update(home_status="FOR_SALE", status="for-sale", price=249000)
    r = client.post(f"/api/wholesale/deals/{did}/status", json={"status": "Passed"})
    check("leaving Watching stops the watch", not r.get_json()["deal"]["watch"]["active"])
    page = client.get("/wholesaler-deals").get_data(as_text=True)
    check("card has Watch listing and Make my own offer", "Watch listing" in page and "Make my own offer" in page and "/analyze?address=" in page)
    check("Analyze Address runs an address passed from the card", "get('address')" in client.get("/analyze").get_data(as_text=True))
    wsrc = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")).read()
    check("worker checks daily at 10 AM Pacific", 'at("17:00").do(run_wholesale_watch)' in wsrc and 'at("18:00").do(run_wholesale_watch)' in wsrc
          and "hour != 10" in wsrc)


def _deal(did):
    from database import WholesalerDeal, get_session
    db = get_session()
    try:
        d = db.get(WholesalerDeal, did)
        db.expunge(d)
        return d
    finally:
        db.close()


def test_delete():
    print("\n=== Delete a deal ===")
    from database import AddressAnalysis, get_session
    LOOKUP["5 Delete Me Rd, Rialto, CA 92376"] = listing("5 Delete Me Rd, Rialto, CA 92376")
    _, d = save(address="5 Delete Me Rd, Rialto, CA 92376", name="Del Only", company="", phone="", email="del@only.com")
    before = sorted(r[0] for r in SHEET.deals.values() if r[0] != "Deal #")
    check("page has a Delete button with an 'Are you sure?' confirm",
          "deleteDeal(" in client.get("/wholesaler-deals").get_data(as_text=True)
          and "Are you sure?" in client.get("/wholesaler-deals").get_data(as_text=True))
    r = client.delete(f"/api/wholesale/deals/{d['id']}")
    check("delete → 200", r.status_code == 200 and r.get_json()["address"] == "5 Delete Me Rd, Rialto, CA 92376", r.get_json())
    data = client.get("/api/wholesale/deals").get_json()
    check("card gone", all(x["id"] != d["id"] for x in data["deals"]))
    after = sorted(r[0] for r in SHEET.deals.values() if r[0] != "Deal #")
    check("its sheet row deleted, every other row kept",
          after == [x for x in before if x != d["id"]] and SHEET.deals[1] == wd.DEAL_HEADER, (before, after))
    person = next(p for p in data["wholesalers"] if p["name"] == "Del Only")
    check("the wholesaler stays in the list with 0 deals", person["deals"] == 0 and person["good"] == 0 and person["sources"] == "", person)
    check("…and in the sheet's Wholesalers tab", any(r[0] == "Del Only" and r[4] == 0 for r in SHEET.people), SHEET.people)
    db = get_session()
    check("the analysis made for it is gone too", db.get(AddressAnalysis, d["analysis_id"]) is None)
    db.close()
    check("unknown deal → 404", client.delete(f"/api/wholesale/deals/{d['id']}").status_code == 404)


if __name__ == "__main__":
    test_tags()
    test_page_and_flow()
    test_my_own_numbers()
    test_watch()
    test_delete()
    print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
    sys.stdout.flush()
    os._exit(1 if FAILS else 0)
