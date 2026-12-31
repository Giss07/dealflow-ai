"""
HUD Now Open to Investors (hud_investor_alert.py): Exclusive → Extended,
new listings already Extended, once per case, again after pending, skips
Do Not Resubmit / Accepted / STP, one summary email to the owner only, no
email when nothing is new.

Run: python test_hud_investor_alert.py   (no network: site, tracker, analysis and Resend are fakes)
"""

import os
import sys
import tempfile
from datetime import date

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'inv.db')}"
os.environ["ALERT_EMAIL"] = "gescobarrei@gmail.com"
os.environ["ALERT_EMAILS"] = "gescobarrei@gmail.com,christian@unmatchedoffers.com"

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


import hud_investor_alert as hia      # noqa: E402


def L(case, period, city="Fresno", zip_="93702", status="", addr=None):
    return {"propertyCaseNumber": case, "propertyAddress": addr or f"{case[-3:]} Main St", "propertyCity": city,
            "propertyState": "CA", "propertyZip": zip_, "propertyCounty": "Fresno", "listPrice": "250000",
            "bedrooms": "3", "bathrooms": "2", "listingPeriod": period,
            "eligibleBidders": "All Bidders" if period == "Extended" else "Owner Occupants, Nonprofits, and Government Agencies only",
            "bidOpenDate": "01/04/2027", "propertyStatus": status}


class Site:
    def __init__(self, listings):
        self.listings = listings

    def _search(self, q):
        return list(self.listings)


SENT, ANALYZED = [], []


def send(subject, html):
    SENT.append((subject, html))
    return True, None


def analyze(address):
    ANALYZED.append(address)
    return {"arv": 360000, "rehab": 45000, "mao": 210000, "zillow_url": "https://z/x", "note": ""}


def run(listings, day, skips=None, dry=False):
    SENT.clear(); ANALYZED.clear()
    return hia.run(dry_run=dry, today=day, site=Site(listings), skips=skips or {}, analyze=analyze, send=send)


print("\n=== First day ===")
day1 = [L("041-000001", "Exclusive"), L("041-000002", "Extended"), L("041-000003", "Extended"), L("041-000004", "Extended")]
r = run(day1, date(2026, 12, 31), dry=True)
check("dry run: reports, sends and saves nothing", len(r["items"]) == 3 and SENT == [] and hia.load_state()["cases"] == {})
r = run(day1, date(2026, 12, 31), skips={"041-000004": "in tracker (Counter)"})
check("first run: the listings already open to investors, minus anything already in the tracker",
      sorted(i["case"] for i in r["items"]) == ["041-000002", "041-000003"], [i["case"] for i in r["items"]])
check("one summary email to the owner only", len(SENT) == 1 and SENT[0][0] == "HUD Open to Investors – 2 new")
check("…and never to Christian or Natalie", hia.owner_email() == "gescobarrei@gmail.com")
html = SENT[0][1]
for want in ("002 Main St", "Fresno", "93702", "Fresno County", "$250,000", "3 bd / 2 ba", "041-000002", "Bids open 01/04/2027",
             "propertydetails?caseNumber=041-000002", "https://z/x", "max offer <b>$210,000</b>", "ARV $360,000", "rehab $45,000"):
    check(f"email has {want!r}", want in html)
check("my numbers run for each new one", sorted(ANALYZED) == ["002 Main St, Fresno, CA 93702", "003 Main St, Fresno, CA 93702"])

print("\n=== Next days ===")
r = run(day1, date(2027, 1, 1))
check("nothing new → no email", r["items"] == [] and SENT == [])
day3 = [L("041-000001", "Extended"), L("041-000002", "Extended"), L("041-000005", "Extended"), L("041-000006", "Exclusive")]
r = run(day3, date(2027, 1, 2))
why = {i["case"]: i["why"] for i in r["items"]}
check("Exclusive → Extended is alerted", why.get("041-000001", "").startswith("Changed from Exclusive"), why)
check("a brand-new listing already Extended is alerted", why.get("041-000005", "").startswith("New listing"), why)
check("a new Exclusive listing isn't (yet)", "041-000006" not in why)
check("already-alerted 041-000002 isn't repeated", "041-000002" not in why)
check("subject counts them", SENT and SENT[0][0] == "HUD Open to Investors – 2 new")
day4 = [L("041-000001", "Extended"), L("041-000005", "Extended"), L("041-000006", "Exclusive")]           # 002 goes pending (off the site)
r = run(day4, date(2027, 1, 3))
check("a case going off the site → no email", r["items"] == [])
day5 = day4 + [L("041-000002", "Extended")]
r = run(day5, date(2027, 1, 6))
check("…and coming back later → alerted again", [i["case"] for i in r["items"]] == ["041-000002"]
      and r["items"][0]["why"].startswith("Back on HUD Homestore"), [i["why"] for i in r["items"]])
day6 = day5[:-1] + [L("041-000002", "Extended", status="Pending Bid Opening")]
r = run(day6, date(2027, 1, 7))
check("a 'pending' status counts as off the market", r["items"] == [] and not hia.load_state()["cases"]["041-000002"]["listed"])
r = run(day5[:2] + [L("041-000006", "Extended", addr="9 Dnr Way")], date(2027, 1, 8), skips={"9 dnr way|93702": "in tracker (Sent)"})
check("already in the tracker (any status, matched by address) → skipped", r["items"] == [] and SENT == [])

print("\n=== Seed: record today's as already sent ===")
from database import AppSetting, get_session
db = get_session(); db.query(AppSetting).filter(AppSetting.key == hia.STATE_KEY).delete(); db.commit(); db.close()
r = hia.run(seed=True, today=date(2027, 1, 9), site=Site([L("042-000001", "Extended"), L("042-000002", "Exclusive")]),
            skips={}, analyze=analyze, send=send)
SENT.clear(); ANALYZED.clear()
check("seed: no email, no analysis, all recorded", SENT == [] and ANALYZED == [] and hia.load_state()["cases"]["042-000001"]["alerted"])
r = run([L("042-000001", "Extended"), L("042-000002", "Exclusive")], date(2027, 1, 10))
check("…next day nothing for the seeded ones", r["items"] == [] and SENT == [])
r = run([L("042-000001", "Extended"), L("042-000002", "Extended")], date(2027, 1, 11))
check("…but a seeded Exclusive that turns Extended is still alerted", [i["case"] for i in r["items"]] == ["042-000002"])

src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")).read()
check("worker runs it daily at 8 AM Pacific", 'at("15:00").do(run_hud_investor_alert)' in src and 'at("16:00").do(run_hud_investor_alert)' in src)

print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
sys.exit(1 if FAILS else 0)
