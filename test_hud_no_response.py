"""
HUD No-Response Warning (hud_no_response.py): the two new columns, Bid Open
Date from hudhomestore.gov (filled once, never overwritten), the 1-business-
day rule, responses, one warning per bid, Resubmit clearing, and the rules:
Status never changes, Do Not Resubmit / Accepted / STP never touched.

Run: python test_hud_no_response.py   (no network: sheet, site, inbox and Resend are fakes)
"""

import os
import sys
import tempfile
from datetime import date, datetime

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'hud.db')}"
os.environ["ALERT_EMAILS"] = "gescobarrei@gmail.com,christian@unmatchedoffers.com"
os.environ["AGENT_FOLLOWUP_TO"] = "natalietheinvestor@gmail.com"

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


import hud_no_response as hnr          # noqa: E402

HEAD = ["Date Entered", "Lead Source", "Address", "ARV", "Purchase Contract Price", "F", "G", "H", "I", "Sent Date",
        "Status (/Accepted/Rejected/Counter)", "Counter Price", "Counter Date", "Notes", "Anchor Comp", "Comp #2", "Comp #3",
        "ARV Support", "Photos", "Alert Sent", "HUD Case #", "Revised Max"]


def row(addr, status, case, bid="250,000", counter_date="", notes="", sent="", lead="HUD"):
    r = [""] * len(HEAD)
    r[1], r[2], r[4], r[9], r[10], r[12], r[13], r[20] = lead, addr, bid, sent, status, counter_date, notes, case
    return r


class FakeSheet:
    def __init__(self, rows):
        self.rows = [list(HEAD)] + [list(r) for r in rows]
        self.col_count = len(HEAD) + 1
        self.writes = []

    def row_values(self, n):
        return list(self.rows[n - 1])

    def add_cols(self, n):
        self.col_count += n

    def update_cell(self, r, c, v):
        while len(self.rows[r - 1]) < c:
            self.rows[r - 1].append("")
        self.rows[r - 1][c - 1] = v
        self.writes.append((r, c, v))

    def get_all_records(self):
        h = self.rows[0]
        return [dict(zip(h, r + [""] * (len(h) - len(r)))) for r in self.rows[1:]]

    def cell(self, r, name):
        h = self.rows[0]
        return (self.rows[r - 1] + [""] * len(h))[h.index(name)]


class FakeSite:
    def __init__(self, data, by_address=None):
        self.data, self.calls, self.by_address = dict(data), [], dict(by_address or {})

    def lookup(self, case):
        self.calls.append(case)
        return self.data.get(case)

    def lookup_address(self, address):
        self.calls.append(address)
        return self.by_address.get(address.split(",")[0])


SENT = []


def send(subject, html):
    SENT.append((subject, html))
    return send.ok, None if send.ok else "HTTP 500"


send.ok = True
STATUS_COL = HEAD.index("Status (/Accepted/Rejected/Counter)") + 1


ZILLOW = {"4 Gone Ln": {"found": True, "status": "pending", "home_status": "PENDING"}}


def fake_zillow(address):
    return ZILLOW.get(address.split(",")[0], {"found": True, "status": "for-sale", "home_status": "FOR_SALE"})


def run(sheet, site, today, ledger=None, dry=False):
    return hnr.run(dry_run=dry, today=today, sheet=sheet, site=site, send=send, ledger=ledger or {}, zillow=fake_zillow)


print("\n=== Business days ===")
check("Wed 12/30/2026 → Thu 12/31", hnr.next_business_day(date(2026, 12, 30)) == date(2026, 12, 31))
check("Thu 12/31/2026 → Mon 1/4/2027 (New Year's Day, weekend)", hnr.next_business_day(date(2026, 12, 31)) == date(2027, 1, 4))
check("Fri → Mon", hnr.next_business_day(date(2027, 1, 8)) == date(2027, 1, 11))
check("Wed 11/25/2026 → Fri 11/27 (Thanksgiving)", hnr.next_business_day(date(2026, 11, 25)) == date(2026, 11, 27))
check("July 4 2027 is a Sunday → observed Mon 7/5", not hnr.is_business_day(date(2027, 7, 5)))

print("\n=== Columns, Bid Open Date ===")
sheet = FakeSheet([
    row("1 Sent St, Stockton, CA 95205", "Sent", "049-190491", sent="12/29/2026"),
    row("2 Pending Way, Corning, CA 96021", "Pending ", "043-806616"),
    row("3 Resub Rd, Fresno, CA 93702", "Resubmit", "045-111111"),
    row("4 Gone Ln, Oakland, CA 94605", "Pending", "198-083841"),            # not listed on HUD any more
    row("5 Reo Ct, Carmichael, CA 95608", "Sent", "REO Id : L26003P", lead="REO"),   # not a HUD case number
    row("6 Counter Ave, X, CA 90001", "Counter", "041-000001"),
    row("7 Accepted Blvd, X, CA 90001", "Accepted ", "041-000002"),
    row("8 Stp St, X, CA 90001", "STP", "041-000003"),
    row("9 Dnr Dr, X, CA 90001", "Do Not Resubmit", "041-000004"),
    row("10 NoCase St, X, CA 90001", "Sent", "", lead="Other"),
])
site = FakeSite({"049-190491": {"bid_open": "12/31/2026", "listing_period": "Extended", "status": "", "list_price": "265000"},
                 "043-806616": {"bid_open": "12/22/2026", "listing_period": "Exclusive", "status": "", "list_price": "238500"},
                 "045-111111": {"bid_open": "12/28/2026", "listing_period": "Extended", "status": "", "list_price": "1"}})
rep = run(sheet, site, date(2026, 12, 30))
h = sheet.rows[0]
check("three new columns at the end; nothing moved",
      h[:22] == HEAD and h[22:] == ["Bid Open Date", "No Response Alert", "Delisted Alert"], h[20:])
check("only HUD cases with Status Sent / Pending / Resubmit are looked at",
      sorted(e["case"] for e in rep) == ["043-806616", "045-111111", "049-190491", "198-083841"], [e["case"] for e in rep])
check("Counter / Accepted / STP / Do Not Resubmit / REO / no case: never looked up or written",
      not set(site.calls) & {"041-000001", "041-000002", "041-000003", "041-000004"}
      and all(r in (1, 2, 3, 4, 5) for r, c, v in sheet.writes), sheet.writes)
check("Extended listing: Bid Open Date = next business day after Sent Date (12/29 → 12/30), not the site's moving date",
      sheet.cell(2, "Bid Open Date") == "12/30/2026", sheet.cell(2, "Bid Open Date"))
check("Exclusive listing: the site's BIDS OPEN date", sheet.cell(3, "Bid Open Date") == "12/22/2026")
check("Extended with no Sent Date → the site's date", sheet.cell(4, "Bid Open Date") == "12/28/2026")
gone = next(e for e in rep if e["case"] == "198-083841")
check("not listed any more, never answered → HUD Delisted alert", gone["action"] == "DELISTED"
      and any(s[0] == "HUD Delisted – 4 Gone Ln, Oakland, CA 94605" for s in SENT) and sheet.cell(5, "Delisted Alert") == "12/30/2026"
      and sheet.cell(5, "Bid Open Date") == "", gone)
dl = next(s for s in SENT if s[0].startswith("HUD Delisted"))[1]
for want in ("4 Gone Ln", "198-083841", "250,000", "This property is no longer on HUD Homestore — likely under contract with another buyer.",
             "Zillow status</td><td style='padding:4px 0'>Pending", "No counter or acceptance was received."):
    check(f"delisted email has {want!r}", want in dl)
check("delisted email has no Tracker status line", "Tracker status" not in dl)
check("Zillow words", [hnr.zillow_status(x) for x in ({"home_status": "FOR_SALE"}, {"home_status": "FOR_SALE", "contingent_type": "CONTINGENT"},
                                                    {"home_status": "RECENTLY_SOLD"}, {"home_status": "OFF_MARKET"}, {"found": False},
                                                    {"status": "error"})]
      == ["For Sale", "Contingent", "Sold", "Off Market", "Not found on Zillow", "Unavailable (Zillow lookup failed)"])
check("Status is never written", not any(c == STATUS_COL for r, c, v in sheet.writes))
check("12/22 opened (Exclusive), no response by 12/30 → warning", next(e for e in rep if e["case"] == "043-806616")["action"] == "WARN"
      and sorted(s[0] for s in SENT) == ["HUD Delisted – 4 Gone Ln, Oakland, CA 94605", "HUD No Response – 2 Pending Way, Corning, CA 96021",
                                         "HUD No Response – 3 Resub Rd, Fresno, CA 93702"], [s[0] for s in SENT])
w = next(s for s in SENT if "2 Pending Way" in s[0])[1]
for want in ("2 Pending Way", "043-806616", "250,000", "12/22/2026", "8 days ago", "propertydetails?caseNumber=043-806616",
             "hudhomestore.gov/bidresults", "Zillow status</td><td style='padding:4px 0'>For Sale",
             "No counter or acceptance was received."):
    check(f"warning has {want!r}", want in w)
check("warning has no Tracker status line", "Tracker status" not in w)
check("goes to me, Christian and Natalie", hnr.recipients() == ["gescobarrei@gmail.com", "christian@unmatchedoffers.com",
                                                                "natalietheinvestor@gmail.com"], hnr.recipients())
check("No Response Alert = today", sheet.cell(3, "No Response Alert") == "12/30/2026")
check("opened 12/30 → waiting, warning due Thu 12/31", "due 12/31/2026" in next(e for e in rep if e["case"] == "049-190491")["detail"])

print("\n=== Next days ===")
SENT.clear()
site.data["049-190491"]["bid_open"] = "01/05/2027"          # Extended: the site's date moves forward daily
rep = run(sheet, site, date(2026, 12, 31), ledger={"049-190491": [date(2026, 12, 31)]})
check("Bid Open Date never overwritten", sheet.cell(2, "Bid Open Date") == "12/30/2026")
check("one warning per bid / one delisted alert per property: no repeats the next day", SENT == [], [s[0] for s in SENT])
check("a counter / acceptance email since bids opened → no warning",
      next(e for e in rep if e["case"] == "049-190491")["action"] == "answered")

s2 = FakeSheet([row("11 Ctr St, X, CA 90001", "Pending", "042-222222", counter_date="12/23/2026"),
                row("12 Acc St, X, CA 90001", "Sent", "042-333333", notes="[ACCEPTED: provisionally accepted — 12/24/2026]"),
                row("13 Old St, X, CA 90001", "Sent", "042-444444", counter_date="11/01/2026")])
s2site = FakeSite({c: {"bid_open": "12/22/2026", "listing_period": "Exclusive", "status": "", "list_price": "1"}
                   for c in ("042-222222", "042-333333", "042-444444")})
SENT.clear()
rep = {e["case"]: e for e in run(s2, s2site, date(2026, 12, 30))}
check("a Counter Date since bids opened counts as a response", rep["042-222222"]["action"] == "answered")
check("an [ACCEPTED] note since bids opened counts", rep["042-333333"]["action"] == "answered")
check("an older counter (before this bid) doesn't", rep["042-444444"]["action"] == "WARN" and len(SENT) == 1)

print("\n=== Delisted: answered rows, address fallback ===")
s6 = FakeSheet([row("17 Countered Ct, X, CA 90001", "Pending", "042-888888", counter_date="10/01/2026"),
                row("18 NoCase Way, Modesto, CA 95351", "Pending", "", sent="11/20/2026"),
                row("19 NoCase Listed, Fresno, CA 93702", "Sent", ""),
                row("20 Not Hud St, X, CA 90001", "Pending", "", lead="Other"),
                row("21 Dnr Gone, X, CA 90001", "Do Not Resubmit", "042-999999")])
s6site = FakeSite({}, by_address={"19 NoCase Listed": {"case": "045-121212", "bid_open": "12/31/2026", "listing_period": "Extended",
                                                       "status": "", "list_price": "1"}})
SENT.clear()
rep = {e["address"]: e for e in run(s6, s6site, date(2026, 12, 30))}
check("delisted but it got a counter → no Delisted alert", rep["17 Countered Ct, X, CA 90001"]["action"] == "delisted, answered")
check("HUD row with no case number: matched by address → Delisted alert",
      rep["18 NoCase Way, Modesto, CA 95351"]["action"] == "DELISTED" and rep["18 NoCase Way, Modesto, CA 95351"]["matched_by"] == "address"
      and [s[0] for s in SENT] == ["HUD Delisted – 18 NoCase Way, Modesto, CA 95351"], [s[0] for s in SENT])
check("…the email says Sent Date and '—' for the case #", "11/20/2026" in SENT[0][1] and "—" in SENT[0][1])
check("no case, still listed → tells you the case number to add", "045-121212" in rep["19 NoCase Listed, Fresno, CA 93702"]["detail"])
check("non-HUD row without a case number is ignored", "20 Not Hud St, X, CA 90001" not in rep)
check("Do Not Resubmit never looked up", "042-999999" not in s6site.calls)

print("\n=== Resubmit, failures, dry run ===")
s3 = FakeSheet([row("14 Again St, X, CA 90001", "Pending", "042-555555")])
s3site = FakeSite({"042-555555": {"bid_open": "12/15/2026", "listing_period": "Exclusive", "status": "", "list_price": "1"}})
SENT.clear()
run(s3, s3site, date(2026, 12, 30))
check("warned once", len(SENT) == 1 and s3.cell(2, "No Response Alert") == "12/30/2026")
s3.rows[1][HEAD.index("Status (/Accepted/Rejected/Counter)")] = "Resubmit"     # the owner resubmits
s3site.data["042-555555"]["bid_open"] = "01/06/2027"
rep = run(s3, s3site, date(2027, 1, 4))
check("Status turned to Resubmit → both dates cleared, Bid Open Date refilled for the new bid",
      s3.cell(2, "Bid Open Date") == "01/06/2027" and s3.cell(2, "No Response Alert") == "" and len(SENT) == 1, s3.rows[1][22:])
check("…and Resubmit staying Resubmit doesn't clear again", (run(s3, s3site, date(2027, 1, 5)), s3.cell(2, "Bid Open Date"))[1] == "01/06/2027")

s4 = FakeSheet([row("15 Fail St, X, CA 90001", "Sent", "042-666666")])
s4site = FakeSite({"042-666666": {"bid_open": "12/15/2026", "listing_period": "Exclusive", "status": "", "list_price": "1"}})
send.ok = False
run(s4, s4site, date(2026, 12, 30))
check("a failed send isn't recorded (tried again tomorrow)", s4.cell(2, "No Response Alert") == "")
send.ok = True
SENT.clear()
s5 = FakeSheet([row("16 Dry St, X, CA 90001", "Sent", "042-777777")])
rep = run(s5, FakeSite({"042-777777": {"bid_open": "12/15/2026", "listing_period": "Exclusive", "status": "", "list_price": "1"}}),
          date(2026, 12, 30), dry=True)
check("dry run: reports the warning, sends and writes nothing",
      rep[0]["action"] == "WARN" and SENT == [] and s5.writes == [] and len(s5.rows[0]) == 22, rep[0])

s7 = FakeSheet([row("22 Fill St, X, CA 90001", "Pending", "042-131313", sent="12/03/2026"),
                row("23 Gone Fill, X, CA 90001", "Pending", "042-141414")])
s7site = FakeSite({"042-131313": {"bid_open": "12/31/2026", "listing_period": "Extended", "status": "", "list_price": "1"}})
SENT.clear()
rep = {e["case"]: e for e in hnr.run(fill_only=True, today=date(2026, 12, 30), sheet=s7, site=s7site, send=send, ledger={},
                                     zillow=fake_zillow)}
check("fill only: columns added, Bid Open Date filled (Extended → day after Sent Date)",
      s7.rows[0][22:] == ["Bid Open Date", "No Response Alert", "Delisted Alert"] and s7.cell(2, "Bid Open Date") == "12/04/2026")
check("fill only: no email, alert columns left empty, report says what would go out",
      SENT == [] and s7.cell(2, "No Response Alert") == "" and s7.cell(3, "Delisted Alert") == ""
      and rep["042-131313"]["action"] == "WARN" and rep["042-141414"]["action"] == "DELISTED")

src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")).read()
check("worker runs it daily at 10 AM Pacific", 'at("17:00").do(run_hud_no_response)' in src and 'at("18:00").do(run_hud_no_response)' in src)

print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
sys.exit(1 if FAILS else 0)
