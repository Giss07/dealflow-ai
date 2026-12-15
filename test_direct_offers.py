"""
Email Agent / direct offers (direct_offers.py, direct_page.py): the draft, the
Natalie-tracker block, noticing the send, day 2 / 5 / 10 follow-ups inside
Mon–Fri 9–5 Pacific, and every stop condition. Natalie's tracker is never written.

Run: python test_direct_offers.py   (no network: Gmail, Zillow and both sheets are stubbed)
"""

import json
import os
import sys
import tempfile
import types
from datetime import datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'direct.db')}"
os.environ["DASHBOARD_PASSWORD"] = ""
os.environ.pop("GMAIL_OAUTH_JSON", None)
os.environ["DIRECT_OFFERS_SHEET_ID"] = "TEST-SHEET"

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


# ── Stubs ─────────────────────────────────────────────────────────────

def ms(naive_utc):
    """Epoch milliseconds for a naive UTC datetime (Gmail's internalDate)."""
    import calendar
    return calendar.timegm(naive_utc.timetuple()) * 1000


ADDR = "1485 N Fillmore Ave, Rialto, CA 92376"
OWNER = "owner@example.com"


class FakeGmail:
    def __init__(self):
        self.threads, self.drafts, self.sent, self.n = {}, set(), [], 0
        self.NotConnected = RuntimeError

    def connected(self):
        return True

    def owner_address(self):
        return OWNER

    def create_draft(self, to, subject, body, attachment=None):
        self.n += 1
        tid, did = f"t{self.n}", f"d{self.n}"
        self.drafts.add(did)
        self.threads[tid] = [{"id": f"m{self.n}", "labels": ["DRAFT"], "from": OWNER, "to": to, "subject": subject,
                              "message_id": f"<m{self.n}@x>", "references": "", "date_ms": 0}]
        self.last_draft = {"to": to, "subject": subject, "body": body, "attachment": attachment}
        return {"draft_id": did, "message_id": f"m{self.n}", "thread_id": tid, "url": f"https://mail/{did}"}

    def press_send(self, tid, when):                    # the owner sends the draft in Gmail
        m = self.threads[tid][0]
        m["labels"], m["date_ms"] = ["SENT"], ms(when)
        self.drafts.discard("d" + tid[1:])

    def agent_replies(self, tid, when, sender="Mercy <mercy@agent.com>"):
        self.threads[tid].append({"id": "r", "labels": ["INBOX"], "from": sender, "to": OWNER, "subject": "Re: x",
                                  "message_id": "<r@x>", "references": "", "date_ms": ms(when)})

    def draft_exists(self, did):
        return did in self.drafts

    def thread(self, tid):
        return list(self.threads.get(tid, []))

    sent_messages = staticmethod(lambda msgs: [m for m in msgs if "SENT" in m["labels"] and "DRAFT" not in m["labels"]])

    def replies_from_others(self, msgs, owner):
        import gmail_user
        return gmail_user.replies_from_others(msgs, owner)

    def reply_in_thread(self, tid, to, subject, body, msgs):
        self.sent.append({"thread": tid, "to": to, "subject": subject, "body": body})
        self.threads[tid].append({"id": f"f{len(self.sent)}", "labels": ["SENT"], "from": OWNER, "to": to,
                                  "subject": "Re: " + subject, "message_id": f"<f{len(self.sent)}@x>",
                                  "references": "", "date_ms": 0})


GMAIL = FakeGmail()
sys.modules["gmail_user_fake"] = GMAIL
LISTING = {"status": "for-sale"}
SHEET_ROWS, SHEET_UPDATES, TRACKER_WRITES = [], [], []

import direct_offers as do                        # noqa: E402
do.append_sheet_row = lambda row: SHEET_ROWS.append(row) or len(SHEET_ROWS) + 1
do.update_sheet = lambda o, **f: SHEET_UPDATES.append((o.address, f))
do.agent_info = lambda a: {"name": "Mercy Ejiaga", "email": "", "phone": "909-527-8252",
                           "brokerage": "HOMESMART, EVERGREEN REALTY", "license": "DRE #02082335"}
import gmail_user                                  # noqa: E402
for name in ("connected", "owner_address", "create_draft", "draft_exists", "thread", "reply_in_thread"):
    setattr(gmail_user, name, getattr(GMAIL, name))
import tracker_sheet                               # noqa: E402
IN_NATALIE = {}
tracker_sheet.find_property = lambda a, force=False: IN_NATALIE.get(a.split(",")[0])
tracker_sheet.add_property = lambda *a, **k: TRACKER_WRITES.append(a)
import mcp_server                                  # noqa: E402,F401  (agent_info is stubbed; no calls out)
import app as webapp                               # noqa: E402
from database import DirectOffer, get_session, init_db, AppSetting, StoredFile   # noqa: E402

init_db()
client = webapp.app.test_client()

# One analysis to email from (the Analyze Address path; Distressed Deals uses the same endpoints).
from database import AddressAnalysis               # noqa: E402


def make_analysis(address, zip_code="92376"):
    lst = {"address": address, "price": 600000, "beds": 4, "baths": 2, "sqft": 1800, "home_status": "FOR_SALE",
           "for_sale": True, "analysis": {
               "arv": 648000, "mao": 461400, "profit_at_mao": 65000, "confidence": "OK", "comp_flags": [],
               "rehab": {"tier": "light", "amount": 54000}, "home_type": "SINGLE_FAMILY",
               "zillow_url": "https://www.zillow.com/homedetails/x/",
               "arv_calc": {"median_comp": "1648 N Althea Ave, Rialto, CA 92376"},
               "comps": [{"address": "1648 N Althea Ave, Rialto, CA 92376", "sold_price": 645000, "sqft": 1630,
                          "distance_mi": 0.25, "url": "https://z/althea"}], "excluded_comps": []}}
    db = get_session()
    try:
        row = AddressAnalysis(query=address, status="completed", zip_code=zip_code, result=json.dumps(lst))
        db.add(row)
        db.commit()
        return row.id
    finally:
        db.close()


AID = make_analysis(ADDR)
PT = do.PT


def pt(y, m, d, h, mi=0):
    """A Pacific wall-clock time as naive UTC (what the worker stores)."""
    return PT.localize(datetime(y, m, d, h, mi)).astimezone(do.pytz.utc).replace(tzinfo=None)


# ── Tests ─────────────────────────────────────────────────────────────

def test_text():
    print("\n=== The email ===")
    me = {"name": "Gissel", "email": "gescobarrei@gmail.com"}
    body = do.default_body(ADDR, 461400, "Mercy Ejiaga", me, True)
    check("subject", do.default_subject(ADDR) == f"Cash Offer – {ADDR}")
    for want in ("Hi Mercy,", "$461,400, all cash", "No financing or appraisal contingency",
                 "Close of escrow in 14 days, or on your seller's timeline", "7-day inspection period",
                 "1% EMD ($4,614)", "As-is: the seller doesn't need to make any repairs or clean out the property",
                 "You're welcome to represent me on this, or I can bring my own agent, whichever works best for you and your seller.",
                 "Is there anything that would make this work better for your seller, like timing or price?\n\nThank you,\nGissel\ngescobarrei@gmail.com"):
        check(f"body has {want!r}", want in body, body)
    check("no 10-day close or 3-day inspection left", "10 days" not in body and "3-day" not in body)
    check("proof of funds never mentioned (off for now), even when asked", "roof of funds" not in body)
    check("no agent name → 'Hello,'", do.default_body(ADDR, 1, "", me, False).startswith("Hello,"))
    o = types.SimpleNamespace(offer=461400, address=ADDR)
    f = [do.followup_body(n, o, "Mercy Ejiaga", me) for n in (1, 2, 3)]
    check("three different short follow-ups", len(set(f)) == 3 and all(len(x) < 400 for x in f), f[0])
    check("signature: name and email, no phone", all(x.endswith("Thank you,\nGissel\ngescobarrei@gmail.com") for x in f)
          and "555" not in body, f[0])


def test_prepare_and_draft():
    print("\n=== Preview and draft ===")
    r = client.get("/api/direct/prepare", query_string={"analysis_id": AID, "zip": "92376", "address": ADDR, "offer": 455000})
    d = r.get_json()
    check("prepare: agent name, phone, brokerage; no email on this listing",
          r.status_code == 200 and d["agent"]["name"] == "Mercy Ejiaga" and d["agent"]["phone"] == "909-527-8252"
          and d["agent"]["email"] == "", d)
    check("prepare: the card's max offer (as sent by the page) fills the body", "$455,000" in d["body"] and d["offer"] == 455000)
    check("no proof of funds uploaded → not attached", d["has_pof"] is False and "Proof of funds" not in d["body"])

    db = get_session()
    db.merge(StoredFile(name="pof", filename="pof.pdf", content_type="application/pdf", data=b"%PDF-1.4 test"))
    db.merge(AppSetting(key="direct_name", value="Gissel"))
    db.commit(); db.close()

    base = {"analysis_id": AID, "zip": "92376", "address": ADDR, "subject": f"Cash Offer – {ADDR}",
            "body": "Hi Mercy,\n\nOffer text", "offer": 455000, "attach_pof": True,
            "agent": {"name": "Mercy Ejiaga", "phone": "909-527-8252", "brokerage": "HomeSmart"}}
    check("no email address → 400", client.post("/api/direct/draft", json={**base, "to": ""}).status_code == 400)
    r = client.post("/api/direct/draft", json={**base, "to": "gescobarrei@gmail.com"})
    d = r.get_json()
    check("draft created in Gmail — no attachment even with a PDF uploaded (proof of funds off for now)",
          r.status_code == 200 and GMAIL.last_draft["to"] == "gescobarrei@gmail.com"
          and GMAIL.last_draft["attachment"] is None and d["direct"]["status"] == "draft", d)
    check("a row goes to My Direct Offers: Lead Source Direct, agent columns, Draft",
          SHEET_ROWS and SHEET_ROWS[-1][do.COL["Lead Source"]] == "Direct"
          and SHEET_ROWS[-1][do.COL["Agent Name"]] == "Mercy Ejiaga"
          and SHEET_ROWS[-1][do.COL["Agent Email"]] == "gescobarrei@gmail.com"
          and SHEET_ROWS[-1][do.COL["Purchase Contract Price"]] == 455000
          and SHEET_ROWS[-1][do.COL["Status (/Accepted/Rejected/Counter)"]] == "Draft", SHEET_ROWS[-1] if SHEET_ROWS else None)
    check("the sheet has the tracker's columns plus the six agent / follow-up columns",
          do.HEADER[:3] == ["Date Entered", "Lead Source", "Address"] and do.HEADER[-6:] == do.EXTRA_HEADER)
    r = client.post("/api/direct/draft", json={**base, "to": "gescobarrei@gmail.com"})
    check("a second draft for the same property → 409", r.status_code == 409)
    st = client.get(f"/api/analyze/{AID}").get_json()["card"]["direct"]
    check("the card shows the draft status", st and st["label"] == "Draft in Gmail — not sent yet", st)
    check("Natalie's tracker never written", TRACKER_WRITES == [])

    other = "2 Natalie St, Rialto, CA 92376"
    IN_NATALIE["2 Natalie St"] = {"tab": "Properties_Offer_Tracker_Template", "row": 150, "where": "tracker", "address": other}
    aid2 = make_analysis(other)
    d = client.get("/api/direct/prepare", query_string={"analysis_id": aid2, "zip": "92376", "address": other}).get_json()
    check("already in Natalie's tracker → warning, no preview", "Natalie's tracker" in (d.get("blocked") or ""), d)
    r = client.post("/api/direct/draft", json={**base, "analysis_id": aid2, "address": other, "to": "a@b.com"})
    check("…and the draft endpoint refuses it too", r.status_code == 409 and GMAIL.n == 1)


def offer_row():
    db = get_session()
    try:
        o = db.query(DirectOffer).filter(DirectOffer.address == ADDR).one()
        db.expunge(o)
        return o
    finally:
        db.close()


def run(at):
    return do.run(now=at, gmail=GMAIL_MOD, check_listing=lambda a: dict(LISTING))


GMAIL_MOD = types.SimpleNamespace(owner_address=GMAIL.owner_address, thread=GMAIL.thread, draft_exists=GMAIL.draft_exists,
                                  sent_messages=GMAIL.sent_messages, replies_from_others=GMAIL.replies_from_others,
                                  reply_in_thread=GMAIL.reply_in_thread)


def test_followups():
    print("\n=== After she presses Send ===")
    tid = offer_row().gmail_thread_id
    check("still a draft → nothing happens", run(pt(2026, 12, 8, 10)) == [] and offer_row().status == "draft")
    GMAIL.press_send(tid, pt(2026, 12, 8, 10, 30))            # Tue 12/8 10:30 AM PT
    ev = run(pt(2026, 12, 8, 10, 45))
    o = offer_row()
    check("the send is noticed", o.status == "sent" and ev == [f"sent: {ADDR}"], ev)
    check("sheet: Sent Date, Emailed Date, Status Sent",
          any(f.get("Emailed Date") == "12/08/2026" and f.get("Status (/Accepted/Rejected/Counter)") == "Sent"
              for a, f in SHEET_UPDATES), SHEET_UPDATES[-1:])
    label = do.status_label(o)
    check("card: 'Emailed 12/8 to Mercy Ejiaga · 0 of 3 follow-ups sent, next 12/10'",
          label == "Emailed 12/8 to Mercy Ejiaga · 0 of 3 follow-ups sent, next 12/10", label)

    run(pt(2026, 12, 9, 11))
    check("day 1: no follow-up yet", GMAIL.sent == [])
    run(pt(2026, 12, 10, 8, 45))
    check("day 2 but before 9 AM: waits", GMAIL.sent == [])
    run(pt(2026, 12, 10, 10, 45))
    check("day 2 inside the window: follow-up 1, in the same thread, to the agent",
          len(GMAIL.sent) == 1 and GMAIL.sent[0]["thread"] == tid and GMAIL.sent[0]["to"] == "gescobarrei@gmail.com"
          and "Just following up" in GMAIL.sent[0]["body"], GMAIL.sent)
    run(pt(2026, 12, 10, 11))
    check("not twice", len(GMAIL.sent) == 1)
    run(pt(2026, 12, 13, 11))                                  # Sun 12/13 = day 5
    check("day 5 on a Sunday: waits for Monday", len(GMAIL.sent) == 1)
    run(pt(2026, 12, 14, 9, 0))                                # Mon 9:00 AM
    check("Monday 9 AM: follow-up 2", len(GMAIL.sent) == 2 and "Checking in again" in GMAIL.sent[1]["body"])
    GMAIL.agent_replies(tid, pt(2026, 12, 15, 14))
    ev = run(pt(2026, 12, 18, 10))                             # day 10
    o = offer_row()
    check("the agent replied → stopped, no third follow-up", o.status == "replied" and len(GMAIL.sent) == 2, ev)
    check("card says so", do.status_label(o).endswith("agent replied 12/15 — follow-ups stopped"), do.status_label(o))
    check("sheet: Agent Replied date", any(f.get("Agent Replied") == "12/15/2026" for a, f in SHEET_UPDATES))


def fresh_offer(address, sent_at):
    db = get_session()
    try:
        o = DirectOffer(address_key=do.property_key(address), address=address, offer=300000, agent_name="Ann Agent",
                        agent_email="ann@agent.com", subject=f"Cash Offer – {address}", gmail_thread_id="T-" + address,
                        gmail_draft_id="D", status="sent", sent_at=sent_at, followups_sent=0)
        db.add(o); db.commit(); db.refresh(o); db.expunge(o)
        GMAIL.threads["T-" + address] = [{"id": "s", "labels": ["SENT"], "from": OWNER, "to": "ann@agent.com",
                                          "subject": o.subject, "message_id": "<s@x>", "references": "", "date_ms": 1}]
        return o
    finally:
        db.close()


def status_of(oid):
    db = get_session()
    try:
        return db.get(DirectOffer, oid)
    finally:
        db.close()


def test_stops():
    print("\n=== Stopping ===")
    a = fresh_offer("10 Pending Ln, Fresno, CA 93702", pt(2026, 12, 1, 10))
    LISTING["status"] = "pending"
    run(pt(2026, 12, 3, 10))
    s = status_of(a.id)
    check("listing went pending → stopped, nothing sent",
          s.status == "stopped" and s.stop_reason == "listing is pending"
          and not any(x["thread"] == "T-" + a.address for x in GMAIL.sent), (s.status, s.stop_reason))
    LISTING["status"] = "for-sale"

    b = fresh_offer("11 Stop Rd, Fresno, CA 93702", pt(2026, 12, 1, 10))
    r = client.post(f"/api/direct/{b.id}/stop")
    check("Stop follow-ups button → stopped by you", r.status_code == 200 and status_of(b.id).status == "stopped"
          and "stopped (by you)" in r.get_json()["direct"]["label"], r.get_json())
    run(pt(2026, 12, 4, 10))
    check("…and nothing is sent afterwards", not any(x["thread"] == "T-" + b.address for x in GMAIL.sent))

    c = fresh_offer("12 Three Ct, Fresno, CA 93702", pt(2026, 12, 1, 10))   # Tue
    for day in (pt(2026, 12, 3, 10), pt(2026, 12, 7, 10), pt(2026, 12, 11, 10), pt(2026, 12, 14, 10), pt(2026, 12, 21, 10)):
        run(day)
    mine = [x for x in GMAIL.sent if x["thread"] == "T-" + c.address]
    check("no reply: exactly three follow-ups (day 2, 5, 10), then done",
          len(mine) == 3 and status_of(c.id).status == "done" and "One last follow-up" in mine[-1]["body"], len(mine))

    d = fresh_offer("13 Gap St, Fresno, CA 93702", pt(2026, 11, 20, 10))     # worker was down: all three overdue
    run(pt(2026, 12, 8, 10)); run(pt(2026, 12, 8, 11)); run(pt(2026, 12, 8, 15))
    mine = [x for x in GMAIL.sent if x["thread"] == "T-" + d.address]
    check("overdue after downtime: one follow-up per day, never back to back", len(mine) == 1, len(mine))

    e_addr = "14 Gone Draft, Fresno, CA 93702"
    db = get_session()
    e = DirectOffer(address_key=do.property_key(e_addr), address=e_addr, offer=1, gmail_thread_id="T-gone",
                    gmail_draft_id="D-gone", status="draft")
    db.add(e); db.commit(); eid = e.id; db.close()
    run(pt(2026, 12, 8, 10))
    check("draft deleted without sending → 'Draft deleted — not sent'", status_of(eid).status == "draft_deleted")


def test_worker_hook():
    print("\n=== Worker ===")
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")).read()
    check("worker runs it every 15 minutes, only when Gmail is connected",
          "schedule.every(15).minutes.do(run_direct_followups)" in src and 'os.getenv("GMAIL_OAUTH_JSON")' in src)
    check("next follow-up date: a Sunday due date shows Monday; 6 PM shows next day",
          do.next_send_time(pt(2026, 12, 20, 10)) == pt(2026, 12, 21, 9) and do.next_send_time(pt(2026, 12, 15, 18)) == pt(2026, 12, 16, 9)
          and do.next_send_time(pt(2026, 12, 15, 7)) == pt(2026, 12, 15, 9) and do.next_send_time(pt(2026, 12, 15, 11)) == pt(2026, 12, 15, 11))
    check("send window: Mon–Fri 9–5 Pacific",
          do.in_send_window(pt(2026, 12, 8, 9)) and do.in_send_window(pt(2026, 12, 8, 16, 59))
          and not do.in_send_window(pt(2026, 12, 8, 17)) and not do.in_send_window(pt(2026, 12, 12, 11)))


if __name__ == "__main__":
    test_text()
    test_prepare_and_draft()
    test_followups()
    test_stops()
    test_worker_hook()
    print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
    sys.stdout.flush()
    os._exit(1 if FAILS else 0)
