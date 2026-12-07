"""
Agent follow-up reminders (agent_followup.py): which rows qualify, the email
wording, once-then-once-more-then-stop, pending / sold alerts, and that the
sheet is never written.

Run: python test_agent_followup.py   (no network: sheet, Zillow and Resend are stubbed)
"""

import os
import sys
import tempfile
from datetime import date, datetime, timedelta

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'followup.db')}"

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


import agent_followup as af                     # noqa: E402
from database import FollowupReminder, get_session, init_db   # noqa: E402

init_db()
TODAY = date(2026, 11, 30)
HEADER = ["", "Lead Source", "Address", "ARV", "Purchase Contract Price", "Renovation Estimate", "Closing Date",
          "Inspection", "EMD", "Sent Date", "Status (/Accepted/Rejected/Counter)"]


def row(lead, address, offer, sent, status):
    return ["", lead, address, "", offer, "", "", "", "", sent, status]


VALUES = [HEADER,
          row("Other", "4151 E Nevada Ave, Fresno, CA 93702", "160,000", "11/10/2026", "Sent"),     # 2: 20 days → yes
          row("Other", "4762 E Lowe Ave, Fresno, CA 93702", "200,00", "11/17/2026", "Sent"),        # 3: 13 days → no
          row("Other", "1 Pend Ln, Riverside, CA 92505", "415,000", "11/1/2026", "Sent"),           # 4: 29 days → yes
          row("HUD", "2 Hud St, Colton, CA 92324", "147,000", "6/3/2026", "Sent"),                  # 5: HUD → no
          row("Other", "3 Counter Ct, Stockton, CA 95202", "330,000", "6/15/2026", "Counter"),      # 6: Counter → no
          row("Other", "4 Gone Rd, Redding, CA 96001", "218,000", "10/15/2026", "Sent"),            # 7: 46 days → yes
          row("Other", "5 Typo Way, Visalia, CA 93277", "200,00", "11/16/2026", "Sent"),            # 8: exactly 14 → yes
          row("Other", "6 Nodate Dr, Banning, CA 92220", "260,000", "", "Sent"),                    # 9: no date → no
          row("Other", "7 Lookup Err, Fresno, CA 93703", "165,000", "10/1/2026", "Sent "),          # 10: exactly 60 days, "Sent " (trailing space) → yes
          row("Other", "8 Old Ave, Fresno, CA 93702", "150,000", "9/30/2026", "Sent"),              # 11: 61 days → no
          row("Other", "3666 Ada Ct, Riverside, CA 92505", "415,000", "12/30/2025", "Sent"),        # 12: 335 days → no
          row("Other", "13 Never Ln, Fresno, CA 93702", "150,000", "11/10/2026", "Do Not Resubmit")]  # 13: no
LINKS = {2: "https://www.zillow.com/homedetails/4151-E-Nevada/1_zpid/"}

ZILLOW = {}            # address → check_listing result
CHECKED = []
SENT = []
af.check_listing = lambda a: CHECKED.append(a) or ZILLOW.get(a, {"found": False})
send_ok = {"ok": True}


def fake_send(to, subject, html, plain, cc, reply_to):
    SENT.append({"to": to, "subject": subject, "plain": plain, "cc": cc, "reply_to": reply_to, "html": html})
    return (True, None) if send_ok["ok"] else (False, "HTTP 500")


def run(day):
    CHECKED.clear()
    SENT.clear()
    # run() stamps each email with datetime.utcnow(): move that clock to `day`
    real = af.datetime

    class Clock(real):
        @classmethod
        def utcnow(cls):
            return datetime(day.year, day.month, day.day, 17, 0)
    af.datetime = Clock
    try:
        return af.run(agent_to="natalie@example.com", cc=["owner@example.com"], today=day,
                      send=fake_send, values=VALUES, links=LINKS)
    finally:
        af.datetime = real


def test_parsing():
    print("\n=== Parsing ===")
    check("money: '415,000' → 415000", af.parse_money("415,000") == 415_000)
    check("money: '$310000' → 310000", af.parse_money("$310000") == 310_000)
    check("money: a typo '200,00' → None (never a wrong number)", af.parse_money("200,00") is None)
    check("date m/d/yyyy", af.parse_sent_date("11/10/2026") == date(2026, 11, 10))
    check("address with a unit → street+city and ZIP",
          af.split_address("1735 E Washington St APT B28, Colton, CA 92324") == ("1735 E Washington St APT B28, Colton", "92324"))
    check("address without a ZIP", af.split_address("8 W Willow St, Stockton, CA") == ("8 W Willow St, Stockton", ""))


def test_qualifying():
    print("\n=== Which rows qualify ===")
    rows = [r["row"] for r in af.qualifying_rows(VALUES, LINKS, TODAY)]
    check("Other + Sent + 14 to 60 days old only (both ends count; a trailing space still counts; "
          "Do Not Resubmit never)",
          rows == [2, 4, 7, 8, 10], rows)
    q = af.qualifying_rows(VALUES, LINKS, TODAY)[0]
    check("carries the sent date as typed, the offer and the sheet link",
          q["sent_text"] == "11/10/2026" and q["offer"] == 160_000 and q["link"] == LINKS[2] and q["days"] == 20)


def test_flow():
    print("\n=== Day 1 ===")
    ZILLOW.update({
        "4151 E Nevada Ave, Fresno, CA 93702": {"found": True, "status": "for-sale", "price": 175_000, "days": 48,
                                               "url": "https://www.zillow.com/homedetails/nevada/9_zpid/"},
        "1 Pend Ln, Riverside, CA 92505": {"found": True, "status": "pending", "price": 430_000, "days": 90},
        "4 Gone Rd, Redding, CA 96001": {"found": True, "status": "off-market", "price": None, "days": None},
        "5 Typo Way, Visalia, CA 93277": {"found": True, "status": "for-sale", "price": 229_000, "days": 30, "url": ""},
    })
    rep = run(TODAY)
    agent = [s for s in SENT if s["to"] == ["natalie@example.com"]]
    check("two agent emails, one per property", len(agent) == 2, [s["subject"] for s in SENT])
    a = agent[0]
    check("subject", a["subject"] == "Please follow up – 4151 E Nevada Ave, Fresno, CA 93702", a["subject"])
    expected = ("Hi Natalie,\n\nwe sent an offer on 4151 E Nevada Ave, Fresno, CA 93702 on 11/10/2026 for $160,000. "
                "It's still listed for sale at $175,000 (48 days on market). Can you please follow up with the listing agent?"
                "\n\nThanks,\nGissel\n\nhttps://www.zillow.com/homedetails/nevada/9_zpid/")
    check("body is the owner's wording, with the Zillow link", a["plain"] == expected, a["plain"])
    check("cc the owner, replies go to the owner", a["cc"] == ["owner@example.com"] and a["reply_to"] == af.OWNER_EMAIL)
    typo = agent[1]
    check("an odd offer cell is quoted as typed", "for $200,00." in typo["plain"], typo["plain"][:120])
    check("no Zillow url from the lookup → the sheet's link (none here) → no link line",
          typo["plain"].endswith("Thanks,\nGissel"))
    owner = [s for s in SENT if s["to"] == [af.OWNER_EMAIL]]
    check("pending → a short alert to the owner, not the agent",
          len(owner) == 1 and owner[0]["subject"] == "1 Pend Ln, Riverside, CA 92505 is now pending" and owner[0]["cc"] == [])
    check("off-market → nothing sent", not any("Gone Rd" in s["subject"] for s in SENT)
          and next(r for r in rep if r["row"] == 7)["action"] == "nothing sent")
    check("not found on Zillow → nothing sent", next(r for r in rep if r["row"] == 10)["action"] == "nothing sent")
    db = get_session()
    logged = db.query(FollowupReminder).count()
    db.close()
    check("each email logged", logged == 3, logged)

    print("\n=== Day 2: nothing new ===")
    run(TODAY + timedelta(days=1))
    check("no repeats the next day", SENT == [], [s["subject"] for s in SENT])
    check("for-sale ones aren't even looked up until 14 days after the reminder",
          "4151 E Nevada Ave, Fresno, CA 93702" not in CHECKED, CHECKED)

    print("\n=== Day 15: still for sale → one more; pending → sold ===")
    ZILLOW["1 Pend Ln, Riverside, CA 92505"] = {"found": True, "status": "sold", "price": 430_000, "days": None}
    run(TODAY + timedelta(days=14))
    subjects = [s["subject"] for s in SENT]
    check("second reminder to the agent for each still-for-sale property",
          subjects.count("Please follow up – 4151 E Nevada Ave, Fresno, CA 93702") == 1
          and subjects.count("Please follow up – 5 Typo Way, Visalia, CA 93277") == 1, subjects)
    check("pending → sold: one 'now sold' alert", "1 Pend Ln, Riverside, CA 92505 is now sold" in subjects)

    print("\n=== Day 29: stop ===")
    run(TODAY + timedelta(days=28))
    check("no third reminder", not any(s["to"] == ["natalie@example.com"] for s in SENT), [s["subject"] for s in SENT])
    check("and no more lookups for them", "4151 E Nevada Ave, Fresno, CA 93702" not in CHECKED)
    check("sold alert not repeated", not any("is now sold" in s["subject"] for s in SENT))


def test_failed_send_retries():
    print("\n=== A failed send is tried again the next day ===")
    global VALUES
    saved = VALUES
    VALUES = [HEADER, row("Other", "9 Retry St, Fresno, CA 93702", "100,000", "10/15/2026", "Sent")]
    ZILLOW["9 Retry St, Fresno, CA 93702"] = {"found": True, "status": "for-sale", "price": 120_000, "days": 70, "url": ""}
    try:
        send_ok["ok"] = False
        rep = run(TODAY)
        check("failure is logged as failed", "FAILED" in rep[0]["detail"])
        send_ok["ok"] = True
        rep = run(TODAY + timedelta(days=1))
        check("next day it is sent as reminder #1", rep[0]["action"] == "reminder #1 to agent" and len(SENT) == 1, rep[0])
    finally:
        VALUES = saved


def test_read_only_and_worker():
    print("\n=== Read-only, worker hook ===")
    src = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "agent_followup.py")).read()
    check("never writes the sheet", not any(w in src for w in ("batchUpdate", "update_cell", "values:append", ".put(", "add_property")))
    wsrc = open(os.path.join(os.path.dirname(os.path.abspath(__file__)), "worker.py")).read()
    check("worker runs it at 9 AM Pacific (16:00 and 17:00 UTC, hour gate)",
          'at("16:00").do(run_agent_followups)' in wsrc and 'at("17:00").do(run_agent_followups)' in wsrc
          and "def run_agent_followups" in wsrc)


if __name__ == "__main__":
    test_parsing()
    test_qualifying()
    test_flow()
    test_failed_send_retries()
    test_read_only_and_worker()
    print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
    sys.stdout.flush()
    os._exit(1 if FAILS else 0)
