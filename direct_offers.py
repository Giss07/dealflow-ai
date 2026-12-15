"""
Direct offers: the owner emails a listing agent herself — never through the
agent who runs the offer tracker (Natalie). Her tracker, reminders and task
board are never read for writing or touched here.

  Email Agent (card)  → Gmail DRAFT "Cash Offer – <address>" in her Gmail +
                        a row in her own "My Direct Offers" sheet
  she presses Send    → the worker notices (thread has a SENT message)
  day 2 / 5 / 10      → short replies in the same thread, Mon–Fri 9 AM–5 PM
                        Pacific only
  stop                → the agent replies, the listing goes pending / sold,
                        she presses Stop follow-ups, or after the third one

State lives in direct_offers (Postgres); the sheet is her record and is kept in
step (Sent Date, Status, Emailed Date, Follow-up Status, Agent Replied).

Env: DIRECT_OFFERS_SHEET_ID (the sheet `direct_setup.py create-sheet` made),
     GMAIL_OAUTH_JSON (gmail_user.py).
"""

import json
import logging
import os
import re
from datetime import datetime, timedelta

import pytz

logger = logging.getLogger(__name__)
PT = pytz.timezone("America/Los_Angeles")

FOLLOWUP_DAYS = (2, 5, 10)          # after the day she sent it
MIN_GAP = timedelta(hours=20)       # never two follow-ups back to back (e.g. after downtime)
REPLY_WATCH = timedelta(days=30)    # keep watching for a reply this long after sending
SHEET_TITLE = "My Direct Offers"

TRACKER_HEADER = ["Date Entered", "Lead Source", "Address", "ARV", "Purchase Contract Price",
                  "Renovation Estimate", "Closing Date", "Inspection", "EMD", "Sent Date",
                  "Status (/Accepted/Rejected/Counter)", "Counter Price", "Counter Date", "Notes",
                  "Anchor Comp", "Comp #2", "Comp #3", "ARV Support", "Photos", "Alert Sent",
                  "HUD Case #", "Revised Max"]
EXTRA_HEADER = ["Agent Name", "Agent Email", "Agent Phone", "Emailed Date", "Follow-up Status", "Agent Replied"]
HEADER = TRACKER_HEADER + EXTRA_HEADER
COL = {name: i for i, name in enumerate(HEADER)}
LEAD_SOURCE = "Direct"


# ── Settings (name, phone, proof of funds) ────────────────────────────

def get_setting(key, default=""):
    from database import AppSetting, get_session
    db = get_session()
    try:
        row = db.get(AppSetting, key)
        return row.value if row and row.value is not None else default
    finally:
        db.close()


def set_setting(key, value):
    from database import AppSetting, get_session
    db = get_session()
    try:
        row = db.get(AppSetting, key) or AppSetting(key=key)
        row.value, row.updated_at = value, datetime.utcnow()
        db.merge(row)
        db.commit()
    finally:
        db.close()


def proof_of_funds():
    """(filename, bytes, content type) or None."""
    from database import StoredFile, get_session
    db = get_session()
    try:
        f = db.get(StoredFile, "pof")
        return (f.filename, f.data, f.content_type or "application/pdf") if f and f.data else None
    finally:
        db.close()


def owner():
    """Signature: name and email (no phone — owner's choice, 2026-12-15)."""
    return {"name": get_setting("direct_name", "Gissel"),
            "email": get_setting("direct_email", os.getenv("ALERT_EMAIL", "gescobarrei@gmail.com"))}


# ── Agent and email text ──────────────────────────────────────────────

def agent_info(address):
    """Listing agent from Zillow's listing: {name, email, phone, brokerage, license}."""
    import mcp_server
    d = mcp_server._detail_cached(address) or {}
    a = d.get("attributionInfo") or {}
    return {"name": (a.get("agentName") or "").strip(), "email": (a.get("agentEmail") or "").strip(),
            "phone": (a.get("agentPhoneNumber") or a.get("brokerPhoneNumber") or "").strip(),
            "brokerage": (a.get("brokerName") or d.get("brokerageName") or "").strip(),
            "license": (a.get("agentLicenseNumber") or "").strip()}


def first_name(full):
    words = [w for w in re.split(r"\s+", (full or "").strip()) if w]
    return words[0].title() if words else ""


def money(v):
    return f"${v:,.0f}"


def default_subject(address):
    return f"Cash Offer – {address}"


# Proof of funds is off for now (owner, 2026-12-15): never attached or mentioned.
# The upload on Settings stays, ready for when it's turned back on.
POF_ENABLED = False


def default_body(address, offer, agent_name, me, attach_pof=False):
    """The first email: short and friendly, every term on its own line."""
    hi = f"Hi {first_name(agent_name)}," if first_name(agent_name) else "Hello,"
    lines = [hi, "",
             f"I'd like to make a cash offer on {address}:", "",
             f"• Price: {money(offer)}, all cash",
             "• No financing or appraisal contingency",
             "• Close of escrow in 14 days, or on your seller's timeline",
             "• 7-day inspection period",
             f"• 1% EMD ({money(round(offer * 0.01))})",
             "• As-is: the seller doesn't need to make any repairs or clean out the property", ""]
    if attach_pof and POF_ENABLED:
        lines += ["Proof of funds is attached.", ""]
    lines += ["You're welcome to represent me on this, or I can bring my own agent, "
              "whichever works best for you and your seller.", "",
              "Is there anything that would make this work better for your seller, like timing or price?", "",
              "Thank you,", me["name"]]
    if me.get("email"):
        lines.append(me["email"])
    return "\n".join(lines)


def followup_body(n, o, agent_name, me):
    """Follow-up n (1, 2, 3) for DirectOffer o — short and polite."""
    hi = f"Hi {first_name(agent_name)}," if first_name(agent_name) else "Hello,"
    street = o.address.split(",")[0]
    text = {
        1: f"Just following up on my cash offer of {money(o.offer)} for {street}. "
           f"I can close in 14 days or on your seller's timeline. Happy to answer any questions.",
        2: f"Checking in again on my offer for {street}. Is the seller open to it, "
           f"or is there a price that would work?",
        3: f"One last follow-up on {street}: my cash offer of {money(o.offer)} still "
           f"stands if the seller would like to move forward.",
    }[n]
    sign = "\n".join(x for x in ("Thank you,", me["name"], me.get("email")) if x)
    return f"{hi}\n\n{text}\n\n{sign}"


# ── Status text (card + sheet) ────────────────────────────────────────

def _md(dt_utc):
    d = pytz.utc.localize(dt_utc).astimezone(PT)
    return f"{d.month}/{d.day}"


def next_followup_due(o):
    if o.status != "sent" or o.followups_sent >= len(FOLLOWUP_DAYS) or not o.sent_at:
        return None
    return o.sent_at + timedelta(days=FOLLOWUP_DAYS[o.followups_sent])


def next_send_time(due_utc):
    """When a follow-up due at due_utc actually goes out: then, if inside the
    Mon–Fri 9–5 Pacific window, else the next weekday at 9 AM."""
    p = pytz.utc.localize(due_utc).astimezone(PT)
    if p.weekday() < 5 and 9 <= p.hour < 17:
        return due_utc
    day = p.date() + timedelta(days=0 if p.hour < 9 else 1)
    while day.weekday() >= 5:
        day += timedelta(days=1)
    start = PT.localize(datetime(day.year, day.month, day.day, 9))
    return start.astimezone(pytz.utc).replace(tzinfo=None)


def status_label(o):
    who = o.agent_name or o.agent_email or "the agent"
    if o.status == "draft":
        return "Draft in Gmail — not sent yet"
    if o.status == "draft_deleted":
        return "Draft deleted — not sent"
    emailed = f"Emailed {_md(o.sent_at)} to {who}" if o.sent_at else f"Emailed to {who}"
    if o.status == "replied":
        return f"{emailed} · agent replied {_md(o.replied_at)} — follow-ups stopped"
    if o.status == "stopped":
        return f"{emailed} · follow-ups stopped ({o.stop_reason})"
    if o.status == "done":
        return f"{emailed} · all {len(FOLLOWUP_DAYS)} follow-ups sent, no reply yet"
    due = next_followup_due(o)
    sent = f"{o.followups_sent} of {len(FOLLOWUP_DAYS)} follow-ups sent"
    return f"{emailed} · {sent}" + (f", next {_md(next_send_time(due))}" if due else "")


def followup_status(o):
    """Short text for the sheet's Follow-up Status column."""
    return {"draft": "Draft — not sent", "draft_deleted": "Draft deleted", "replied": "Stopped — agent replied",
            "done": f"Done — {len(FOLLOWUP_DAYS)} follow-ups sent",
            "stopped": f"Stopped — {o.stop_reason}"}.get(
        o.status, f"{o.followups_sent} of {len(FOLLOWUP_DAYS)} sent" +
        (f", next {_md(next_send_time(next_followup_due(o)))}" if next_followup_due(o) else ""))


def card_info(o):
    return {"id": o.id, "status": o.status, "label": status_label(o), "agent": o.agent_name or o.agent_email,
            "can_stop": o.status == "sent",
            "draft_url": (f"https://mail.google.com/mail/u/0/#drafts" if o.status == "draft" else
                          f"https://mail.google.com/mail/u/0/#all/{o.gmail_thread_id}" if o.gmail_thread_id else None)}


def latest_for(address):
    """The newest DirectOffer for this property, or None."""
    from database import DirectOffer, get_session
    key = property_key(address)
    db = get_session()
    try:
        return (db.query(DirectOffer).filter(DirectOffer.address_key == key)
                .order_by(DirectOffer.id.desc()).first())
    finally:
        db.close()


def annotate(cards):
    """card['direct'] = card_info for properties emailed directly (one query)."""
    from database import DirectOffer, get_session
    db = get_session()
    try:
        latest = {}
        for o in db.query(DirectOffer).order_by(DirectOffer.id).all():
            latest[o.address_key] = o
        for c in cards:
            o = latest.get(property_key(c.get("address", "")))
            c["direct"] = card_info(o) if o else None
    finally:
        db.close()
    return cards


def property_key(address):
    import tracker_sheet as ts
    street, z, _ = ts.address_key(address)
    return f"{street}|{z}"


# ── The "My Direct Offers" sheet (service account) ────────────────────

def sheet_id():
    return os.getenv("DIRECT_OFFERS_SHEET_ID", "")


def _session():
    import dealflow_updater as du
    from google.auth.transport.requests import AuthorizedSession
    creds = du._load_credentials(["https://www.googleapis.com/auth/spreadsheets"])
    return AuthorizedSession(creds), f"https://sheets.googleapis.com/v4/spreadsheets/{sheet_id()}"


def _check(resp):
    if resp.status_code >= 400:
        raise RuntimeError(f"Sheets API {resp.status_code}: {resp.text[:300]}")
    return resp.json()


def _col(i):
    s = ""
    i += 1
    while i:
        i, r = divmod(i - 1, 26)
        s = chr(65 + r) + s
    return s


def _link(url, text):
    t = str(text).replace('"', '""')
    return f'=HYPERLINK("{url}", "{t}")' if url else text


def sheet_row(o, card):
    """The row for a new direct offer, in HEADER order."""
    row = [""] * len(HEADER)
    today = datetime.now(PT).strftime("%m/%d/%Y")
    comps = card.get("tracker_comps") or []
    by = {c["address"]: c for c in card.get("comps", []) + card.get("excluded_comps", [])}
    row[COL["Date Entered"]] = today
    row[COL["Lead Source"]] = LEAD_SOURCE
    row[COL["Address"]] = _link(o.zillow_url, o.address)
    row[COL["ARV"]] = round(o.arv) if o.arv else ""
    row[COL["Purchase Contract Price"]] = round(o.offer)
    row[COL["Renovation Estimate"]] = round(o.rehab) if o.rehab else ""
    row[COL["Closing Date"]] = "10 Days"
    row[COL["Inspection"]] = "3 Days"
    row[COL["EMD"]] = "1%"
    row[COL["Status (/Accepted/Rejected/Counter)"]] = "Draft"
    for name, a in zip(("Anchor Comp", "Comp #2", "Comp #3"), comps[:3]):
        row[COL[name]] = _link((by.get(a) or {}).get("url"), a.split(",")[0])
    row[COL["Agent Name"]] = o.agent_name or ""
    row[COL["Agent Email"]] = o.agent_email or ""
    row[COL["Agent Phone"]] = o.agent_phone or ""
    row[COL["Follow-up Status"]] = followup_status(o)
    return row


def append_sheet_row(row):
    s, base = _session()
    col_c = _check(s.get(f"{base}/values/Direct_Offers!C1:C", params={"majorDimension": "COLUMNS"})).get("values", [[]])
    col_c = col_c[0] if col_c else []
    target = max([i + 1 for i, v in enumerate(col_c) if str(v).strip()] or [1]) + 1
    _check(s.put(f"{base}/values/Direct_Offers!A{target}", params={"valueInputOption": "USER_ENTERED"},
                 json={"values": [row]}))
    return target


def update_sheet(o, **fields):
    """Set columns (by header name) on the property's row; finds the row by address."""
    import tracker_sheet as ts
    if not sheet_id():
        return
    s, base = _session()
    col_c = _check(s.get(f"{base}/values/Direct_Offers!C1:C", params={"majorDimension": "COLUMNS"})).get("values", [[]])
    col_c = col_c[0] if col_c else []
    rows = [i + 1 for i, v in enumerate(col_c) if i > 0 and ts.same_property(v, o.address)]
    if not rows:
        logger.warning(f"[direct] {o.address} not found in {SHEET_TITLE} — sheet not updated")
        return
    row = rows[-1]
    data = [{"range": f"Direct_Offers!{_col(COL[name])}{row}", "values": [[value]]} for name, value in fields.items()]
    _check(s.post(f"{base}/values:batchUpdate", json={"valueInputOption": "USER_ENTERED", "data": data}))


# ── Creating the draft ────────────────────────────────────────────────

def create(card, to, subject, body, offer, attach_pof, agent, gmail=None):
    """Gmail draft + DirectOffer row + sheet row. → DirectOffer."""
    from database import DirectOffer, get_session
    gmail = gmail or __import__("gmail_user")
    attachment = proof_of_funds() if (attach_pof and POF_ENABLED) else None
    if attach_pof and POF_ENABLED and not attachment:
        raise ValueError("No proof of funds uploaded yet — add it in Settings")
    d = gmail.create_draft(to, subject, body, attachment)
    o = DirectOffer(address_key=property_key(card["address"]), address=card["address"], zip_code=card.get("zip"),
                    zillow_url=card.get("zillow_url"), offer=offer, arv=card.get("arv"), rehab=card.get("rehab"),
                    agent_name=agent.get("name"), agent_email=to, agent_phone=agent.get("phone"),
                    agent_brokerage=agent.get("brokerage"), subject=subject, body=body,
                    attached_pof=bool(attachment), gmail_draft_id=d["draft_id"], gmail_thread_id=d["thread_id"],
                    status="draft")
    db = get_session()
    try:
        db.add(o)
        db.commit()
        db.refresh(o)
        db.expunge(o)
    finally:
        db.close()
    if sheet_id():
        try:
            append_sheet_row(sheet_row(o, card))
        except Exception as e:                       # the draft exists; the sheet catches up on the next status change
            logger.error(f"[direct] sheet row for {o.address} not written: {e}")
    logger.info(f"[direct] draft created for {o.address} → {to}")
    return o, d["url"]


def stop(offer_id, reason="by you"):
    from database import DirectOffer, get_session
    db = get_session()
    try:
        o = db.get(DirectOffer, offer_id)
        if not o:
            return None
        if o.status in ("sent", "draft"):
            o.status, o.stop_reason, o.updated_at = "stopped", reason, datetime.utcnow()
            db.commit()
            _sync_sheet(o)
        db.refresh(o)
        db.expunge(o)
        return o
    finally:
        db.close()


def _sync_sheet(o, **extra):
    try:
        update_sheet(o, **{"Follow-up Status": followup_status(o), **extra})
    except Exception as e:
        logger.error(f"[direct] sheet update for {o.address} failed: {e}")


# ── The worker's pass (every 15 minutes) ─────────────────────────────

def in_send_window(now_utc):
    p = pytz.utc.localize(now_utc).astimezone(PT)
    return p.weekday() < 5 and 9 <= p.hour < 17


def run(now=None, gmail=None, check_listing=None):
    """Notice sent drafts, agent replies and pending / sold listings, and send
    the follow-ups that are due (only inside the Mon–Fri 9–5 window).
    Returns a list of what happened."""
    from database import DirectOffer, get_session, init_db
    init_db()
    gmail = gmail or __import__("gmail_user")
    if check_listing is None:
        import agent_followup
        check_listing = agent_followup.check_listing
    now = now or datetime.utcnow()
    events = []
    db = get_session()
    try:
        active = db.query(DirectOffer).filter(DirectOffer.status.in_(("draft", "sent", "done"))).all()
        if not active:
            return events
        me_addr = gmail.owner_address()
        me = owner()
        for o in active:
            if o.status == "done" and o.sent_at and now - o.sent_at > REPLY_WATCH:
                continue
            msgs = gmail.thread(o.gmail_thread_id)
            if o.status == "draft":
                sent = gmail.sent_messages(msgs)
                if sent:
                    o.status = "sent"
                    o.sent_at = datetime.utcfromtimestamp(sent[0]["date_ms"] / 1000)
                    o.updated_at = now
                    db.commit()
                    events.append(f"sent: {o.address}")
                    _sync_sheet(o, **{"Sent Date": pytz.utc.localize(o.sent_at).astimezone(PT).strftime("%m/%d/%Y"),
                                      "Emailed Date": pytz.utc.localize(o.sent_at).astimezone(PT).strftime("%m/%d/%Y"),
                                      "Status (/Accepted/Rejected/Counter)": "Sent"})
                elif not gmail.draft_exists(o.gmail_draft_id):
                    o.status, o.updated_at = "draft_deleted", now
                    db.commit()
                    events.append(f"draft deleted: {o.address}")
                    _sync_sheet(o)
                continue
            # sent / done: has the agent answered?
            replies = [m for m in gmail.replies_from_others(msgs, me_addr)
                       if not o.sent_at or m["date_ms"] / 1000 >= o.sent_at.replace(tzinfo=pytz.utc).timestamp() - 60]
            if replies:
                o.status = "replied"
                o.replied_at = datetime.utcfromtimestamp(replies[0]["date_ms"] / 1000)
                o.updated_at = now
                db.commit()
                events.append(f"agent replied: {o.address}")
                _sync_sheet(o, **{"Agent Replied": pytz.utc.localize(o.replied_at).astimezone(PT).strftime("%m/%d/%Y")})
                continue
            if o.status != "sent" or not in_send_window(now):
                continue
            # once a day: is it still for sale?
            if not o.listing_checked_at or now - o.listing_checked_at > timedelta(hours=20):
                listing = check_listing(o.address)
                o.listing_checked_at = now
                db.commit()
                if listing.get("status") in ("pending", "sold"):
                    o.status, o.stop_reason, o.updated_at = "stopped", f"listing is {listing['status']}", now
                    db.commit()
                    events.append(f"stopped, {listing['status']}: {o.address}")
                    _sync_sheet(o)
                    continue
            due = next_followup_due(o)
            if due and now >= due and (not o.last_followup_at or now - o.last_followup_at >= MIN_GAP):
                n = o.followups_sent + 1
                gmail.reply_in_thread(o.gmail_thread_id, o.agent_email, o.subject,
                                      followup_body(n, o, o.agent_name, me), msgs)
                o.followups_sent, o.last_followup_at, o.updated_at = n, now, now
                if n >= len(FOLLOWUP_DAYS):
                    o.status = "done"
                db.commit()
                events.append(f"follow-up {n}: {o.address}")
                logger.info(f"[direct] follow-up {n} sent for {o.address} → {o.agent_email}")
                _sync_sheet(o)
    finally:
        db.close()
    if events:
        logger.info(f"[DIRECT_FOLLOWUPS] {'; '.join(events)}")
    return events
