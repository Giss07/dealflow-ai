"""
Daily follow-up reminders for the agent (worker, 9 AM Pacific).

Tracker rows with Lead Source "Other", Status still "Sent" and a Sent Date 14
to 60 days ago (older offers are ignored) are checked on Zillow (mcp_server.check_mls_status):

  for sale        → one email to the agent per property, cc the owner, reply-to
                    the owner: "Please follow up – <address>". One more 14 days
                    later if it is still for sale, then no more.
  pending / sold  → no email to the agent; a short alert to the owner instead
                    ("<address> is now pending"), once per status.
  off-market / not found / lookup error → nothing sent; logged.

Read-only on the sheet. Every email is logged in followup_reminders (see
/followups) and as [FOLLOWUP] lines in the worker log.

Env: AGENT_FOLLOWUP_TO (default natalietheinvestor@gmail.com),
     ALERT_EMAIL (the owner: cc, reply-to, and pending / sold alerts).
"""

import html
import json
import logging
import os
import re
from datetime import date, datetime, timedelta

logger = logging.getLogger(__name__)

AGENT_EMAIL = os.getenv("AGENT_FOLLOWUP_TO", "natalietheinvestor@gmail.com")
OWNER_EMAIL = os.getenv("ALERT_EMAIL", "gescobarrei@gmail.com")
AGENT_NAME = "Natalie"
OWNER_NAME = "Gissel"

LEAD_SOURCE = "Other"
WAITING_STATUS = "Sent"
FIRST_AFTER_DAYS = 14          # after the Sent Date
MAX_AGE_DAYS = 60              # older offers are ignored (owner's rule, 2026-11-30)
SECOND_AFTER_DAYS = 14         # after the first reminder
MAX_AGENT_REMINDERS = 2

# Columns (0-based) of the tracker's first tab.
COL_LEAD, COL_ADDRESS, COL_OFFER, COL_SENT, COL_STATUS = 1, 2, 4, 9, 10


# ── Sheet ─────────────────────────────────────────────────────────────

def parse_sent_date(text):
    for fmt in ("%m/%d/%Y", "%m/%d/%y", "%Y-%m-%d"):
        try:
            return datetime.strptime(str(text).strip(), fmt).date()
        except ValueError:
            pass
    return None


def parse_money(text):
    """'415,000' / '$310000' → 415000.0; None when the cell isn't a clean
    amount (e.g. '200,00'), so the email never states a wrong number."""
    t = str(text or "").strip().replace("$", "").replace(" ", "")
    if re.fullmatch(r"\d{1,3}(,\d{3})+(\.\d+)?|\d+(\.\d+)?", t):
        return float(t.replace(",", ""))
    return None


def qualifying_rows(values, links=None, today=None):
    """Rows due a look: [{row, address, sent_date, sent_text, offer, offer_text, days, link}].

    values: the tab's A1:Q values (header row first); links: {row: hyperlink}
    from column C."""
    today = today or date.today()
    out = []
    g = lambda r, i: str(r[i]).strip() if len(r) > i and r[i] is not None else ""
    for n, r in enumerate(values[1:], 2):
        if g(r, COL_LEAD) != LEAD_SOURCE or g(r, COL_STATUS) != WAITING_STATUS:
            continue
        sent = parse_sent_date(g(r, COL_SENT))
        if not sent or not (FIRST_AFTER_DAYS <= (today - sent).days <= MAX_AGE_DAYS):
            continue
        address = " ".join(g(r, COL_ADDRESS).replace("\n", ", ").split())
        if not address:
            continue
        out.append({"row": n, "address": address, "sent_date": sent, "sent_text": g(r, COL_SENT),
                    "offer": parse_money(g(r, COL_OFFER)), "offer_text": g(r, COL_OFFER),
                    "days": (today - sent).days, "link": (links or {}).get(n)})
    return out


def read_tracker():
    """(values A1:Q, {row: column C hyperlink}) from the tracker's first tab."""
    import tracker_sheet as ts
    s, base = ts._session()
    title = ts._tabs(s, base)[0]["title"]
    values = ts._check(s.get(f"{base}/values/'{title}'!A1:Q")).get("values", [])
    grid = ts._check(s.get(base, params={"ranges": f"'{title}'!C1:C", "includeGridData": "true",
                                         "fields": "sheets.data.rowData.values.hyperlink"}))
    rows = ((grid.get("sheets") or [{}])[0].get("data") or [{}])[0].get("rowData") or []
    links = {i + 1: (r.get("values") or [{}])[0].get("hyperlink") for i, r in enumerate(rows)}
    return values, {k: v for k, v in links.items() if v}


# ── Zillow ────────────────────────────────────────────────────────────

def split_address(address):
    """'1735 E Washington St APT B28, Colton, CA 92324' → ('1735 E Washington St APT B28, Colton', '92324')."""
    m = re.match(r"^(.*?),?\s*(?:CA|California)\.?\s*(\d{5})?(?:-\d{4})?\s*$", address, re.I)
    if m and m.group(1):
        return m.group(1).strip(" ,"), m.group(2) or ""
    z = re.findall(r"\b\d{5}\b", address)
    return address, (z[-1] if z else "")


def check_listing(address):
    """check_mls_status for a tracker address → its dict ({'status': 'for-sale' |
    'pending' | 'sold' | 'off-market', 'price', 'days', 'url', ...},
    {'found': False}, or {'status': 'error', 'error'})."""
    import mcp_server
    street_city, zip_code = split_address(address)
    try:
        return json.loads(mcp_server.check_mls_status(street_city, zip_code))
    except Exception as e:
        return {"status": "error", "error": f"{type(e).__name__}: {str(e)[:200]}"}


# ── Emails ────────────────────────────────────────────────────────────

def _money(v):
    return f"${v:,.0f}"


def agent_email(item, listing):
    """(subject, plain, html) — the owner's wording."""
    address = item["address"]
    offer = (_money(item["offer"]) if item["offer"] is not None          # an odd cell ("200,00") is quoted as typed
             else "$" + item["offer_text"].lstrip("$") if item["offer_text"] else "our offer price")
    price = _money(listing["price"]) if listing.get("price") else "the same price"
    days = listing.get("days")
    on_market = f" ({days} days on market)" if days is not None else ""
    link = listing.get("url") or item.get("link") or ""
    subject = f"Please follow up – {address}"
    plain = (f"Hi {AGENT_NAME},\n\nwe sent an offer on {address} on {item['sent_text']} for {offer}. "
             f"It's still listed for sale at {price}{on_market}. Can you please follow up with the listing agent?\n\n"
             f"Thanks,\n{OWNER_NAME}" + (f"\n\n{link}" if link else ""))
    e = html.escape
    body = (f"<p>Hi {e(AGENT_NAME)},</p>"
            f"<p>we sent an offer on <b>{e(address)}</b> on {e(item['sent_text'])} for {e(offer)}. "
            f"It's still listed for sale at {e(price)}{e(on_market)}. Can you please follow up with the listing agent?</p>"
            f"<p>Thanks,<br>{e(OWNER_NAME)}</p>"
            + (f'<p><a href="{e(link)}">{e(link)}</a></p>' if link else ""))
    return subject, plain, body


def status_email(item, status):
    word = "pending" if status == "pending" else "sold"
    subject = f"{item['address']} is now {word}"
    plain = (f"{item['address']} is now {word} on Zillow. We sent an offer on {item['sent_text']}"
             f" ({item['offer_text'] or 'no offer price in the sheet'}); its Status in the tracker is still \"Sent\". "
             f"No follow-up was sent to {AGENT_NAME}.")
    return subject, plain, f"<p>{html.escape(plain)}</p>"


# ── Run ───────────────────────────────────────────────────────────────

def property_key(address):
    import tracker_sheet as ts
    street, z, _ = ts.address_key(address)
    return f"{street}|{z}"


def _history(db, key):
    from database import FollowupReminder
    return (db.query(FollowupReminder).filter(FollowupReminder.address_key == key, FollowupReminder.success.is_(True))
            .order_by(FollowupReminder.created_at).all())


def due_for_agent(history, now):
    """True when the agent's next reminder is due: none yet, or one sent 14+
    days ago; never a third."""
    sent = [h for h in history if h.kind == "agent"]
    if len(sent) >= MAX_AGENT_REMINDERS:
        return False
    return not sent or now - sent[-1].created_at >= timedelta(days=SECOND_AFTER_DAYS)


def run(agent_to=None, cc=None, today=None, send=None, values=None, links=None, dry_run=False):
    """One daily pass. agent_to / cc override the recipients (a test sends the
    agent's email to the owner). send(to, subject, html, plain, cc, reply_to)
    → (ok, error); defaults to Resend. Returns a report list, one entry per
    qualifying row."""
    from database import FollowupReminder, get_session, init_db
    from email_sender import send_via_resend
    init_db()
    agent_to = agent_to or AGENT_EMAIL
    cc = [OWNER_EMAIL] if cc is None else cc
    send = send or (lambda to, subj, h, p, cc_, reply: send_via_resend(to, subj, h, p, cc=cc_, reply_to=reply))
    if values is None:
        values, links = read_tracker()
    now = datetime.utcnow()
    items = qualifying_rows(values, links, today)
    logger.info(f"[FOLLOWUP] {len(items)} tracker row(s) are Other / Sent / {FIRST_AFTER_DAYS}-{MAX_AGE_DAYS} days old")
    report = []
    db = get_session()
    try:
        for item in items:
            key = property_key(item["address"])
            hist = _history(db, key)
            entry = {**item, "sent_date": item["sent_date"].isoformat(), "action": None, "detail": ""}
            report.append(entry)
            n_agent = sum(1 for h in hist if h.kind == "agent")
            if not due_for_agent(hist, now):
                entry["action"] = "done" if n_agent >= MAX_AGENT_REMINDERS else "waiting"
                entry["detail"] = (f"{n_agent} reminders already sent" if n_agent >= MAX_AGENT_REMINDERS
                                   else f"reminder sent {hist[-1].created_at:%Y-%m-%d}; next one 14 days later if still for sale")
                continue
            listing = check_listing(item["address"])
            status = listing.get("status") if listing.get("found", True) else "not found"
            entry["zillow"] = {k: listing.get(k) for k in ("status", "price", "days", "url")}
            if status == "for-sale":
                subject, plain, body = agent_email(item, listing)
                kind, to, cc_ = "agent", [agent_to], cc
                entry["action"] = f"reminder #{n_agent + 1} to agent"
            elif status in ("pending", "sold"):
                kind = f"status_{status}"
                if any(h.kind == kind for h in hist):
                    entry["action"], entry["detail"] = "already told owner", f"is {status}"
                    continue
                subject, plain, body = status_email(item, status)
                to, cc_ = [OWNER_EMAIL], []
                entry["action"] = f"{status} alert to owner"
            else:
                entry["action"] = "nothing sent"
                entry["detail"] = listing.get("error") or f"Zillow: {status}"
                logger.info(f"[FOLLOWUP] row {item['row']} {item['address']}: {entry['detail']} — nothing sent")
                continue
            if dry_run:
                entry["detail"] = f"(dry run) {subject}"
                continue
            ok, err = send(to, subject, body, plain, cc_, OWNER_EMAIL)
            entry["detail"] = subject + ("" if ok else f" — FAILED: {err}")
            db.add(FollowupReminder(address_key=key, address=item["address"], sheet_row=item["row"], kind=kind,
                                    sent_to=", ".join(to + list(cc_)), subject=subject, body=plain, success=bool(ok),
                                    error=err, list_price=listing.get("price"), days_on_market=listing.get("days"),
                                    sent_date=item["sent_text"], offer=item["offer_text"], created_at=now))
            db.commit()
            logger.info(f"[FOLLOWUP] row {item['row']} {item['address']}: {entry['action']} → "
                        f"{', '.join(to)}{' cc ' + ', '.join(cc_) if cc_ else ''} "
                        f"{'sent' if ok else 'FAILED: ' + str(err)}")
    finally:
        db.close()
    sent = sum(1 for e in report if e["action"] and ("reminder" in e["action"] or "alert" in e["action"]))
    logger.info(f"[FOLLOWUP_DONE] rows={len(report)} emails={sent}")
    return report
