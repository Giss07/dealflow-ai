"""
Watch listing (Wholesaler Deals): for a deal the owner can't do at the
wholesaler's price, watch the MLS listing itself.

Status "Watching" (the card's Watch listing button or the status menu) saves
the listing's Zillow status, list price and today's date. Once a day (worker,
10 AM Pacific) every Watching deal is checked with check_mls_status, and the
owner — only her — gets an email when:

  pending / contingent / under contract → for sale   "Back on market – <address>"
  the list price drops                               "Price drop – <address>"
  sold or off-market                                 "Sold – …" / "Off market – …";
                                                     watching stops and the deal
                                                     becomes "Closed – lost"

State and history live in the deal's work JSON ("watch") and in the Wholesaler
Deals sheet (Watch, Watch History). Natalie's tracker is never touched.
"""

import html
import json
import logging
import os
from datetime import datetime
from urllib.parse import quote

import pytz

logger = logging.getLogger(__name__)
PT = pytz.timezone("America/Los_Angeles")

WATCHING, LOST = "Watching", "Closed – lost"
INACTIVE = {"pending", "contingent", "under contract"}      # someone has it under contract
ENDED = {"sold", "off market"}
BASE_URL = os.getenv("PUBLIC_BASE_URL", "https://dealflow-ai.up.railway.app")


def owner_email():
    return os.getenv("ALERT_EMAIL", "gescobarrei@gmail.com")


def state_of(listing):
    """check_mls_status → 'for sale' / 'contingent' / 'under contract' /
    'pending' / 'sold' / 'off market' / 'not found', or None on a lookup error."""
    if listing.get("status") == "error":
        return None
    if listing.get("found") is False:
        return "not found"
    hs = (listing.get("home_status") or "").upper()
    ct = str(listing.get("contingent_type") or "").upper()
    if "FOR_SALE" in hs:
        if ct:
            return "under contract" if "UNDER" in ct else "contingent"
        return "for sale"
    if "PENDING" in hs:
        return "pending"
    if "SOLD" in hs:
        return "sold"
    if "OTHER" in hs:                 # Zillow's "Other" is usually under contract (see dealflow_updater)
        return "under contract"
    if hs:
        return "off market"
    return {"for-sale": "for sale", "pending": "pending", "sold": "sold"}.get(listing.get("status"), "off market")


def _today():
    return datetime.now(PT).strftime("%Y-%m-%d")


def _md(iso):
    try:
        d = datetime.strptime(iso[:10], "%Y-%m-%d")
        return f"{d.month}/{d.day}"
    except (TypeError, ValueError):
        return iso or ""


def _money(v):
    return f"${v:,.0f}" if isinstance(v, (int, float)) and v else "—"


def summary(watch):
    """'Watching since 12/18 · last checked 12/18 · pending · $269,900' for the card and the sheet."""
    if not watch:
        return ""
    head = (f"Watching since {_md(watch.get('since'))}" if watch.get("active")
            else f"Watched {_md(watch.get('since'))}–{_md(watch.get('stopped'))}")
    parts = [head, f"last checked {_md(watch.get('last_checked'))}" if watch.get("last_checked") else "",
             watch.get("status") or "", _money(watch.get("price")) if watch.get("price") else ""]
    return " · ".join(p for p in parts if p)


def history_text(watch):
    return "; ".join(f"{_md(h['date'])} {h['status']} {_money(h.get('price'))}" + (f" ({h['event']})" if h.get("event") else "")
                     for h in (watch or {}).get("history", []))


def _snapshot(listing, state):
    return {"status": state, "price": listing.get("price"), "days": listing.get("days"),
            "zillow_url": listing.get("url") or "", "agent": {k: listing.get(f"agent_{k}") or ""
                                                               for k in ("name", "email", "phone")}}


def start(deal, check_listing):
    """Status → Watching: save the listing's status, price and today's date. Mutates deal."""
    import wholesaler_deals as wd
    w = wd.work_of(deal)
    listing = check_listing(deal.address)
    state = state_of(listing) or "unknown"
    snap = _snapshot(listing, state)
    old = w.get("watch") or {}
    w["watch"] = {**snap, "active": True, "since": _today(), "last_checked": _today(),
                  "started_status": state, "started_price": listing.get("price"),
                  "history": (old.get("history") or []) + [{"date": _today(), "status": state,
                                                            "price": listing.get("price"), "event": "started watching"}]}
    deal.work = json.dumps(w)
    deal.status = WATCHING
    return w["watch"]


def stop(deal, reason="stopped watching"):
    import wholesaler_deals as wd
    w = wd.work_of(deal)
    if (w.get("watch") or {}).get("active"):
        w["watch"]["active"] = False
        w["watch"]["stopped"] = _today()
        w["watch"]["history"].append({"date": _today(), "status": w["watch"].get("status"),
                                      "price": w["watch"].get("price"), "event": reason})
        deal.work = json.dumps(w)


def check(deal, check_listing):
    """One daily check. Mutates deal; returns the alert to send ({kind, subject, ...}) or None."""
    import wholesaler_deals as wd
    w = wd.work_of(deal)
    watch = w.get("watch") or {}
    if not watch.get("active"):
        return None
    listing = check_listing(deal.address)
    state = state_of(listing)
    if state is None:                                   # lookup error: try again tomorrow
        logger.warning(f"[watch] {deal.address}: lookup failed — {listing.get('error')}")
        return None
    old_state, old_price = watch.get("status"), watch.get("price")
    new_price = listing.get("price")
    events = []
    if old_state in INACTIVE and state == "for sale":
        events.append("back on market")
    if state not in ENDED and old_price and new_price and new_price < old_price:
        events.append("price drop")
    if state in ENDED:
        events.append(state)
    watch.update({**_snapshot(listing, state), "last_checked": _today()})
    if state == "not found":
        watch["status"] = old_state                     # keep the last real status; Zillow hiccup
    if events or state != old_state or new_price != old_price:
        watch.setdefault("history", []).append({"date": _today(), "status": state, "price": new_price,
                                                "event": ", ".join(events)})
    w["watch"] = watch
    deal.work = json.dumps(w)
    if not events:
        return None
    if state in ENDED:
        deal.status = LOST
        stop(deal, f"{state} — stopped watching")
    kind = "back on market" if "back on market" in events else ("price drop" if "price drop" in events else state)
    subject = {"back on market": "Back on market", "price drop": "Price drop", "sold": "Sold",
               "off market": "Off market"}[kind] + f" – {deal.address}"
    return {"kind": kind, "events": events, "subject": subject, "old_status": old_state, "new_status": state,
            "old_price": old_price, "new_price": new_price, "days": listing.get("days"), "watch": watch}


def email_html(deal, alert):
    """The alert to the owner: old → new status and price, days on market, agent, links."""
    import wholesaler_deals as wd
    e = html.escape
    w = alert["watch"]
    agent = w.get("agent") or {}
    c = wd.compare(deal)
    card = f"{BASE_URL}/wholesaler-deals#deal-{deal.id}"
    offer = f"{BASE_URL}/analyze?address={quote(deal.address)}"
    lines = {
        "back on market": "It's back on the market — the wholesaler's contract probably fell through.",
        "price drop": "The list price dropped.",
        "sold": "It sold. Watching stopped; the deal is now “Closed – lost”.",
        "off market": "It's off the market. Watching stopped; the deal is now “Closed – lost”.",
    }
    intro = " ".join(lines[k] for k in alert["events"] if k in lines)
    row = lambda k, v: f"<tr><td style='padding:4px 12px 4px 0;color:#555'>{e(k)}</td><td style='padding:4px 0'>{v}</td></tr>"
    body = (f"<p><b>{e(deal.address)}</b><br>{e(intro)}</p><table style='border-collapse:collapse;font-size:14px'>"
            + row("Status", f"{e(alert['old_status'] or '—')} → <b>{e(alert['new_status'])}</b>")
            + row("List price", f"{_money(alert['old_price'])} → <b>{_money(alert['new_price'])}</b>")
            + row("Days on market", e(str(alert['days'])) if alert.get("days") is not None else "—")
            + row("Listing agent", e(" · ".join(x for x in (agent.get("name"), agent.get("email") or "no email on the listing",
                                                            agent.get("phone")) if x)) or "—")
            + row("Wholesaler asked", _money(deal.asking))
            + row("My max offer", _money(c["my_mao"]))
            + row("Watching since", e(_md(w.get("since")))) + "</table>"
            + f"<p><a href='{e(w.get('zillow_url') or '')}'>Zillow</a> · <a href='{e(card)}'>The deal card</a> · "
              f"<a href='{e(offer)}'>Make my own offer (Analyze Address / Email Agent)</a></p>")
    return body


def send_alert(deal, alert, test=False):
    from email_sender import send_via_resend
    subject = ("TEST — " if test else "") + alert["subject"]
    ok, err = send_via_resend([owner_email()], subject, email_html(deal, alert))
    logger.info(f"[watch] {subject} → {owner_email()} {'sent' if ok else 'FAILED: ' + str(err)}")
    return ok, err


def run(check_listing=None, send=None):
    """The daily pass over every Watching deal. → [(address, subject or None)]."""
    from database import WholesalerDeal, get_session, init_db
    import wholesaler_deals as wd
    init_db()
    if check_listing is None:
        import agent_followup
        check_listing = agent_followup.check_listing
    send = send or send_alert
    out = []
    db = get_session()
    try:
        for deal in db.query(WholesalerDeal).filter(WholesalerDeal.status == WATCHING).all():
            alert = check(deal, check_listing)
            deal.updated_at = datetime.utcnow()
            db.commit()
            if alert:
                send(deal, alert)
            out.append((deal.address, alert["subject"] if alert else None))
            wd.sync_sheet(deal.id)
    finally:
        db.close()
    logger.info(f"[WHOLESALE_WATCH_DONE] {len(out)} watched, {sum(1 for _, s in out if s)} alert(s)")
    return out
