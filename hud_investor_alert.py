"""
HUD Now Open to Investors (worker, daily 8 AM Pacific) — to the owner only.

Every California listing on hudhomestore.gov is read once a day (read-only:
the site's own search, one statewide query). A listing is open to investors
when its Listing Period is Extended ("All Bidders"). The owner gets one
summary email when, since the last run:

  - a listing changed from Exclusive (owner occupants only) to Extended, or
  - a listing appeared (new, or back after going pending) already Extended.

Each HUD Case # is alerted once; a case that disappears from the site (under
contract / pending) and comes back is alerted again. A property already in the
owner's tracker — any status, any tab (tracker, Archive_STP, Archive_Closed,
Do_Not_Resubmit) — is skipped: she has already bid on it (rule 12/31/2026). Each new property is run through Analyze
Address (ARV, rehab, max offer with the owner's calculator), up to
MAX_ANALYZE a day. No new ones → no email.

State (what was seen / alerted) is kept in app_settings["hud_investor_state"];
the tracker is never written.
"""

import json
import logging
import os
from datetime import datetime, timedelta
from urllib.parse import quote

import pytz

logger = logging.getLogger(__name__)
PT = pytz.timezone("America/Los_Angeles")

STATE_KEY = "hud_investor_state"
MAX_ANALYZE = 15                         # Analyze Address runs per day (each pulls sold comps)
TRACKER_TABS = ("Archive_STP", "Archive_Closed", "Do_Not_Resubmit")    # plus the tracker itself (first tab)
INACTIVE_WORDS = ("pending", "under contract", "sold")
HUD_LISTING = "https://www.hudhomestore.gov/propertydetails?caseNumber={case}"


def owner_email():
    return os.getenv("ALERT_EMAIL", "gescobarrei@gmail.com")


def is_open_to_investors(p):
    return (str(p.get("listingPeriod") or "").lower().startswith("extended")
            or "all bidders" in str(p.get("eligibleBidders") or "").lower())


def is_active(p):
    st = str(p.get("propertyStatus") or "").lower()
    return not any(w in st for w in INACTIVE_WORDS)


def full_address(p):
    return f"{p.get('propertyAddress', '').strip()}, {p.get('propertyCity', '').strip()}, CA {p.get('propertyZip', '').strip()}"


# ── State and the tracker ─────────────────────────────────────────────

def load_state():
    from database import AppSetting, get_session
    db = get_session()
    try:
        row = db.get(AppSetting, STATE_KEY)
        return json.loads(row.value) if row and row.value else {"cases": {}, "started": None}
    finally:
        db.close()


def save_state(state):
    from database import AppSetting, get_session
    db = get_session()
    try:
        row = db.get(AppSetting, STATE_KEY) or AppSetting(key=STATE_KEY)
        row.value, row.updated_at = json.dumps(state), datetime.utcnow()
        db.merge(row)
        db.commit()
    finally:
        db.close()


def tracker_skips():
    """{case or street|zip: 'in <tab> (<status>)'} for every row of the
    tracker and its archive tabs — any status. Read-only."""
    import re
    import gspread
    import dealflow_updater as du
    import tracker_sheet as ts
    book = gspread.authorize(du._load_credentials(["https://www.googleapis.com/auth/spreadsheets"])).open_by_key(du.SPREADSHEET_ID)
    out = {}
    for t in book.worksheets():
        if not (t.index == 0 or t.title in TRACKER_TABS):
            continue
        vals = t.get_all_values()
        if not vals:
            continue
        hd = vals[0]
        g = lambda r, k: (r[hd.index(k)] if k in hd and hd.index(k) < len(r) else "").strip()
        where = "tracker" if t.index == 0 else t.title
        for r in vals[1:]:
            status = " ".join(g(r, "Status (/Accepted/Rejected/Counter)").split()) or "no status"
            label = f"in {where} ({status})"
            m = re.search(r"\b\d{3}-\d{6}\b", g(r, "HUD Case #"))
            if m:
                out[m.group(0)] = label
            if g(r, "Address"):
                street, z, _ = ts.address_key(g(r, "Address"))
                if len(street) > 5:
                    out[f"{street}|{z}"] = label
    return out


def skip_reason(p, skips):
    import tracker_sheet as ts
    case = str(p.get("propertyCaseNumber") or "")[:10]
    if case in skips:
        return skips[case]
    street, z, _ = ts.address_key(full_address(p))
    return skips.get(f"{street}|{z}")


# ── Numbers ───────────────────────────────────────────────────────────

def my_numbers(address):
    """Analyze Address on it: {'arv', 'rehab', 'mao', 'zillow_url', 'note'} (my calculator, $15k fee)."""
    import mcp_server
    import distressed_report as report
    data = json.loads(mcp_server.analyze_address(address))
    if data.get("status") != "ok":
        return {"note": data.get("error") or "couldn't analyze"}
    c = report.card(data["zip"], data["listing"])
    return {"arv": c.get("arv"), "rehab": c.get("rehab"), "mao": c.get("mao"), "zillow_url": c.get("zillow_url"),
            "note": c.get("unpriced_reason") or ""}


# ── Email ─────────────────────────────────────────────────────────────

def _money(v):
    try:
        return f"${float(v):,.0f}"
    except (TypeError, ValueError):
        return "—"


def email_html(items):
    from html import escape as e
    parts = [f"<p><b>{len(items)} California HUD propert{'y is' if len(items) == 1 else 'ies are'} now open to investors (All Bidders).</b></p>"]
    for it in items:
        p, n = it["listing"], it.get("numbers") or {}
        zurl = n.get("zillow_url") or f"https://www.zillow.com/homes/{quote(full_address(p))}_rb/"
        nums = ""
        if n.get("mao"):
            gap = float(p.get("listPrice") or 0) - n["mao"]
            nums = (f"<br><b>My numbers:</b> ARV {_money(n.get('arv'))} · rehab {_money(n.get('rehab'))} · "
                    f"max offer <b>{_money(n['mao'])}</b> — HUD price is {_money(abs(gap))} "
                    f"{'over' if gap > 0 else 'under'} it")
        elif n:
            nums = f"<br><b>My numbers:</b> couldn't price it ({e(n.get('note') or 'no usable comps')})"
        parts.append(
            f"<div style='border-top:1px solid #ddd;padding:10px 0;font-size:14px'>"
            f"<b>{e(p.get('propertyAddress', ''))}</b>, {e(p.get('propertyCity', ''))}, CA {e(p.get('propertyZip', ''))} · "
            f"{e(p.get('propertyCounty', ''))} County<br>"
            f"{_money(p.get('listPrice'))} · {e(str(p.get('bedrooms') or '—'))} bd / {e(str(p.get('bathrooms') or '—'))} ba · "
            f"HUD Case # {e(p.get('propertyCaseNumber', ''))} · Bids open {e(p.get('bidOpenDate') or '—')}<br>"
            f"<span style='color:#555'>{e(it['why'])}</span>{nums}<br>"
            f"<a href='{e(HUD_LISTING.format(case=p.get('propertyCaseNumber', '')))}'>HUD listing</a> · "
            f"<a href='{e(zurl)}'>Zillow</a></div>")
    parts.append("<p style='color:#777;font-size:12px'>DealFlow · HUD Now Open to Investors · daily 8 AM PT · "
                 "each HUD case is sent once (again only if it goes pending and comes back).</p>")
    return "".join(parts)


# ── The daily run ─────────────────────────────────────────────────────

def run(dry_run=False, today=None, site=None, skips=None, analyze=None, send=None, seed=False):
    """→ {'items': [...], 'sent': bool, 'listings': n}. dry_run: nothing sent or
    saved. seed: record everything due today as already sent — no email, no
    analysis — so only later changes are alerted."""
    import hud_no_response
    from database import init_db
    init_db()
    today = today or datetime.now(PT).date()
    site = site or hud_no_response.HudSite()
    listings = [p for p in site._search("CA") if p.get("propertyState") == "CA" and is_active(p)]
    skips = tracker_skips() if skips is None else skips
    analyze = analyze or my_numbers
    if send is None:
        from email_sender import send_via_resend
        send = lambda subject, html: send_via_resend([owner_email()], subject, html)

    state = load_state()
    cases = state.setdefault("cases", {})
    first_run = not state.get("started")
    seen_now = {str(p.get("propertyCaseNumber") or "")[:10] for p in listings}
    for case, s in cases.items():                       # gone from the site: alert again if it comes back
        if case not in seen_now and s.get("listed"):
            s.update(listed=False, alerted=False, gone=today.isoformat())

    items = []
    for p in listings:
        case = str(p.get("propertyCaseNumber") or "")[:10]
        s = cases.get(case) or {}
        period = str(p.get("listingPeriod") or "")
        why = None
        if is_open_to_investors(p) and not s.get("alerted"):
            if s.get("period", "").lower().startswith("exclusive") and s.get("listed"):
                why = "Changed from Exclusive (owner occupants only) to Extended — All Bidders"
            elif not s:
                why = ("Open to investors when this alert started" if first_run
                       else "New listing, already Extended — All Bidders")
            elif not s.get("listed"):
                why = "Back on HUD Homestore (was pending), Extended — All Bidders"
        skipped = skip_reason(p, skips) if why else None
        if why and skipped:
            why = None
            s["alerted"] = True                         # owner's rule: never for a property already in the tracker
            s["skipped"] = skipped
        if why:
            items.append({"case": case, "address": full_address(p), "listing": p, "why": why})
            s["alerted"] = True
            s["alerted_on"] = today.isoformat()
        s.update(period=period, listed=True, last_seen=today.isoformat())
        s.setdefault("first_seen", today.isoformat())
        cases[case] = s

    for it in ([] if seed else items[:MAX_ANALYZE]):
        try:
            it["numbers"] = analyze(it["address"])
        except Exception as e:
            it["numbers"] = {"note": f"analysis failed: {type(e).__name__}"}
            logger.warning(f"[HUD_INVESTOR] analyze failed for {it['address']}: {e}")

    sent = False
    if items and not dry_run and not seed:
        subject = f"HUD Open to Investors – {len(items)} new"
        ok, err = send(subject, email_html(items))
        sent = bool(ok)
        if not ok:                                      # not saved as alerted: tried again tomorrow
            for it in items:
                cases[it["case"]]["alerted"] = False
            logger.error(f"[HUD_INVESTOR] email failed: {err}")
    if not dry_run:
        state["started"] = state.get("started") or today.isoformat()
        save_state(state)
    logger.info(f"[HUD_INVESTOR_DONE] {len(listings)} CA listing(s), {len(items)} new for investors"
                f"{' — recorded as sent (seed)' if seed else ' — sent' if sent else ' — nothing sent' if not items else ' (dry run)' if dry_run else ' — FAILED'}")
    return {"items": items, "sent": sent, "listings": len(listings), "first_run": first_run}
