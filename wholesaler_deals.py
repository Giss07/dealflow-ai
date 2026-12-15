"""
Wholesaler Deals: deals other wholesalers send the owner.

Saving a deal runs Analyze Address on it (same comps, ARV rule, rehab tiers and
max offer as everywhere else) and compares the result with the wholesaler's
numbers:
    GOOD DEAL   asking ≤ my max offer
    NEGOTIATE   asking up to 10% over my max offer
    PASS        asking more than 10% over
    CAN'T PRICE no max offer (no usable comps, mobile home, …)

Everything is kept in Postgres and mirrored to the owner's own "Wholesaler
Deals" Google Sheet (tab Deals: one row per deal, comps in their own columns;
tab Wholesalers: who sends deals and how many were good). The agent's offer
tracker is never read or written here.

Env: WHOLESALER_DEALS_SHEET_ID — the sheet `direct_setup.py create-wholesaler-sheet` made.
"""

import json
import logging
import os
import re
from datetime import datetime

logger = logging.getLogger(__name__)

STATUSES = ["New", "Analyzing", "Offer made", "Under contract", "Passed", "Closed"]
SOURCES = ["Facebook group", "SubTo student", "Text", "Email", "Other"]
NEGOTIATE_MAX = 0.10                       # asking up to 10% over my max offer
SHEET_TITLE = "Wholesaler Deals"

DEAL_HEADER = ["Deal #", "Date Received", "Wholesaler", "Company", "Phone", "Email", "Source", "Address",
               "Asking Price", "Their ARV", "Their Rehab", "Deadline", "Photos", "Notes",
               "My ARV", "ARV Difference", "My Rehab", "My Max Offer", "Gap $", "Gap %", "Tag", "Status",
               "Comp 1", "Comp 1 Sold", "Comp 2", "Comp 2 Sold", "Comp 3", "Comp 3 Sold",
               "ARV Calculation", "Zillow"]
WHOLESALER_HEADER = ["Name", "Company", "Phone", "Email", "Deals Sent", "Good Deals", "Last Deal", "Came From"]
TABS = [("Deals", DEAL_HEADER), ("Wholesalers", WHOLESALER_HEADER)]


# ── Numbers ───────────────────────────────────────────────────────────

def tag_for(asking, mao):
    if not mao:
        return "CAN'T PRICE"
    if asking is None:
        return None
    if asking <= mao:
        return "GOOD DEAL"
    if asking <= mao * (1 + NEGOTIATE_MAX):
        return "NEGOTIATE"
    return "PASS"


def compare(deal):
    """The page's comparison for a deal (None values when the analysis isn't done)."""
    gap = (deal.asking - deal.my_mao) if (deal.asking is not None and deal.my_mao) else None
    return {
        "my_arv": deal.my_arv, "their_arv": deal.their_arv,
        "arv_diff": (deal.their_arv - deal.my_arv) if (deal.their_arv and deal.my_arv) else None,
        "my_rehab": deal.my_rehab, "their_rehab": deal.their_rehab,
        "my_mao": deal.my_mao, "asking": deal.asking,
        "gap": gap, "gap_pct": (gap / deal.my_mao) if gap is not None else None,
        "tag": deal.tag,
    }


def finish(deal_id):
    """After the analysis: store my numbers, the tag and the comps; update the sheet."""
    from database import AddressAnalysis, WholesalerDeal, get_session
    import analyze_page
    db = get_session()
    try:
        deal = db.get(WholesalerDeal, deal_id)
        a = db.get(AddressAnalysis, deal.analysis_id) if deal and deal.analysis_id else None
        if not deal or not a:
            return None
        if a.status == "completed" and a.result:
            card = analyze_page.analysis_card(a)
            by = {c["address"]: c for c in card["comps"] + card.get("excluded_comps", [])}
            comps = [by[x] for x in card.get("tracker_comps") or [] if x in by]
            deal.my_arv, deal.my_rehab, deal.my_mao = card.get("arv"), card.get("rehab"), card.get("mao")
            deal.tag = tag_for(deal.asking, deal.my_mao)
            deal.result = json.dumps({
                "address": card["address"], "zillow_url": card.get("zillow_url"),
                "arv_explain": card.get("arv_explain"), "off_market": card.get("off_market"),
                "list_price": card.get("list_price"), "unpriced_reason": card.get("unpriced_reason"),
                "comps": [{"address": c["address"], "sold_price": c.get("sold_price"), "url": c.get("url")} for c in comps]})
        else:
            deal.tag = None
            deal.result = json.dumps({"error": a.error_message or "analysis failed"})
        deal.updated_at = datetime.utcnow()
        db.commit()
        db.refresh(deal)
        db.expunge(deal)
    finally:
        db.close()
    sync_sheet(deal_id)
    return deal


# ── Wholesalers ───────────────────────────────────────────────────────

def _digits(phone):
    return re.sub(r"\D", "", phone or "")[-10:]


def find_or_create_wholesaler(db, name, company, phone, email):
    """Match by email, then phone, then name (+ company); fill in missing details."""
    from database import Wholesaler
    name, company, phone, email = (x.strip() for x in (name or "", company or "", phone or "", email or ""))
    everyone = db.query(Wholesaler).all()
    hit = None
    if email:
        hit = next((w for w in everyone if (w.email or "").lower() == email.lower()), None)
    if not hit and _digits(phone):
        hit = next((w for w in everyone if _digits(w.phone) == _digits(phone)), None)
    if not hit and name:
        hit = next((w for w in everyone if (w.name or "").lower() == name.lower()
                    and (not company or not w.company or w.company.lower() == company.lower())), None)
    if not hit:
        hit = Wholesaler(name=name, company=company, phone=phone, email=email)
        db.add(hit)
    else:
        for field, value in (("name", name), ("company", company), ("phone", phone), ("email", email)):
            if value and not getattr(hit, field):
                setattr(hit, field, value)
    db.flush()
    return hit


def came_from(deals):
    """'SubTo student 2 · Text 1' — where a wholesaler's deals came from, most first."""
    from collections import Counter
    counts = Counter(d.source or "Other" for d in deals)
    order = {s: i for i, s in enumerate(SOURCES)}
    return " · ".join(f"{s} {n}" for s, n in sorted(counts.items(), key=lambda x: (-x[1], order.get(x[0], 99), x[0])))


def wholesaler_stats(db):
    """[{id, name, company, phone, email, deals, good, last, sources}] — most deals first."""
    from database import Wholesaler, WholesalerDeal
    deals = db.query(WholesalerDeal).all()
    out = []
    for w in db.query(Wholesaler).all():
        mine = [d for d in deals if d.wholesaler_id == w.id]
        out.append({"id": w.id, "name": w.name, "company": w.company, "phone": w.phone, "email": w.email,
                    "deals": len(mine), "good": sum(1 for d in mine if d.tag == "GOOD DEAL"),
                    "last": max((d.received_date or "" for d in mine), default=""), "sources": came_from(mine)})
    return sorted(out, key=lambda x: (-x["deals"], -x["good"], (x["name"] or "").lower()))


# ── The "Wholesaler Deals" sheet (service account) ────────────────────

def sheet_id():
    return os.getenv("WHOLESALER_DEALS_SHEET_ID", "")


def _session():
    import dealflow_updater as du
    from google.auth.transport.requests import AuthorizedSession
    creds = du._load_credentials(["https://www.googleapis.com/auth/spreadsheets"])
    return AuthorizedSession(creds), f"https://sheets.googleapis.com/v4/spreadsheets/{sheet_id()}"


def _check(resp):
    if resp.status_code >= 400:
        raise RuntimeError(f"Sheets API {resp.status_code}: {resp.text[:300]}")
    return resp.json()


def _link(url, text):
    t = str(text or "").replace('"', '""')
    return f'=HYPERLINK("{url}", "{t}")' if url else (text or "")


def deal_row(deal, w):
    c = compare(deal)
    r = json.loads(deal.result or "{}")
    comps = (r.get("comps") or []) + [{}] * 3
    row = [deal.id, deal.received_date or "", w.name or "", w.company or "", w.phone or "", w.email or "",
           deal.source or "", _link(r.get("zillow_url"), deal.address), deal.asking or "", deal.their_arv or "",
           deal.their_rehab or "", deal.deadline or "", _link(deal.photos_url, "Photos") if deal.photos_url else "",
           deal.notes or "",
           round(c["my_arv"]) if c["my_arv"] else "", round(c["arv_diff"]) if c["arv_diff"] is not None else "",
           round(c["my_rehab"]) if c["my_rehab"] else "", round(c["my_mao"]) if c["my_mao"] else "",
           round(c["gap"]) if c["gap"] is not None else "",
           f"{c['gap_pct'] * 100:.1f}%" if c["gap_pct"] is not None else "",
           deal.tag or ("Analyzing…" if not deal.result else ""), deal.status or ""]
    for comp in comps[:3]:
        row += [_link(comp.get("url"), (comp.get("address") or "").split(",")[0]) if comp else "",
                round(comp["sold_price"]) if comp.get("sold_price") else ""]
    row += [r.get("arv_explain") or r.get("unpriced_reason") or r.get("error") or "",
            _link(r.get("zillow_url"), "Zillow") if r.get("zillow_url") else ""]
    return row


def sync_sheet(deal_id):
    """Write the deal's row (found by Deal #, else appended) and refresh the Wholesalers tab."""
    from database import Wholesaler, WholesalerDeal, get_session
    if not sheet_id():
        return False
    db = get_session()
    try:
        deal = db.get(WholesalerDeal, deal_id)
        w = db.get(Wholesaler, deal.wholesaler_id) if deal else None
        if not deal or not w:
            return False
        row = deal_row(deal, w)
        stats = wholesaler_stats(db)
    finally:
        db.close()
    try:
        s, base = _session()
        ids = _check(s.get(f"{base}/values/Deals!A1:A", params={"majorDimension": "COLUMNS"})).get("values", [[]])
        ids = ids[0] if ids else []
        at = next((i + 1 for i, v in enumerate(ids) if i > 0 and str(v).strip() == str(deal_id)), None)
        if at is None:
            at = max([i + 1 for i, v in enumerate(ids) if str(v).strip()] or [1]) + 1
        _check(s.put(f"{base}/values/Deals!A{at}", params={"valueInputOption": "USER_ENTERED"}, json={"values": [row]}))
        people = [[x["name"] or "", x["company"] or "", x["phone"] or "", x["email"] or "", x["deals"], x["good"], x["last"],
                   x["sources"]] for x in stats]
        _check(s.put(f"{base}/values/Wholesalers!A1", params={"valueInputOption": "RAW"},
                     json={"values": [WHOLESALER_HEADER]}))          # keeps the header current (Came From added later)
        _check(s.post(f"{base}/values/Wholesalers!A2:H:clear", json={}))
        if people:
            _check(s.put(f"{base}/values/Wholesalers!A2", params={"valueInputOption": "USER_ENTERED"},
                         json={"values": people}))
        return True
    except Exception as e:
        logger.error(f"[wholesale] sheet update for deal {deal_id} failed: {e}")
        return False
