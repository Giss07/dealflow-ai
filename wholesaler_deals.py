"""
Wholesaler Deals: deals other wholesalers send the owner.

Saving a deal runs Analyze Address on it ("Auto") — or not, when the owner
enters her own numbers ("Manual"). Either way she can set her own ARV, rehab
and wholesale fee on the card (fee $0 by default: a wholesaler's asking price
already includes their fee), add up to 5 comps of her own, and keep photos and
notes. The max offer is the flip calculator's (10% of ARV profit, same costs
as Distressed Deals) on whichever numbers apply, compared with the asking:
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

STATUSES = ["New", "Analyzing", "Offer made", "Under contract", "Watching", "Passed", "Closed", "Closed – lost"]
SOURCES = ["Facebook group", "SubTo student", "Text", "Email", "Other"]
NEGOTIATE_MAX = 0.10                       # asking up to 10% over my max offer
SHEET_TITLE = "Wholesaler Deals"

MAX_COMPS = 5
DEFAULT_FEE = 0.0                          # their asking price already includes their fee
COMP_FIELDS = ("Address", "Sold", "Sold Date", "Sqft")
DEAL_HEADER = (["Deal #", "Date Received", "Wholesaler", "Company", "Phone", "Email", "Source", "Address",
                "Asking Price", "Their ARV", "Their Rehab", "Deadline", "Photos", "Notes",
                "Numbers", "My ARV", "ARV Difference", "My Rehab", "Wholesale Fee", "My Max Offer",
                "Gap $", "Gap %", "Tag", "Status", "Comps From", "Avg Comp Sold"]
               + [f"Comp {n} {f}".replace(" Address", "") for n in range(1, MAX_COMPS + 1) for f in COMP_FIELDS]
               + ["Watch", "Watch History", "ARV Calculation", "Zillow"])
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


def work_of(deal):
    try:
        return json.loads(deal.work or "{}") or {}
    except ValueError:
        return {}


def effective(deal):
    """The numbers that count: the owner's own where she set them, else the
    analysis's (Auto mode). Max offer = the flip calculator on them, with her
    wholesale fee (default $0)."""
    from flip_calculator import max_allowable_offer
    w = work_of(deal)
    mode = w.get("mode", "auto")
    auto = mode == "auto"
    arv = w["arv"] if w.get("arv") is not None else (deal.my_arv if auto else None)
    rehab = w["rehab"] if w.get("rehab") is not None else (deal.my_rehab if auto else None)
    fee = w["fee"] if w.get("fee") is not None else DEFAULT_FEE
    manual = not auto or w.get("arv") is not None or w.get("rehab") is not None
    mao = None
    if arv and rehab is not None and (manual or deal.my_mao is not None):   # Auto keeps the analysis's "can't price"
        mao, _ = max_allowable_offer(arv, rehab, wholesale_fee=fee)
    analysed = deal.result is not None
    if mao is not None:
        tag = tag_for(deal.asking, mao)
    elif auto and analysed and not manual:
        tag = "CAN'T PRICE"
    else:
        tag = None                         # waiting: analysis running, or her numbers not entered yet
    comps = w.get("comps") or []
    sold = [c["sold_price"] for c in comps if c.get("sold_price")]
    return {"mode": mode, "numbers": "Manual" if manual else "Auto", "arv": arv, "rehab": rehab, "fee": fee,
            "mao": mao, "tag": tag, "comps": comps, "avg_comp_sold": (sum(sold) / len(sold)) if sold else None,
            "arv_set": w.get("arv") is not None, "rehab_set": w.get("rehab") is not None,
            "fee_set": w.get("fee") is not None}


def compare(deal):
    """The page's comparison for a deal: effective numbers vs theirs."""
    e = effective(deal)
    gap = (deal.asking - e["mao"]) if (deal.asking is not None and e["mao"]) else None
    return {
        "my_arv": e["arv"], "their_arv": deal.their_arv,
        "arv_diff": (deal.their_arv - e["arv"]) if (deal.their_arv and e["arv"]) else None,
        "my_rehab": e["rehab"], "their_rehab": deal.their_rehab, "fee": e["fee"],
        "my_mao": e["mao"], "asking": deal.asking,
        "gap": gap, "gap_pct": (gap / e["mao"]) if gap is not None else None,
        "tag": e["tag"], "mode": e["mode"], "numbers": e["numbers"],
        "auto_arv": deal.my_arv, "auto_rehab": deal.my_rehab,
        "arv_set": e["arv_set"], "rehab_set": e["rehab_set"], "fee_set": e["fee_set"],
        "my_comps": e["comps"], "avg_comp_sold": e["avg_comp_sold"],
        "auto_priced": deal.my_mao is not None, "analysis_done": deal.result is not None,
        "watch": _watch_json(deal),
    }


def _watch_json(deal):
    import wholesale_watch
    w = work_of(deal).get("watch")
    if not w:
        return None
    return {"active": bool(w.get("active")), "summary": wholesale_watch.summary(w), "status": w.get("status"),
            "price": w.get("price"), "days": w.get("days"), "since": w.get("since"), "last_checked": w.get("last_checked"),
            "agent": w.get("agent"), "zillow_url": w.get("zillow_url"), "history": w.get("history") or []}


def _money_in(v, name, upper):
    if v in (None, ""):
        return None
    try:
        n = float(str(v).replace("$", "").replace(",", ""))
    except ValueError:
        raise ValueError(f"{name} must be a number")
    if not 0 <= n <= upper:
        raise ValueError(f"{name} must be between $0 and ${upper:,}")
    return round(n)


def _url_in(v, name):
    v = " ".join(str(v or "").split())[:1000]
    if v and not re.match(r"https?://", v):
        raise ValueError(f"{name} should start with http")
    return v


def clean_comps(comps):
    if not isinstance(comps, list):
        raise ValueError("Comps must be a list")
    if len(comps) > MAX_COMPS:
        raise ValueError(f"Up to {MAX_COMPS} comps")
    out = []
    for c in comps:
        c = c if isinstance(c, dict) else {}
        address = " ".join(str(c.get("address") or "").split())[:300]
        if len(address) < 5:
            raise ValueError("Each comp needs an address")
        price = _money_in(c.get("sold_price"), "Sold price", 50_000_000)
        if not price:
            raise ValueError(f"Enter the sold price for {address}")
        sqft = _money_in(c.get("sqft"), "Sqft", 100_000)
        out.append({"address": address, "sold_price": price, "sold_date": str(c.get("sold_date") or "")[:20],
                    "sqft": sqft, "url": _url_in(c.get("url"), "The comp link")})
    return out


def update_work(deal_id, changes):
    """Apply the owner's edits (any of arv, rehab, fee, comps, photos_url, notes;
    arv / rehab / fee None = back to the analysis / $0), re-tag, update the sheet.
    Raises ValueError on bad input. → the deal."""
    from database import WholesalerDeal, get_session
    db = get_session()
    try:
        deal = db.get(WholesalerDeal, deal_id)
        if not deal:
            return None
        w = work_of(deal)
        if "arv" in changes:
            w["arv"] = _money_in(changes["arv"], "ARV", 50_000_000)
        if "rehab" in changes:
            w["rehab"] = _money_in(changes["rehab"], "Rehab", 5_000_000)
        if "fee" in changes:
            w["fee"] = _money_in(changes["fee"], "Wholesale fee", 1_000_000)
        if "comps" in changes:
            w["comps"] = clean_comps(changes["comps"])
        if "photos_url" in changes:
            deal.photos_url = _url_in(changes["photos_url"], "The photos link")
        if "notes" in changes:
            deal.notes = str(changes["notes"] or "")[:4000]
        w.setdefault("mode", "auto")
        deal.work = json.dumps(w)
        deal.tag = effective(deal)["tag"]
        deal.updated_at = datetime.utcnow()
        db.commit()
        db.refresh(deal)
        db.expunge(deal)
    finally:
        db.close()
    sync_sheet(deal_id)
    return deal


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
            deal.result = json.dumps({
                "address": card["address"], "zillow_url": card.get("zillow_url"),
                "arv_explain": card.get("arv_explain"), "off_market": card.get("off_market"),
                "list_price": card.get("list_price"), "unpriced_reason": card.get("unpriced_reason"),
                "comps": [{"address": c["address"], "sold_price": c.get("sold_price"), "sold_date": c.get("sold_date"),
                           "sqft": c.get("sqft"), "url": c.get("url")} for c in comps]})
        else:
            deal.result = json.dumps({"error": a.error_message or "analysis failed"})
        deal.tag = effective(deal)["tag"]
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
    mine = c["my_comps"]
    comps = mine or (r.get("comps") or [])
    rnd = lambda v: round(v) if isinstance(v, (int, float)) else ""
    row = [deal.id, deal.received_date or "", w.name or "", w.company or "", w.phone or "", w.email or "",
           deal.source or "", _link(r.get("zillow_url"), deal.address), deal.asking or "", deal.their_arv or "",
           deal.their_rehab or "", deal.deadline or "", _link(deal.photos_url, "Photos") if deal.photos_url else "",
           deal.notes or "",
           c["numbers"], rnd(c["my_arv"]), rnd(c["arv_diff"]), rnd(c["my_rehab"]), rnd(c["fee"]), rnd(c["my_mao"]),
           rnd(c["gap"]), f"{c['gap_pct'] * 100:.1f}%" if c["gap_pct"] is not None else "",
           c["tag"] or ("Analyzing…" if (c["mode"] == "auto" and not deal.result) else ""), deal.status or "",
           ("Manual" if mine else "Auto") if comps else "", rnd(c["avg_comp_sold"])]
    for comp in (comps + [{}] * MAX_COMPS)[:MAX_COMPS]:
        row += [_link(comp.get("url"), (comp.get("address") or "").split(",")[0]) if comp else "",
                rnd(comp.get("sold_price")), comp.get("sold_date") or "", rnd(comp.get("sqft"))]
    import wholesale_watch
    watch = work_of(deal).get("watch")
    row += [wholesale_watch.summary(watch), wholesale_watch.history_text(watch),
            r.get("arv_explain") or r.get("unpriced_reason") or r.get("error") or "",
            _link(r.get("zillow_url"), "Zillow") if r.get("zillow_url") else ""]
    return row


MONEY_COLUMNS = (["Asking Price", "Their ARV", "Their Rehab", "My ARV", "ARV Difference", "My Rehab", "Wholesale Fee",
                  "My Max Offer", "Gap $", "Avg Comp Sold"]
                 + [f"Comp {n} {f}" for n in range(1, MAX_COMPS + 1) for f in ("Sold", "Sqft")])
_formatted = {"done": False}


def _format_deal_columns(s, base):
    """Whole-number format on the money / sqft columns and plain text on the
    rest of the data area, so a column that moved (the layout changed) never
    keeps an old format — e.g. a max offer shown as a percentage. Once per process."""
    if _formatted["done"]:
        return
    meta = _check(s.get(base, params={"fields": "sheets.properties(sheetId,title)"}))
    tab = next(p["properties"]["sheetId"] for p in meta["sheets"] if p["properties"]["title"] == "Deals")
    rng = lambda c0, c1: {"sheetId": tab, "startRowIndex": 1, "startColumnIndex": c0, "endColumnIndex": c1}
    reqs = [{"repeatCell": {"range": rng(0, len(DEAL_HEADER)), "cell": {"userEnteredFormat": {"numberFormat": {"type": "TEXT"}}},
                            "fields": "userEnteredFormat.numberFormat"}}]
    reqs += [{"repeatCell": {"range": rng(i, i + 1),
                             "cell": {"userEnteredFormat": {"numberFormat": {"type": "NUMBER", "pattern": "#,##0"}}},
                             "fields": "userEnteredFormat.numberFormat"}}
             for i, h in enumerate(DEAL_HEADER) if h in MONEY_COLUMNS or h == "Deal #"]
    _check(s.post(f"{base}:batchUpdate", json={"requests": reqs}))
    _formatted["done"] = True


def _write_people(s, base, stats):
    """Rewrite the Wholesalers tab from wholesaler_stats (everyone, 0 deals included)."""
    people = [[x["name"] or "", x["company"] or "", x["phone"] or "", x["email"] or "", x["deals"], x["good"], x["last"],
               x["sources"]] for x in stats]
    _check(s.put(f"{base}/values/Wholesalers!A1", params={"valueInputOption": "RAW"},
                 json={"values": [WHOLESALER_HEADER]}))              # keeps the header current (Came From added later)
    _check(s.post(f"{base}/values/Wholesalers!A2:H:clear", json={}))
    if people:
        _check(s.put(f"{base}/values/Wholesalers!A2", params={"valueInputOption": "USER_ENTERED"},
                     json={"values": people}))


def delete_deal(deal_id):
    """Remove a deal completely: its record, the analysis made for it, and its
    sheet row (Deal # match); then recount the Wholesalers tab. The wholesaler
    stays in the list, even with 0 deals. → the deleted deal's address, or None."""
    from database import AddressAnalysis, WholesalerDeal, get_session
    db = get_session()
    try:
        deal = db.get(WholesalerDeal, deal_id)
        if not deal:
            return None
        address, analysis_id = deal.address, deal.analysis_id
        others = db.query(WholesalerDeal).filter(WholesalerDeal.analysis_id == analysis_id,
                                                 WholesalerDeal.id != deal_id).count() if analysis_id else 0
        db.delete(deal)
        if analysis_id and not others:
            a = db.get(AddressAnalysis, analysis_id)
            if a:
                db.delete(a)
        db.commit()
        stats = wholesaler_stats(db)
    finally:
        db.close()
    logger.info(f"[wholesale] deal {deal_id} deleted: {address}")
    if sheet_id():
        try:
            s, base = _session()
            ids = _check(s.get(f"{base}/values/Deals!A1:A", params={"majorDimension": "COLUMNS"})).get("values", [[]])
            ids = ids[0] if ids else []
            rows = [i for i, v in enumerate(ids) if i > 0 and str(v).strip() == str(deal_id)]
            if rows:
                meta = _check(s.get(base, params={"fields": "sheets.properties(sheetId,title)"}))
                tab = next(p["properties"]["sheetId"] for p in meta["sheets"] if p["properties"]["title"] == "Deals")
                _check(s.post(f"{base}:batchUpdate", json={"requests": [
                    {"deleteDimension": {"range": {"sheetId": tab, "dimension": "ROWS", "startIndex": i, "endIndex": i + 1}}}
                    for i in sorted(rows, reverse=True)]}))
            _write_people(s, base, stats)
        except Exception as e:
            logger.error(f"[wholesale] sheet clean-up for deleted deal {deal_id} failed: {e}")
    return address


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
        _check(s.put(f"{base}/values/Deals!A1", params={"valueInputOption": "RAW"},
                     json={"values": [DEAL_HEADER]}))                # keeps the header in step with the columns
        _format_deal_columns(s, base)
        _check(s.put(f"{base}/values/Deals!A{at}", params={"valueInputOption": "USER_ENTERED"}, json={"values": [row]}))
        _write_people(s, base, stats)
        return True
    except Exception as e:
        logger.error(f"[wholesale] sheet update for deal {deal_id} failed: {e}")
        return False


def resync_all():
    """Rewrite every deal's row (after the columns change). → number of rows."""
    from database import WholesalerDeal, get_session
    db = get_session()
    try:
        ids = [d.id for d in db.query(WholesalerDeal).order_by(WholesalerDeal.id).all()]
    finally:
        db.close()
    if sheet_id():
        s, base = _session()
        _check(s.post(f"{base}/values/Deals!A2:BZ:clear", json={}))
    return sum(1 for i in ids if sync_sheet(i))
