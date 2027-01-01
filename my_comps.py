"""
The owner's own comps ("+ Add my own comp" in the comp picker, on Distressed
Deals and Analyze Address).

A comp is looked up with the Zillow source DealFlow already uses (the
property-details call): its last sale from the price history — sold price,
date and Zillow's $/sqft — plus sqft and the distance from the subject. When
no sale is found she types the numbers herself.

Her comps count in the ARV like the others (the same rule: median comp + size
adjustment, held between the lowest and highest comp) but are never dropped by
the automatic filters (public record only, fixer, lot size, $/sqft outlier):
she picked them on purpose. They can be ticked for the tracker and made the
Anchor. Saved by property address; "reset" in the picker removes them.
Routes live on the Distressed Deals blueprint.
"""

import json
import logging
import re
from datetime import datetime

from flask import jsonify, request

from distressed_page import bp

logger = logging.getLogger(__name__)
MAX_MINE = 10


def _key(address):
    import tracker_sheet as ts
    street, z, _ = ts.address_key(address)
    return f"{street}|{z}"


def load_many(addresses):
    """{address: [comps]} for the given subject addresses (one query)."""
    from database import PropertyComps, get_session
    keys = {_key(a): a for a in addresses if a}
    if not keys:
        return {}
    db = get_session()
    try:
        rows = db.query(PropertyComps).filter(PropertyComps.address_key.in_(list(keys))).all()
        return {keys[r.address_key]: json.loads(r.comps or "[]") for r in rows}
    finally:
        db.close()


def load(address):
    return load_many([address]).get(address, [])


def save(address, comps):
    from database import PropertyComps, get_session
    db = get_session()
    try:
        row = db.query(PropertyComps).filter(PropertyComps.address_key == _key(address)).first()
        if not comps:
            if row:
                db.delete(row)
        else:
            row = row or PropertyComps(address_key=_key(address))
            row.address, row.comps, row.updated_at = address, json.dumps(comps), datetime.utcnow()
            db.merge(row) if row.id else db.add(row)
        db.commit()
    finally:
        db.close()
    return comps


def annotate(cards):
    """card['my_comps'] on every card (one query)."""
    mine = load_many([c.get("address") for c in cards])
    for c in cards:
        c["my_comps"] = mine.get(c.get("address"), [])
    return cards


def _num(v, upper):
    if v in (None, ""):
        return None
    try:
        n = float(str(v).replace("$", "").replace(",", ""))
    except ValueError:
        raise ValueError("Numbers only, please")
    if not 0 < n <= upper:
        raise ValueError("That number looks off")
    return n


def clean(c):
    """Validate one comp from the page → the stored form."""
    address = " ".join(str(c.get("address") or "").split())[:300]
    if len(address) < 5:
        raise ValueError("Enter the comp's address")
    price = _num(c.get("sold_price"), 50_000_000)
    sqft = _num(c.get("sqft"), 100_000)
    if not price or not sqft:
        raise ValueError(f"Enter the sold price and sqft for {address}")
    date = str(c.get("sold_date") or "").strip()[:10]
    if date and not re.fullmatch(r"\d{4}-\d{2}-\d{2}", date):
        raise ValueError("Sold date must be a date")
    url = str(c.get("url") or "").strip()[:500]
    if url and not re.match(r"https?://", url):
        url = ""
    dist = c.get("distance_mi")
    ppsf = _num(c.get("listed_ppsf"), 100_000) if c.get("listed_ppsf") not in (None, "") else None
    return {"address": address, "sold_price": round(price), "sold_date": date, "sqft": round(sqft),
            "price_per_sqft": round(price / sqft, 1), "listed_ppsf": round(ppsf) if ppsf else None,
            "distance_mi": round(float(dist), 2) if isinstance(dist, (int, float)) else None,
            "url": url, "remodeled": "UNKNOWN", "in_arv": True, "mine": True,
            "typed": bool(c.get("typed"))}


def lookup(address, subject_address):
    """The comp's last sale from the Zillow source → {'found', ...fields}."""
    import mcp_server
    from flip_analysis import miles_between
    d = mcp_server._call_openweb_ninja_address(address)
    if isinstance(d, dict) and "error" in d:
        return {"found": False, "address": address, "note": f"Lookup failed: {d['error']}"}
    if not d:
        return {"found": False, "address": address, "note": "Zillow has no property at that address — type the sale in."}
    addr = d.get("address") or {}
    full = (f"{d.get('streetAddress') or addr.get('streetAddress') or ''}, {d.get('city') or addr.get('city') or ''}, "
            f"{d.get('state') or addr.get('state') or 'CA'} {d.get('zipcode') or addr.get('zipcode') or ''}").strip(", ")
    url = d.get("hdpUrl") or ""
    url = ("https://www.zillow.com" + url) if url.startswith("/") else url
    sale = next((e for e in sorted(d.get("priceHistory") or [], key=lambda e: e.get("date") or "", reverse=True)
                 if str(e.get("event") or "").lower() == "sold" and e.get("price")), None)
    dist = None
    subj = mcp_server._detail_cached(subject_address) if subject_address else None
    if subj and subj.get("latitude") and d.get("latitude"):
        dist = round(miles_between(subj["latitude"], subj["longitude"], d["latitude"], d["longitude"]), 2)
    out = {"address": full or address, "sqft": d.get("livingArea"), "distance_mi": dist, "url": url,
           "beds": d.get("bedrooms"), "home_type": d.get("homeType")}
    if not sale:
        return {**out, "found": False, "note": "No sale found on Zillow — type the sold price and date."}
    return {**out, "found": True, "sold_price": sale["price"], "sold_date": str(sale["date"])[:10],
            "listed_ppsf": sale.get("pricePerSquareFoot"),
            "price_per_sqft": round(sale["price"] / d["livingArea"], 1) if d.get("livingArea") else None}


@bp.route("/api/comps/lookup", methods=["POST"])
def comps_lookup():
    body = request.get_json(silent=True) or {}
    address = " ".join(str(body.get("address") or "").split())
    if len(address) < 5:
        return jsonify({"error": "Enter the comp's address"}), 400
    try:
        return jsonify(lookup(address, body.get("subject") or ""))
    except Exception as e:
        logger.error(f"[my comps] lookup failed for {address}: {e}", exc_info=True)
        return jsonify({"found": False, "address": address, "note": "Lookup failed — type the sale in."})


@bp.route("/api/comps/mine", methods=["POST", "DELETE"])
def comps_mine():
    body = request.get_json(silent=True) or {}
    subject = " ".join(str(body.get("subject") or request.args.get("subject") or "").split())
    if len(subject) < 5:
        return jsonify({"error": "Which property?"}), 400
    if request.method == "DELETE":
        save(subject, [])
        return jsonify({"my_comps": []})
    comps = body.get("comps") or []
    if not isinstance(comps, list) or len(comps) > MAX_MINE:
        return jsonify({"error": f"Up to {MAX_MINE} of your own comps"}), 400
    try:
        cleaned = [clean(c) for c in comps]
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    if len({c["address"].lower() for c in cleaned}) != len(cleaned):
        return jsonify({"error": "That comp is already in the list"}), 400
    return jsonify({"my_comps": save(subject, cleaned)})
