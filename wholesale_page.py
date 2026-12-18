"""
Wholesaler Deals page (/wholesaler-deals): save a deal another wholesaler sent,
analyze it with the owner's own numbers, track its status and who sent it.
Routes live on the Distressed Deals blueprint. The agent's offer tracker is
never touched.
"""

import json
import logging
import re
import threading
from datetime import date, datetime

from flask import jsonify, render_template, request

import wholesaler_deals as wd
from database import AddressAnalysis, Wholesaler, WholesalerDeal, get_session
from distressed_page import _money_or_none, bp

logger = logging.getLogger(__name__)


def _analyze_then_finish(analysis_id, query, deal_id):
    import analyze_page
    try:
        analyze_page._run_analysis(analysis_id, query)
    finally:
        wd.finish(deal_id)


def _deal_json(deal, w, analysis_status):
    r = json.loads(deal.result or "{}")
    return {"id": deal.id, "received": deal.received_date, "source": deal.source, "address": deal.address,
            "deadline": deal.deadline, "photos_url": deal.photos_url, "notes": deal.notes, "status": deal.status,
            "analysis_id": deal.analysis_id, "analysis": analysis_status, "error": r.get("error"),
            "zillow_url": r.get("zillow_url"), "arv_explain": r.get("arv_explain"), "comps": r.get("comps") or [],
            "unpriced_reason": r.get("unpriced_reason"), "off_market": r.get("off_market"),
            "wholesaler": {"id": w.id, "name": w.name, "company": w.company, "phone": w.phone, "email": w.email} if w else None,
            **wd.compare(deal)}


@bp.route("/wholesaler-deals")
def wholesale_page():
    return render_template("wholesale.html", statuses=wd.STATUSES, sources=wd.SOURCES)


@bp.route("/api/wholesale/deals")
def wholesale_list():
    db = get_session()
    try:
        deals = db.query(WholesalerDeal).order_by(WholesalerDeal.id.desc()).all()
        people = {w.id: w for w in db.query(Wholesaler).all()}
        runs = {a.id: a.status for a in db.query(AddressAnalysis).filter(
            AddressAnalysis.id.in_([d.analysis_id for d in deals if d.analysis_id] or [0])).all()}
        return jsonify({"deals": [_deal_json(d, people.get(d.wholesaler_id), runs.get(d.analysis_id)) for d in deals],
                        "wholesalers": wd.wholesaler_stats(db),
                        "sheet_url": f"https://docs.google.com/spreadsheets/d/{wd.sheet_id()}" if wd.sheet_id() else None})
    finally:
        db.close()


def _text(body, key, limit=200):
    return " ".join(str(body.get(key) or "").split())[:limit]


@bp.route("/api/wholesale/deals", methods=["POST"])
def wholesale_create():
    body = request.get_json(silent=True) or {}
    address = _text(body, "address", 300)
    if len(address) < 8:
        return jsonify({"error": "Enter the property address"}), 400
    try:
        asking = _money_or_none(body.get("asking"), "Asking price")
        their_arv = _money_or_none(body.get("their_arv"), "Their ARV")
        their_rehab = _money_or_none(body.get("their_rehab"), "Their rehab", upper=5_000_000)
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    if not asking:
        return jsonify({"error": "Enter their asking price"}), 400
    name, email = _text(body, "name"), _text(body, "email")
    if not name and not _text(body, "company"):
        return jsonify({"error": "Enter the wholesaler's name or company"}), 400
    if email and not re.fullmatch(r"[^@\s]+@[^@\s]+\.[^@\s]+", email):
        return jsonify({"error": "That email doesn't look right"}), 400
    photos = _text(body, "photos_url", 1000)
    if photos and not re.match(r"https?://", photos):
        return jsonify({"error": "The photos link should start with http"}), 400
    source = _text(body, "source", 50)
    manual = body.get("mode") == "manual"            # "I'll enter my own numbers": no analysis
    db = get_session()
    try:
        w = wd.find_or_create_wholesaler(db, name, _text(body, "company"), _text(body, "phone", 50), email)
        a = None
        if not manual:
            a = AddressAnalysis(query=address, asking_price=asking, status="running")
            db.add(a)
            db.flush()
        deal = WholesalerDeal(wholesaler_id=w.id, received_date=_text(body, "received", 20) or date.today().isoformat(),
                              source=source if source in wd.SOURCES else (source or "Other"), address=address,
                              asking=asking, their_arv=their_arv, their_rehab=their_rehab,
                              deadline=_text(body, "deadline", 30), photos_url=photos,
                              notes=str(body.get("notes") or "")[:4000], status="New",
                              analysis_id=a.id if a else None,
                              work=json.dumps({"mode": "manual" if manual else "auto"}))
        db.add(deal)
        db.commit()
        deal_id, analysis_id = deal.id, (a.id if a else None)
    finally:
        db.close()
    wd.sync_sheet(deal_id)                      # the row appears right away; numbers follow
    if analysis_id:
        threading.Thread(target=_analyze_then_finish, args=(analysis_id, address, deal_id), daemon=True,
                         name=f"wholesale-{deal_id}").start()
    logger.info(f"[wholesale] deal {deal_id} saved: {address} asking ${asking:,} — "
                + (f"analysis {analysis_id} started" if analysis_id else "manual numbers"))
    return jsonify({"id": deal_id, "analysis_id": analysis_id})


@bp.route("/api/wholesale/deals/<int:deal_id>/work", methods=["POST"])
def wholesale_work(deal_id):
    """Save the owner's edits on a card: arv, rehab, fee (blank = back to the
    analysis / $0), comps, photos_url, notes — any subset."""
    body = request.get_json(silent=True) or {}
    changes = {k: body[k] for k in ("arv", "rehab", "fee", "comps", "photos_url", "notes") if k in body}
    if not changes:
        return jsonify({"error": "Nothing to save"}), 400
    try:
        deal = wd.update_work(deal_id, changes)
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    if not deal:
        return jsonify({"error": "Not found"}), 404
    db = get_session()
    try:
        w = db.get(Wholesaler, deal.wholesaler_id)
        a = db.get(AddressAnalysis, deal.analysis_id) if deal.analysis_id else None
        return jsonify(_deal_json(deal, w, a.status if a else None))
    finally:
        db.close()


@bp.route("/api/wholesale/deals/<int:deal_id>/status", methods=["POST"])
def wholesale_status(deal_id):
    """Status change. To Watching: save the listing's Zillow status, price and
    today's date (wholesale_watch.start). Away from Watching: stop watching."""
    import wholesale_watch
    status = (request.get_json(silent=True) or {}).get("status")
    if status not in wd.STATUSES:
        return jsonify({"error": "Unknown status"}), 400
    db = get_session()
    try:
        deal = db.get(WholesalerDeal, deal_id)
        if not deal:
            return jsonify({"error": "Not found"}), 404
        was = deal.status
        if status == wholesale_watch.WATCHING and was != status:
            import agent_followup
            wholesale_watch.start(deal, agent_followup.check_listing)
        elif was == wholesale_watch.WATCHING and status != was:
            wholesale_watch.stop(deal, f"status set to {status}")
        deal.status, deal.updated_at = status, datetime.utcnow()
        db.commit()
        db.refresh(deal)
        w = db.get(Wholesaler, deal.wholesaler_id)
        a = db.get(AddressAnalysis, deal.analysis_id) if deal.analysis_id else None
        out = _deal_json(deal, w, a.status if a else None)
    finally:
        db.close()
    wd.sync_sheet(deal_id)
    return jsonify({"ok": True, "status": status, "deal": out})


@bp.route("/api/wholesale/deals/<int:deal_id>", methods=["DELETE"])
def wholesale_delete(deal_id):
    """Delete a deal completely (card, record, sheet row); the wholesaler stays."""
    address = wd.delete_deal(deal_id)
    if address is None:
        return jsonify({"error": "Not found"}), 404
    return jsonify({"ok": True, "deleted": deal_id, "address": address})
