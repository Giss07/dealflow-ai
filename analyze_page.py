"""
Analyze Address page: one property — listed or off-market — through the same
comps, ARV rule, rehab tiers and max offer as Distressed Deals, shown on the
same card (editable ARV / rehab / fee, See comps, Add to Tracker).

An analysis takes 20-90 seconds (the ZIP's sold homes plus comp details), so,
like a search, POST starts a background thread and the page polls the
AddressAnalysis row. Routes live on the Distressed Deals blueprint.

Nothing here submits an offer; Add to Tracker goes through
/api/distressed/tracker with this run's analysis_id.
"""

import json
import logging
import threading
from datetime import datetime, timedelta

from flask import jsonify, render_template, request

import distressed_report as report
from database import AddressAnalysis, get_session
from distressed_page import (_decisions, _mark_direct, _mark_my_comps, _mark_tracker, _money_or_none, apply_decisions, bp)

logger = logging.getLogger(__name__)

STALE_AFTER = timedelta(minutes=15)
RECENT = 8


def _run_analysis(analysis_id, query):
    db = get_session()
    try:
        import mcp_server                        # inside the try: see distressed_page._run_search
        data = json.loads(mcp_server.analyze_address(query))
        row = db.get(AddressAnalysis, analysis_id)
        if data.get("status") == "ok":
            row.status, row.zip_code, row.result = "completed", data["zip"], json.dumps(data["listing"])
        else:
            row.status, row.error_message = "failed", data.get("error") or "analysis failed"
        row.completed_at = datetime.utcnow()
        db.commit()
    except Exception as e:
        logger.error(f"[analyze] {analysis_id} failed: {e}", exc_info=True)
        db.rollback()
        row = db.get(AddressAnalysis, analysis_id)
        if row:
            row.status, row.error_message = "failed", f"{type(e).__name__}: {str(e)[:300]}"
            row.completed_at = datetime.utcnow()
            db.commit()
    finally:
        db.close()


def _expire_stale(db):
    cutoff = datetime.utcnow() - STALE_AFTER
    for row in db.query(AddressAnalysis).filter(AddressAnalysis.status == "running",
                                                AddressAnalysis.created_at < cutoff):
        row.status, row.error_message = "failed", "stopped before finishing (server restarted?)"
    db.commit()


def analysis_card(row):
    """The Distressed Deals card for a finished run, plus what this page adds:
    the asking price and whether the property is for sale."""
    lst = json.loads(row.result)
    card = report.card(row.zip_code, lst)
    card.update({"asking_price": row.asking_price, "home_status": lst.get("home_status"),
                 "off_market": not lst.get("for_sale"), "beds": lst.get("beds"), "baths": lst.get("baths"),
                 "year_built": (lst.get("analysis") or {}).get("year_built") or lst.get("year")})
    return card


@bp.route("/analyze")
def analyze_page():
    from flip_calculator import DEFAULTS
    return render_template("analyze.html", wholesale_fee=int(DEFAULTS["wholesale_fee"]))


@bp.route("/api/analyze", methods=["POST"])
def start_analysis():
    body = request.get_json(silent=True) or {}
    query = " ".join(str(body.get("query") or "").split())
    if len(query) < 5:
        return jsonify({"error": "Enter an address or paste a Zillow link"}), 400
    if len(query) > 500:
        return jsonify({"error": "That's too long for an address"}), 400
    try:
        asking = _money_or_none(body.get("asking"), "Asking price")
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    db = get_session()
    try:
        _expire_stale(db)
        row = AddressAnalysis(query=query, asking_price=asking, status="running")
        db.add(row)
        db.commit()
        analysis_id = row.id
    finally:
        db.close()
    threading.Thread(target=_run_analysis, args=(analysis_id, query), daemon=True,
                     name=f"analyze-{analysis_id}").start()
    logger.info(f"[analyze] {analysis_id} started: {query!r}" + (f" asking ${asking:,}" if asking else ""))
    return jsonify({"id": analysis_id})


@bp.route("/api/analyze/<int:analysis_id>")
def analysis_status(analysis_id):
    db = get_session()
    try:
        _expire_stale(db)
        row = db.get(AddressAnalysis, analysis_id)
        if not row:
            return jsonify({"error": "Not found"}), 404
        out = {"id": row.id, "query": row.query, "asking": row.asking_price, "status": row.status,
               "error": row.error_message, "card": None, "tracker_error": None,
               "started": row.created_at.isoformat() + "Z" if row.created_at else None}
        if row.status == "completed" and row.result:
            card = analysis_card(row)
            out["tracker_error"] = _mark_tracker([card])
            apply_decisions([card], _decisions(db))
            _mark_direct([card])
            _mark_my_comps([card])
            out["card"] = card
        return jsonify(out)
    finally:
        db.close()


@bp.route("/api/analyze/<int:analysis_id>/asking", methods=["POST"])
def set_asking(analysis_id):
    """Change (or clear) the asking price of a finished run."""
    try:
        asking = _money_or_none((request.get_json(silent=True) or {}).get("asking"), "Asking price")
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    db = get_session()
    try:
        row = db.get(AddressAnalysis, analysis_id)
        if not row:
            return jsonify({"error": "Not found"}), 404
        row.asking_price = asking
        db.commit()
        return jsonify({"ok": True, "asking": asking})
    finally:
        db.close()


@bp.route("/api/analyze/recent")
def recent_analyses():
    db = get_session()
    try:
        _expire_stale(db)
        rows = db.query(AddressAnalysis).order_by(AddressAnalysis.id.desc()).limit(RECENT).all()
        out = []
        for r in rows:
            card = analysis_card(r) if r.status == "completed" and r.result else None
            out.append({"id": r.id, "query": r.query, "status": r.status,
                        "address": card["address"] if card else None, "asking": r.asking_price,
                        "mao": card["mao"] if card else None,
                        "when": r.created_at.isoformat() + "Z" if r.created_at else None})
        return jsonify({"analyses": out})
    finally:
        db.close()
