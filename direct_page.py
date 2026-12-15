"""
Email Agent (direct offers) on the Distressed Deals and Analyze Address cards,
plus the Settings page (name, phone, proof of funds). Routes live on the
Distressed Deals blueprint.

Nothing is sent from here: Create draft puts the email in the owner's Gmail
Drafts; she reviews it and presses Send herself. The worker does the rest
(direct_offers.run). A property already in the agent's offer tracker (any tab)
can't be emailed directly.
"""

import logging
from datetime import datetime

from flask import Response, jsonify, redirect, render_template, request

import direct_offers as do
import distressed_report as report
import tracker_sheet
from distressed_page import _listing_for, _money_or_none, bp

logger = logging.getLogger(__name__)

MAX_POF_BYTES = 10 * 1024 * 1024
ACTIVE = ("draft", "sent")


def _card(args):
    zip_code, lst = _listing_for(args)
    return report.card(zip_code, lst) if lst else None


def _natalie_block(address):
    """Why this property can't be emailed directly, or None."""
    try:
        hit = tracker_sheet.find_property(address)
    except Exception as e:
        logger.warning(f"[direct] tracker check failed for {address}: {e}")
        return "Couldn't check the offer tracker right now — try again in a minute."
    if hit:
        where = "Do Not Resubmit" if hit["tab"] == tracker_sheet.DO_NOT_RESUBMIT_TAB else (
            "the tracker" if hit["where"] == "tracker" else hit["tab"])
        return (f"Already in Natalie's tracker ({where}, row {hit['row']}). "
                f"Don't email the listing agent directly.")
    return None


@bp.route("/api/direct/prepare")
def direct_prepare():
    args = request.args.to_dict()
    card = _card(args)
    if not card:
        return jsonify({"error": "Property not found"}), 404
    block = _natalie_block(card["address"])
    if block:
        return jsonify({"blocked": block})
    existing = do.latest_for(card["address"])
    if existing and existing.status in ACTIVE:
        return jsonify({"existing": do.card_info(existing)})
    try:
        offer = _money_or_none(args.get("offer"), "Offer") or card.get("mao")
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    agent = do.agent_info(card["address"])
    me = do.owner()
    has_pof = do.POF_ENABLED and do.proof_of_funds() is not None
    import gmail_user
    return jsonify({
        "address": card["address"], "agent": agent, "me": me, "has_pof": has_pof,
        "gmail_connected": gmail_user.connected(), "pof_enabled": do.POF_ENABLED,
        "subject": do.default_subject(card["address"]), "offer": offer,
        "body": do.default_body(card["address"], offer or 0, agent["name"], me, has_pof),
        "previous": do.card_info(existing) if existing else None,
    })


@bp.route("/api/direct/body")
def direct_body():
    """The default body for a changed offer / attachment choice (the preview re-renders it)."""
    try:
        offer = _money_or_none(request.args.get("offer"), "Offer") or 0
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    return jsonify({"body": do.default_body(request.args.get("address", ""), offer, request.args.get("agent", ""),
                                            do.owner(), request.args.get("pof") == "1")})


@bp.route("/api/direct/draft", methods=["POST"])
def direct_draft():
    body = request.get_json(silent=True) or {}
    card = _card(body)
    if not card:
        return jsonify({"error": "Property not found"}), 404
    block = _natalie_block(card["address"])
    if block:
        return jsonify({"error": block}), 409
    existing = do.latest_for(card["address"])
    if existing and existing.status in ACTIVE:
        return jsonify({"error": "This property already has a direct offer in progress", "existing": do.card_info(existing)}), 409
    to = (body.get("to") or "").strip()
    subject = (body.get("subject") or "").strip()
    text = (body.get("body") or "").strip()
    if "@" not in to or " " in to or len(to) > 200:
        return jsonify({"error": "Enter the agent's email address"}), 400
    if not subject or not text:
        return jsonify({"error": "Subject and message can't be empty"}), 400
    try:
        offer = _money_or_none(body.get("offer"), "Offer")
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    if not offer:
        return jsonify({"error": "Enter your offer"}), 400
    agent = body.get("agent") or {}
    agent = {k: str(agent.get(k) or "")[:200] for k in ("name", "phone", "brokerage")}
    import gmail_user
    try:
        o, url = do.create(card, to, subject, text, offer, bool(body.get("attach_pof")), agent)
    except gmail_user.NotConnected as e:
        return jsonify({"error": str(e)}), 503
    except ValueError as e:
        return jsonify({"error": str(e)}), 400
    except Exception as e:
        logger.error(f"[direct] draft failed for {card['address']}: {e}", exc_info=True)
        return jsonify({"error": f"Couldn't create the Gmail draft: {type(e).__name__}"}), 502
    return jsonify({"direct": do.card_info(o), "draft_url": url})


@bp.route("/api/direct/<int:offer_id>/stop", methods=["POST"])
def direct_stop(offer_id):
    o = do.stop(offer_id, "by you")
    if not o:
        return jsonify({"error": "Not found"}), 404
    return jsonify({"direct": do.card_info(o)})


# ── Settings ──────────────────────────────────────────────────────────

@bp.route("/settings", methods=["GET", "POST"])
def settings_page():
    import gmail_user
    saved = False
    if request.method == "POST":
        do.set_setting("direct_name", (request.form.get("name") or "").strip()[:100])
        do.set_setting("direct_email", (request.form.get("email") or "").strip()[:200])
        saved = True
    pof = do.proof_of_funds()
    return render_template("settings.html", me=do.owner(), pof_name=pof[0] if pof else None, saved=saved,
                           gmail_connected=gmail_user.connected(), sheet_id=do.sheet_id(),
                           error=request.args.get("error"), uploaded=request.args.get("uploaded"))


@bp.route("/settings/pof", methods=["GET", "POST"])
def settings_pof():
    from database import StoredFile, get_session
    if request.method == "GET":
        pof = do.proof_of_funds()
        if not pof:
            return redirect("/settings")
        return Response(pof[1], mimetype=pof[2],
                        headers={"Content-Disposition": f'inline; filename="{pof[0]}"'})
    f = request.files.get("pof")
    if not f or not f.filename:
        return redirect("/settings?error=Choose+a+PDF")
    data = f.read(MAX_POF_BYTES + 1)
    if len(data) > MAX_POF_BYTES:
        return redirect("/settings?error=The+PDF+is+over+10+MB")
    if not data.startswith(b"%PDF"):
        return redirect("/settings?error=That+isn%27t+a+PDF")
    db = get_session()
    try:
        db.merge(StoredFile(name="pof", filename=f.filename[:255], content_type="application/pdf",
                            data=data, uploaded_at=datetime.utcnow()))
        db.commit()
    finally:
        db.close()
    return redirect("/settings?uploaded=1")
