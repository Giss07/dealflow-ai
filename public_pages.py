"""
Public pages (no login): /about (the app's home page) and /privacy — what the
Google sign-in's consent screen links to. Everything else stays behind the
dashboard login (app.py check_auth).
"""

from flask import Blueprint, render_template

bp = Blueprint("public", __name__)

PUBLIC_PATHS = {"/about", "/privacy"}
CONTACT_EMAIL = "gescobarrei@gmail.com"
UPDATED = "December 15, 2026"


@bp.route("/about")
def about():
    return render_template("public_about.html", contact=CONTACT_EMAIL)


@bp.route("/privacy")
def privacy():
    return render_template("public_privacy.html", contact=CONTACT_EMAIL, updated=UPDATED)
