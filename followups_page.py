"""
/followups: the log of the daily agent follow-up emails (agent_followup.py) —
what was sent, to whom, when, and whether Resend accepted it. Read-only.
Routes live on the Distressed Deals blueprint.
"""

from flask import render_template_string

from database import FollowupReminder, get_session
from distressed_page import bp

PAGE = """<!DOCTYPE html>
<html lang="en"><head><meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>Follow-ups — DealFlow</title>
<style>
  body { font-family: -apple-system, BlinkMacSystemFont, 'Segoe UI', sans-serif; background: #0f172a; color: #e2e8f0;
         margin: 0; padding: 16px; }
  .wrap { max-width: 1100px; margin: 0 auto; }
  header { display: flex; justify-content: space-between; align-items: center; margin-bottom: 6px; }
  h1 { font-size: 22px; margin: 0; }
  a { color: #93c5fd; }
  .back { color: #94a3b8; text-decoration: none; font-size: 14px; }
  .hint { color: #94a3b8; font-size: 13px; margin: 0 0 16px; }
  .r { background: #1e293b; border: 1px solid #334155; border-radius: 12px; padding: 12px 14px; margin-bottom: 10px; }
  .top { display: flex; justify-content: space-between; gap: 10px; flex-wrap: wrap; }
  .a { font-weight: 600; }
  .m { color: #94a3b8; font-size: 13px; margin-top: 3px; }
  .k { font-size: 11px; font-weight: 700; padding: 3px 8px; border-radius: 999px; background: #1e3a8a; color: #bfdbfe; white-space: nowrap; }
  .k.status { background: #713f12; color: #facc15; }
  .k.fail { background: #7f1d1d; color: #fca5a5; }
  details { margin-top: 6px; font-size: 13px; color: #cbd5e1; }
  pre { white-space: pre-wrap; font-family: inherit; margin: 6px 0 0; }
  .empty { color: #94a3b8; padding: 30px 0; text-align: center; }
</style></head><body><div class="wrap">
<header><h1>Agent follow-ups</h1><a class="back" href="/">← Dashboard</a></header>
<p class="hint">Daily at 9 AM Pacific: tracker rows with Lead Source “Other”, Status “Sent”, sent 14–60 days ago.
Still for sale → email to the agent (cc you), at most twice, 14 days apart. Pending / sold → an alert to you.</p>
{% for r in rows %}
<div class="r">
  <div class="top">
    <div><div class="a">{{ r.address }}</div>
      <div class="m">{{ r.created_at.strftime('%b %-d, %Y %-I:%M %p') }} UTC · to {{ r.sent_to }} · row {{ r.sheet_row }}
        · offer {{ r.offer or '—' }} sent {{ r.sent_date }}{% if r.list_price %} · listed ${{ '{:,.0f}'.format(r.list_price) }}{% endif %}{% if r.days_on_market is not none %} · {{ r.days_on_market }} days on market{% endif %}</div></div>
    <span class="k {{ 'fail' if not r.success else ('status' if r.kind.startswith('status') else '') }}">
      {{ 'FAILED' if not r.success else (r.kind == 'agent' and 'Reminder to agent' or r.kind.replace('status_', '').upper() + ' alert') }}</span>
  </div>
  <details><summary>{{ r.subject }}</summary><pre>{{ r.body }}</pre>{% if r.error %}<pre>Error: {{ r.error }}</pre>{% endif %}</details>
</div>
{% else %}
<div class="empty">No follow-ups sent yet.</div>
{% endfor %}
</div></body></html>"""


@bp.route("/followups")
def followups():
    db = get_session()
    try:
        rows = db.query(FollowupReminder).order_by(FollowupReminder.created_at.desc()).limit(300).all()
        return render_template_string(PAGE, rows=rows)
    finally:
        db.close()
