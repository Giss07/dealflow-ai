"""
HUD No-Response Warning (worker, daily 10 AM Pacific).

For HUD rows of the offer tracker (a HUD Case # and Status Sent / Pending /
Resubmit): once the bid has opened and a business day has passed with no
counter or acceptance, email the owner, Christian and Natalie once per bid.

  Bid Open Date      new column at the end. Filled from hudhomestore.gov (the
                     search's "BIDS OPEN" for the row's HUD Case #) only while
                     empty — never overwritten: on Extended listings the site's
                     date moves forward every day.
  No Response Alert  new column at the end: the date the warning went out.
  Resubmit           when a case's Status turns to Resubmit (the worker
                     remembers each case's last Status), both are cleared so
                     they refill for the new bid.

A response is: a counter or acceptance email for the case number in the
Gmail scanner's ledger, a Counter Date, or an [ACCEPTED…] note on the row —
on or after the bid open date.

Never changes Status; never touches Do Not Resubmit / Accepted / STP rows;
rows are found by HUD Case # and every write is row-checked (row_guard).
"""

import json
import logging
import os
import re
import time
from datetime import date, datetime, timedelta

import pytz

logger = logging.getLogger(__name__)
PT = pytz.timezone("America/Los_Angeles")

BOD = "Bid Open Date"
NRA = "No Response Alert"
WATCH_STATUSES = {"sent", "pending", "resubmit"}
NEVER_TOUCH = {"do not resubmit", "accepted", "stp"}
CASE_RE = re.compile(r"\b\d{3}-\d{6}\b")
HUD_SEARCH = "https://www.hudhomestore.gov/searchresult?citystate=CA"
HUD_FILTER = "https://www.hudhomestore.gov/SearchResult?handler=GetFilteredResult"
HUD_LISTING = "https://www.hudhomestore.gov/propertydetails?caseNumber={case}"
HUD_BID_RESULTS = "https://www.hudhomestore.gov/bidresults"
REQUEST_GAP = 2.0                       # seconds between hudhomestore.gov requests
RESPONSE_SUBJECT = re.compile(r"counter|accept", re.I)

STATUS_COL = "Status (/Accepted/Rejected/Counter)"


def norm_status(s):
    return " ".join(str(s or "").split()).lower()


def case_of(text):
    m = CASE_RE.search(str(text or ""))
    return m.group(0) if m else None


def parse_date(s):
    for fmt in ("%m/%d/%Y", "%Y-%m-%d", "%m/%d/%y"):
        try:
            return datetime.strptime(str(s).strip()[:10], fmt).date()
        except ValueError:
            pass
    return None


def recipients():
    owner_and_christian = [a.strip() for a in os.getenv("ALERT_EMAILS", "").split(",") if a.strip()] or \
                          [os.getenv("ALERT_EMAIL", "gescobarrei@gmail.com")]
    out = []
    for a in owner_and_christian + [os.getenv("AGENT_FOLLOWUP_TO", "natalietheinvestor@gmail.com")]:
        if a.lower() not in {x.lower() for x in out}:
            out.append(a)
    return out


# ── Business days ─────────────────────────────────────────────────────

def _nth_weekday(year, month, weekday, n):
    d = date(year, month, 1)
    d += timedelta(days=(weekday - d.weekday()) % 7)
    return d + timedelta(weeks=n - 1)


def _last_weekday(year, month, weekday):
    d = date(year, month + 1, 1) - timedelta(days=1) if month < 12 else date(year, 12, 31)
    return d - timedelta(days=(d.weekday() - weekday) % 7)


def federal_holidays(year):
    """US federal holidays (observed: Saturday → Friday, Sunday → Monday)."""
    fixed = [date(year, 1, 1), date(year, 6, 19), date(year, 7, 4), date(year, 11, 11), date(year, 12, 25)]
    observed = {d - timedelta(days=1) if d.weekday() == 5 else d + timedelta(days=1) if d.weekday() == 6 else d
                for d in fixed}
    return observed | {_nth_weekday(year, 1, 0, 3), _nth_weekday(year, 2, 0, 3), _last_weekday(year, 5, 0),
                       _nth_weekday(year, 9, 0, 1), _nth_weekday(year, 10, 0, 2), _nth_weekday(year, 11, 3, 4)}


def is_business_day(d):
    return d.weekday() < 5 and d not in federal_holidays(d.year) | federal_holidays(d.year + 1)


def next_business_day(d):
    d += timedelta(days=1)
    while not is_business_day(d):
        d += timedelta(days=1)
    return d


def warning_due(bid_open, today):
    """True once today is 1+ business day after the bid open date."""
    return bool(bid_open) and today >= next_business_day(bid_open)


# ── hudhomestore.gov ──────────────────────────────────────────────────

class HudSite:
    """The site's own search: page (for the anti-forgery token + cookie), then
    GetFilteredResult with the case number. One session per run, paced."""

    def __init__(self):
        import requests
        self.s = requests.Session()
        self.s.headers["User-Agent"] = "Mozilla/5.0 (DealFlow bid tracking)"
        self.token = None
        self.last = 0.0

    def _wait(self):
        gap = REQUEST_GAP - (time.time() - self.last)
        if gap > 0:
            time.sleep(gap)
        self.last = time.time()

    def lookup(self, case):
        """{'bid_open', 'listing_period', 'status', 'list_price'} or None when
        the case isn't listed (sold / under contract / withdrawn)."""
        if not self.token:
            self._wait()
            page = self.s.get(HUD_SEARCH, timeout=30)
            m = re.search(r'id="request-verification-token"[^>]*value="([^"]+)"', page.text)
            if not m:
                raise RuntimeError("hudhomestore.gov: no request token on the search page")
            self.token = m.group(1)
        self._wait()
        r = self.s.post(HUD_FILTER, headers={"RequestVerificationToken": self.token},
                        data={"citystate": case, "zoom": "10", "isdefault": "0"}, timeout=30)
        r.raise_for_status()
        hit = next((p for p in (r.json().get("searchresult") or [])
                    if str(p.get("propertyCaseNumber", "")).startswith(case)), None)
        if not hit:
            return None
        return {"bid_open": hit.get("bidOpenDate") or "", "listing_period": hit.get("listingPeriod") or "",
                "status": hit.get("propertyStatus") or "", "list_price": hit.get("listPrice")}


# ── Responses ─────────────────────────────────────────────────────────

def _ledger_responses():
    """{case: [processed date]} for counter / acceptance emails in the scanner's ledger."""
    from database import ProcessedEmail, get_session
    out = {}
    db = get_session()
    try:
        cutoff = datetime.utcnow() - timedelta(days=120)
        for e in db.query(ProcessedEmail).filter(ProcessedEmail.processed_at >= cutoff).all():
            c = case_of(e.subject)
            if c and RESPONSE_SUBJECT.search(e.subject or ""):
                out.setdefault(c, []).append(e.processed_at.date())
    finally:
        db.close()
    return out


def responded(case, bid_open, record, ledger):
    """Why this bid counts as answered, or None."""
    if any(d >= bid_open for d in ledger.get(case, [])):
        return "counter / acceptance email received"
    cd = parse_date(record.get("Counter Date"))
    if cd and cd >= bid_open:
        return f"counter recorded {cd:%m/%d}"
    for m in re.finditer(r"\[(?:LIKELY )?ACCEPTED[^\]]*?(\d{1,2}/\d{1,2}/\d{4})\]", str(record.get("Notes") or "")):
        d = parse_date(m.group(1))
        if d and d >= bid_open:
            return "acceptance noted"
    return None


# ── Per-case Status memory (for "turned to Resubmit") ─────────────────

def _load_states():
    from database import AppSetting, get_session
    db = get_session()
    try:
        row = db.get(AppSetting, "hud_case_status")
        return json.loads(row.value) if row and row.value else {}
    finally:
        db.close()


def _save_states(states):
    from database import AppSetting, get_session
    db = get_session()
    try:
        row = db.get(AppSetting, "hud_case_status") or AppSetting(key="hud_case_status")
        row.value, row.updated_at = json.dumps(states), datetime.utcnow()
        db.merge(row)
        db.commit()
    finally:
        db.close()


# ── The daily run ─────────────────────────────────────────────────────

def ensure_columns(sheet):
    """Add 'Bid Open Date' and 'No Response Alert' after the last header (no
    existing column moves). → header list."""
    headers = sheet.row_values(1)
    while headers and not str(headers[-1]).strip():
        headers.pop()
    for name in (BOD, NRA):
        if name not in headers:
            col = len(headers) + 1
            if sheet.col_count < col:
                sheet.add_cols(col - sheet.col_count)
            sheet.update_cell(1, col, name)                   # row 1: passes the row guard untouched
            headers.append(name)
            logger.info(f"[HUD_NO_RESPONSE] added column {name!r} at {col}")
    return headers


def email_html(item):
    from html import escape as e
    rows = [("Address", e(item["address"])), ("HUD Case #", e(item["case"])),
            ("Bid amount", e(item["bid"] or "—")), ("Bid open date", item["bid_open"].strftime("%m/%d/%Y")),
            ("Days since it opened", str(item["days"])), ("Tracker status", e(item["status"]))]
    table = "".join(f"<tr><td style='padding:4px 12px 4px 0;color:#555'>{k}</td><td style='padding:4px 0'>{v}</td></tr>"
                    for k, v in rows)
    return (f"<p><b>No counter or acceptance yet for {e(item['address'])}</b> — the bid opened "
            f"{item['bid_open']:%m/%d/%Y}, {item['days']} day{'s' if item['days'] != 1 else ''} ago. Please follow up.</p>"
            f"<table style='border-collapse:collapse;font-size:14px'>{table}</table>"
            f"<p><a href='{e(HUD_LISTING.format(case=item['case']))}'>HUD listing</a> · "
            f"<a href='{HUD_BID_RESULTS}'>HUD Bid Results</a></p>"
            f"<p style='color:#777;font-size:12px'>DealFlow HUD No-Response Warning — sent once per bid. "
            f"The tracker's Status was not changed.</p>")


def run(dry_run=False, today=None, sheet=None, site=None, send=None, ledger=None):
    """One daily pass. dry_run: read the sheet and hudhomestore.gov, write and
    send nothing. Returns a report: one entry per HUD row looked at."""
    import dealflow_updater as du
    from database import init_db
    init_db()
    today = today or datetime.now(PT).date()
    sheet = sheet or du.connect_to_sheet()                     # throttled + row-guarded writes
    site = site or HudSite()
    ledger = _ledger_responses() if ledger is None else ledger
    if send is None:
        from email_sender import send_via_resend
        send = lambda subject, html: send_via_resend(recipients(), subject, html)

    headers = sheet.row_values(1) if dry_run else ensure_columns(sheet)
    has_cols = BOD in headers and NRA in headers
    col = {h: i + 1 for i, h in enumerate(headers)}
    records = sheet.get_all_records()
    states, new_states = _load_states(), {}
    report = []
    for i, rec in enumerate(records):
        row = i + 2
        case = case_of(rec.get("HUD Case #"))
        if not case:
            continue
        status = norm_status(rec.get(STATUS_COL))
        new_states[case] = status
        if status in NEVER_TOUCH or status not in WATCH_STATUSES:
            continue
        entry = {"row": row, "address": str(rec.get("Address") or "").strip(), "case": case,
                 "status": str(rec.get(STATUS_COL) or "").strip(), "bid": str(rec.get("Purchase Contract Price") or "").strip(),
                 "bid_open": None, "action": None, "detail": ""}
        report.append(entry)
        bod_text = str(rec.get(BOD) or "").strip() if has_cols else ""
        nra_text = str(rec.get(NRA) or "").strip() if has_cols else ""
        # A new bid: Status turned to Resubmit since the last run → clear both so they refill.
        if status == "resubmit" and states.get(case) not in (None, "resubmit") and (bod_text or nra_text):
            if not dry_run:
                sheet.update_cell(row, col[BOD], "")
                sheet.update_cell(row, col[NRA], "")
            entry["detail"] += "resubmitted — dates cleared for the new bid; "
            bod_text = nra_text = ""
        bid_open = parse_date(bod_text)
        if not bid_open:
            try:
                hud = site.lookup(case)
            except Exception as e:
                entry["action"], entry["detail"] = "skipped", entry["detail"] + f"hudhomestore.gov lookup failed: {e}"
                continue
            if not hud or not parse_date(hud["bid_open"]):
                entry["action"], entry["detail"] = "waiting", entry["detail"] + "not listed on hudhomestore.gov — no bid open date"
                continue
            bid_open = parse_date(hud["bid_open"])
            entry["detail"] += f"bid open date {bid_open:%m/%d/%Y} from hudhomestore.gov ({hud['listing_period']}); "
            if not dry_run and has_cols:
                sheet.update_cell(row, col[BOD], bid_open.strftime("%m/%d/%Y"))
        entry["bid_open"] = bid_open
        entry["days"] = (today - bid_open).days
        if nra_text:
            entry["action"], entry["detail"] = "already warned", entry["detail"] + f"warning sent {nra_text}"
            continue
        if not warning_due(bid_open, today):
            entry["action"] = "waiting"
            entry["detail"] += f"warning due {next_business_day(bid_open):%m/%d/%Y} if no response"
            continue
        why = responded(case, bid_open, rec, ledger)
        if why:
            entry["action"], entry["detail"] = "answered", entry["detail"] + why
            continue
        entry["action"] = "WARN"
        subject = f"HUD No Response – {entry['address']}"
        if dry_run:
            entry["detail"] += f"would send “{subject}” to {', '.join(recipients())}"
            continue
        ok, err = send(subject, email_html(entry))
        if ok and has_cols:
            sheet.update_cell(row, col[NRA], today.strftime("%m/%d/%Y"))
        entry["detail"] += f"warning {'sent' if ok else 'FAILED: ' + str(err)}"
        logger.info(f"[HUD_NO_RESPONSE] {case} {entry['address']}: warning {'sent' if ok else 'failed'}")
    if not dry_run:
        _save_states({**states, **new_states})
    logger.info(f"[HUD_NO_RESPONSE_DONE] {len(report)} HUD row(s); "
                f"{sum(1 for e in report if e['action'] == 'WARN')} warning(s){' (dry run)' if dry_run else ''}")
    return report
