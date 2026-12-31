"""
HUD No-Response Warning (worker, daily 10 AM Pacific).

For HUD rows of the offer tracker (a HUD Case # and Status Sent / Pending /
Resubmit): once the bid has opened and a business day has passed with no
counter or acceptance, email the owner, Christian and Natalie once per bid.

  Bid Open Date      new column at the end, filled only while empty — never
                     overwritten. Exclusive listings: the search's "BIDS OPEN"
                     for the row's HUD Case # on hudhomestore.gov. Extended
                     listings (bids open daily; the site's date moves forward
                     every day): the next business day after the row's Sent Date.
  No Response Alert  new column at the end: the date the warning went out.
  Resubmit           when a case's Status turns to Resubmit (the worker
                     remembers each case's last Status), both are cleared so
                     they refill for the new bid.

A response is: a counter or acceptance email for the case number in the
Gmail scanner's ledger, a Counter Date, or an [ACCEPTED…] note on the row —
on or after the bid open date.

HUD Delisted (owner's rule, 12/30/2026): a watched row that is no longer
listed on hudhomestore.gov and never got a counter or acceptance → one email
"HUD Delisted – <address>" to the same people; the date goes in the new
"Delisted Alert" column (once per property). Rows are looked up by HUD Case #;
a HUD row (Lead Source HUD) with no case number is looked up by its address.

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
DELISTED = "Delisted Alert"
DELISTED_LINE = "This property is no longer on HUD Homestore — likely under contract with another buyer."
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


ZILLOW_WORDS = {"FOR_SALE": "For Sale", "PENDING": "Pending", "RECENTLY_SOLD": "Sold", "SOLD": "Sold",
                "OFF_MARKET": "Off Market", "OTHER": "Other (usually under contract)", "FOR_RENT": "For Rent",
                "FORECLOSED": "Foreclosed", "PRE_FORECLOSURE": "Pre-foreclosure"}


def zillow_status(listing):
    """check_mls_status → the property's current Zillow status in words."""
    if listing.get("status") == "error":
        return "Unavailable (Zillow lookup failed)"
    if listing.get("found") is False:
        return "Not found on Zillow"
    hs = (listing.get("home_status") or "").upper()
    ct = str(listing.get("contingent_type") or "").upper()
    if hs == "FOR_SALE" and ct:
        return "Under Contract" if "UNDER" in ct else "Contingent"
    return ZILLOW_WORDS.get(hs) or (hs.replace("_", " ").title() if hs else "Unknown")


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

    def _search(self, text):
        if not self.token:
            self._wait()
            page = self.s.get(HUD_SEARCH, timeout=30)
            m = re.search(r'id="request-verification-token"[^>]*value="([^"]+)"', page.text)
            if not m:
                raise RuntimeError("hudhomestore.gov: no request token on the search page")
            self.token = m.group(1)
        self._wait()
        r = self.s.post(HUD_FILTER, headers={"RequestVerificationToken": self.token},
                        data={"citystate": text, "zoom": "10", "isdefault": "0"}, timeout=30)
        r.raise_for_status()
        return r.json().get("searchresult") or []

    @staticmethod
    def _info(hit):
        return {"case": hit.get("propertyCaseNumber") or "", "bid_open": hit.get("bidOpenDate") or "",
                "listing_period": hit.get("listingPeriod") or "", "status": hit.get("propertyStatus") or "",
                "list_price": hit.get("listPrice")}

    def lookup(self, case):
        """{'case', 'bid_open', 'listing_period', 'status', 'list_price'} or None
        when the case isn't listed (sold / under contract / withdrawn)."""
        hit = next((p for p in self._search(case) if str(p.get("propertyCaseNumber", "")).startswith(case)), None)
        return self._info(hit) if hit else None

    def lookup_address(self, address):
        """Same, for a HUD row with no case number: search the street address and
        keep a listing with the same street (and ZIP when both have one)."""
        import tracker_sheet as ts
        street, z, _ = ts.address_key(address)
        if len(street) < 6:
            return None
        for p in self._search(str(address).split(",")[0]):
            s2, z2, _ = ts.address_key(f"{p.get('propertyAddress', '')}, {p.get('propertyCity', '')}, "
                                       f"{p.get('propertyState', '')} {p.get('propertyZip', '')}")
            if s2 == street and (not z or not z2 or z == z2):
                return self._info(p)
        return None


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

def responded_ever(case, record, ledger):
    """Any counter or acceptance at all for this bid (the Delisted rule)."""
    if case and ledger.get(case):
        return "counter / acceptance email received"
    if parse_date(record.get("Counter Date")) or str(record.get("Counter Price") or "").strip():
        return "counter recorded"
    if re.search(r"\[(?:LIKELY )?ACCEPTED", str(record.get("Notes") or "")):
        return "acceptance noted"
    return None


def bid_open_for(hud, sent_text):
    """Exclusive: the site's BIDS OPEN. Extended (bids open every business day,
    the site's date moves daily): the next business day after Sent Date —
    the site's date when the row has no Sent Date."""
    sent = parse_date(sent_text)
    if str(hud.get("listing_period") or "").lower().startswith("extended") and sent:
        return next_business_day(sent), "Extended — next business day after Sent Date"
    return parse_date(hud.get("bid_open")), f"{hud.get('listing_period') or 'listing'} — hudhomestore.gov BIDS OPEN"


def delisted_html(item):
    from html import escape as e
    rows = [("Address", e(item["address"])), ("HUD Case #", e(item["case"] or "—")),
            ("Bid amount", e(item["bid"] or "—")), ("Sent Date", e(item["sent"] or "—")),
            ("Zillow status", e(item.get("zillow_status") or "—"))]
    table = "".join(f"<tr><td style='padding:4px 12px 4px 0;color:#555'>{k}</td><td style='padding:4px 0'>{v}</td></tr>"
                    for k, v in rows)
    return (f"<p><b>{e(item['address'])}</b><br>{e(DELISTED_LINE)}</p>"
            f"<table style='border-collapse:collapse;font-size:14px'>{table}</table>"
            f"<p><a href='{HUD_BID_RESULTS}'>HUD Bid Results</a></p>"
            f"<p style='color:#777;font-size:12px'>No counter or acceptance was received.</p>")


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
    """Add 'Bid Open Date', 'No Response Alert' and 'Delisted Alert' after the
    last header (no existing column moves). → header list."""
    headers = sheet.row_values(1)
    while headers and not str(headers[-1]).strip():
        headers.pop()
    for name in (BOD, NRA, DELISTED):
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
            ("Days since it opened", str(item["days"])), ("Zillow status", e(item.get("zillow_status") or "—"))]
    table = "".join(f"<tr><td style='padding:4px 12px 4px 0;color:#555'>{k}</td><td style='padding:4px 0'>{v}</td></tr>"
                    for k, v in rows)
    return (f"<p><b>No counter or acceptance yet for {e(item['address'])}</b> — the bid opened "
            f"{item['bid_open']:%m/%d/%Y}, {item['days']} day{'s' if item['days'] != 1 else ''} ago. Please follow up.</p>"
            f"<table style='border-collapse:collapse;font-size:14px'>{table}</table>"
            f"<p><a href='{e(HUD_LISTING.format(case=item['case']))}'>HUD listing</a> · "
            f"<a href='{HUD_BID_RESULTS}'>HUD Bid Results</a></p>"
            f"<p style='color:#777;font-size:12px'>No counter or acceptance was received.</p>")


def run(dry_run=False, today=None, sheet=None, site=None, send=None, ledger=None, fill_only=False, zillow=None):
    """One daily pass. dry_run: read the sheet and hudhomestore.gov, write and
    send nothing. fill_only: add the columns and fill Bid Open Date, but send
    no email and leave No Response Alert / Delisted Alert empty (the report
    still says what the next run would send). Returns one entry per HUD row."""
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
    if zillow is None:                                         # the existing Zillow source (check_mls_status)
        import agent_followup
        zillow = agent_followup.check_listing

    def with_zillow(entry):
        try:
            entry["zillow_status"] = zillow_status(zillow(entry["address"]))
        except Exception as e:
            entry["zillow_status"] = "Unavailable (Zillow lookup failed)"
            logger.warning(f"[HUD_NO_RESPONSE] Zillow lookup failed for {entry['address']}: {e}")

    headers = sheet.row_values(1) if dry_run else ensure_columns(sheet)
    col = {h: i + 1 for i, h in enumerate(headers)}
    has = lambda name: name in col
    records = sheet.get_all_records()
    states, new_states = _load_states(), {}
    report = []
    for i, rec in enumerate(records):
        row = i + 2
        case = case_of(rec.get("HUD Case #"))
        address = str(rec.get("Address") or "").strip()
        is_hud = str(rec.get("Lead Source") or "").strip().upper() == "HUD"
        if not case and not (is_hud and address):
            continue
        status = norm_status(rec.get(STATUS_COL))
        if case:
            new_states[case] = status
        if status in NEVER_TOUCH or status not in WATCH_STATUSES:
            continue
        entry = {"row": row, "address": address, "case": case or "",
                 "status": str(rec.get(STATUS_COL) or "").strip(), "bid": str(rec.get("Purchase Contract Price") or "").strip(),
                 "sent": str(rec.get("Sent Date") or "").strip(), "bid_open": None, "action": None, "detail": "",
                 "delisted": None, "matched_by": "HUD Case #" if case else "address"}
        report.append(entry)
        cell = lambda name: str(rec.get(name) or "").strip() if has(name) else ""
        bod_text, nra_text, del_text = cell(BOD), cell(NRA), cell(DELISTED)
        # A new bid: Status turned to Resubmit since the last run → clear both so they refill.
        if case and status == "resubmit" and states.get(case) not in (None, "resubmit") and (bod_text or nra_text):
            if not dry_run:
                sheet.update_cell(row, col[BOD], "")
                sheet.update_cell(row, col[NRA], "")
            entry["detail"] += "resubmitted — dates cleared for the new bid; "
            bod_text = nra_text = ""
        try:
            hud = site.lookup(case) if case else site.lookup_address(address)
        except Exception as e:
            entry["action"], entry["detail"] = "skipped", entry["detail"] + f"hudhomestore.gov lookup failed: {e}"
            continue

        # ── No longer listed: the Delisted alert (once per property) ──
        if not hud:
            entry["delisted"] = "already sent " + del_text if del_text else None
            why = responded_ever(case, rec, ledger)
            if del_text:
                entry["action"], entry["detail"] = "delisted, already told", entry["detail"] + f"Delisted Alert sent {del_text}"
            elif why:
                entry["action"], entry["detail"] = "delisted, answered", entry["detail"] + f"not on hudhomestore.gov, but {why}"
            else:
                entry["action"] = "DELISTED"
                with_zillow(entry)
                subject = f"HUD Delisted – {address}"
                if dry_run or fill_only:
                    entry["detail"] += f"would send “{subject}” to {', '.join(recipients())}"
                else:
                    ok, err = send(subject, delisted_html(entry))
                    if ok and has(DELISTED):
                        sheet.update_cell(row, col[DELISTED], today.strftime("%m/%d/%Y"))
                    entry["detail"] += f"Delisted alert {'sent' if ok else 'FAILED: ' + str(err)}"
                    logger.info(f"[HUD_DELISTED] {case or address}: alert {'sent' if ok else 'failed'}")
            continue
        if not case:                               # still listed, no case number: nothing more to do by address
            entry["action"], entry["detail"] = "listed", entry["detail"] + f"listed on hudhomestore.gov as {hud['case']} — add the HUD Case # to the row"
            continue

        # ── Still listed: the No Response warning ──
        bid_open = parse_date(bod_text)
        if not bid_open:
            bid_open, how = bid_open_for(hud, entry["sent"])
            if not bid_open:
                entry["action"], entry["detail"] = "waiting", entry["detail"] + "no bid open date on hudhomestore.gov"
                continue
            entry["detail"] += f"bid open date {bid_open:%m/%d/%Y} ({how}); "
            if not dry_run and has(BOD):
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
        with_zillow(entry)
        subject = f"HUD No Response – {address}"
        if dry_run or fill_only:
            entry["detail"] += f"would send “{subject}” to {', '.join(recipients())}"
            continue
        ok, err = send(subject, email_html(entry))
        if ok and has(NRA):
            sheet.update_cell(row, col[NRA], today.strftime("%m/%d/%Y"))
        entry["detail"] += f"warning {'sent' if ok else 'FAILED: ' + str(err)}"
        logger.info(f"[HUD_NO_RESPONSE] {case} {address}: warning {'sent' if ok else 'failed'}")
    if not dry_run:
        _save_states({**states, **new_states})
    logger.info(f"[HUD_NO_RESPONSE_DONE] {len(report)} HUD row(s); "
                f"{sum(1 for e in report if e['action'] == 'WARN')} no-response, "
                f"{sum(1 for e in report if e['action'] == 'DELISTED')} delisted{' (dry run)' if dry_run else ''}")
    return report
