"""
DealFlow - Zillow Status Updater + Counter Alert System
--------------------------------------------------------
This script does 3 things:
1. Monitors Christian's Gmail (unmatched.dealflow@gmail.com) for counter offer emails
   - If address matches your Google Sheet → updates counter price + date
   - Saves previous counter info to Notes column so history is never lost
   - If no match → ignores the email completely
2. Checks Zillow for current status of all properties:
   - Active on Zillow + was Pending in sheet → changes to Resubmit + sends alert
   - Sold on Zillow → changes to STP
3. Sends alerts for:
   - HOT ALERT: Counter at or below your offer price
   - CLOSE DEAL ALERT: Counter within $30k of your offer price
   - BACK ON MARKET: Previously Pending, now back for sale

SCHEDULE (via crontab):
  • Every morning at 9AM PST  → Full run (Gmail + Zillow + Alerts)
  • Every hour 9AM–8PM PST    → Gmail-only (counters only, skip Zillow)

CRONTAB SETUP:
  crontab -e  →  add these two lines:

  # Full run at 9AM PST daily
  0 9 * * * TZ=America/Los_Angeles /usr/bin/python3 /Users/Gissel/Desktop/DealFlow/dealflow_updater.py full >> /Users/Gissel/Desktop/DealFlow/dealflow_log.txt 2>&1

  # Gmail-only check every hour from 10AM–8PM PST (skips 9AM since full run covers it)
  0 10-20 * * * TZ=America/Los_Angeles /usr/bin/python3 /Users/Gissel/Desktop/DealFlow/dealflow_updater.py gmail_only >> /Users/Gissel/Desktop/DealFlow/dealflow_log.txt 2>&1

MANUAL USAGE:
  python3 dealflow_updater.py           → full run
  python3 dealflow_updater.py full      → full run (Gmail + Zillow + Alerts)
  python3 dealflow_updater.py gmail_only → Gmail-only (no Zillow)
  python3 dealflow_updater.py test      → run all connection checks, print PASS/FAIL report
"""

import os
from dotenv import load_dotenv
load_dotenv(os.path.join(os.path.dirname(os.path.abspath(__file__)), '.env'))
import gspread
import sys
from google.oauth2.service_account import Credentials
import requests
import smtplib
import imaplib
import email
from email.mime.text import MIMEText
from email.mime.multipart import MIMEMultipart
import time
import re
import hashlib
from datetime import datetime, timedelta
import pytz

# ============================================================
# CONFIGURATION
# ============================================================

SERVICE_ACCOUNT_FILE = os.getenv('SERVICE_ACCOUNT_FILE', os.path.join(os.path.dirname(os.path.abspath(__file__)), 'dealflow-sheets-b59dc0c02384.json'))
GOOGLE_SERVICE_ACCOUNT_JSON = os.getenv('GOOGLE_SERVICE_ACCOUNT_JSON')
SPREADSHEET_ID = os.getenv('SPREADSHEET_ID', '')

# How far back the Gmail scanner looks, regardless of read/unread state. The
# scanner dedupes against a persistent Message-ID ledger, so re-seeing an email
# inside this window is harmless. Overridable via env for tuning.
EMAIL_LOOKBACK_DAYS = int(os.getenv('EMAIL_LOOKBACK_DAYS', '2'))


def _load_credentials(scopes):
    """Load Google service-account credentials.

    Prefers GOOGLE_SERVICE_ACCOUNT_JSON env (Railway) so secrets stay out of the image;
    falls back to SERVICE_ACCOUNT_FILE on disk for local development.
    """
    if GOOGLE_SERVICE_ACCOUNT_JSON:
        import json
        return Credentials.from_service_account_info(json.loads(GOOGLE_SERVICE_ACCOUNT_JSON), scopes=scopes)
    return Credentials.from_service_account_file(SERVICE_ACCOUNT_FILE, scopes=scopes)

YOUR_GMAIL = os.getenv('DEALFLOW_ALERTS_GMAIL', '')
YOUR_APP_PASSWORD = os.getenv('DEALFLOW_ALERTS_PASSWORD', '')

CHRISTIAN_GMAIL = os.getenv('CHRISTIAN_GMAIL', '')
CHRISTIAN_APP_PASSWORD = os.getenv('CHRISTIAN_APP_PASSWORD', '')

ALERT_EMAILS = os.getenv('ALERT_EMAILS', '').split(',') if os.getenv('ALERT_EMAILS') else []

CLOSE_DEAL_THRESHOLD = 30000

# Google Sheets allows 60 write requests/minute/user. Pace below that and retry
# on 429 so a large email backlog cannot silently drop sheet updates.
SHEETS_WRITE_INTERVAL = float(os.getenv('SHEETS_WRITE_INTERVAL', '1.1'))
SHEETS_MAX_RETRIES = int(os.getenv('SHEETS_MAX_RETRIES', '6'))
# IMAP socket timeout. imaplib defaults to no timeout, so a stalled connect or
# fetch hangs until the worker's subprocess budget runs out and the whole run is
# killed — losing every email it had not reached yet. A bounded timeout turns
# that into a fast, visible failure that the next run retries.
IMAP_TIMEOUT = int(os.getenv('IMAP_TIMEOUT', '180'))
SHEETS_RETRY_BACKOFF = int(os.getenv('SHEETS_RETRY_BACKOFF', '20'))

OPENWEB_NINJA_API_KEY = os.getenv('OPENWEB_NINJA_API_KEY', '')

PST = pytz.timezone('America/Los_Angeles')

# ============================================================
# SCHEDULE LOGIC
# ============================================================

def get_run_mode_from_schedule():
    """
    Determines run mode based on current PST time:
      - 9:00 AM exactly          → 'full'  (Gmail + Zillow + Alerts)
      - 10:00 AM – 8:00 PM       → 'gmail_only'
      - Outside those hours      → 'skip'
    Only used when no CLI argument is passed.
    """
    now_pst = datetime.now(PST)
    hour = now_pst.hour
    minute = now_pst.minute

    if hour == 9 and minute < 30:
        return 'full'
    elif 10 <= hour <= 20:
        return 'gmail_only'
    else:
        return 'skip'

# ============================================================
# GOOGLE SHEETS
# ============================================================

def _install_write_throttle(sheet):
    """Pace update_cell under the Sheets quota and retry 429s instead of losing writes.

    Sheets allows 60 write requests/minute/user. A single scan writes up to 4
    cells per matched email, so a backlog of ~15 emails blows the quota — on
    2026-09-17 a 48-email window 429'd on 31 of them, silently dropping two bid
    acceptances. Worse, the dropped emails never reached the dedup ledger, so a
    later run reprocessed them out of order (see the Accepted-downgrade guard in
    read_christian_emails).

    Pacing is per-process. Production and a local run share one service-account
    quota, so a manual run alongside the scheduler can still hit 429 — that is
    what the retry is for.
    """
    real_update_cell = sheet.update_cell
    state = {'last_write': 0.0}

    def throttled_update_cell(row, col, value):
        for attempt in range(SHEETS_MAX_RETRIES):
            gap = SHEETS_WRITE_INTERVAL - (time.time() - state['last_write'])
            if gap > 0:
                time.sleep(gap)
            try:
                result = real_update_cell(row, col, value)
                state['last_write'] = time.time()
                return result
            except gspread.exceptions.APIError as e:
                # Prefer the HTTP status; gspread renders its "[code]" prefix from
                # the JSON error body, which is not always populated, so the string
                # check alone can miss a real quota error.
                status = getattr(getattr(e, 'response', None), 'status_code', None)
                if status != 429 and '429' not in str(e):
                    raise
                backoff = SHEETS_RETRY_BACKOFF * (attempt + 1)
                print(f"  [sheets] write quota hit on R{row}C{col} — retrying in {backoff}s "
                      f"(attempt {attempt + 1}/{SHEETS_MAX_RETRIES})")
                time.sleep(backoff)
                state['last_write'] = time.time()
        raise RuntimeError(
            f"Sheets write to R{row}C{col} failed after {SHEETS_MAX_RETRIES} quota retries"
        )

    sheet.update_cell = throttled_update_cell
    return sheet


def connect_to_sheet():
    print("Connecting to Google Sheet...")
    scopes = [
        'https://www.googleapis.com/auth/spreadsheets',
        'https://www.googleapis.com/auth/drive'
    ]
    creds = _load_credentials(scopes)
    client = gspread.authorize(creds)
    sheet = client.open_by_key(SPREADSHEET_ID).sheet1
    _install_write_throttle(sheet)
    # Every row write re-checks the row's address: the sheet's Apps Script moves
    # rows out of the tracker (STP / Closed / Do Not Resubmit / Resubmit) the
    # instant Status changes, shifting the rows below mid-run. See row_guard.py.
    from row_guard import install_row_guard
    install_row_guard(sheet)
    print(f"Connected! (writes paced at {SHEETS_WRITE_INTERVAL}s, row-checked)")
    return sheet

def get_zillow_urls_from_sheet():
    """
    Fetches the hyperlink URLs from column C (Address) using the Sheets API.
    Returns a dict of {address_text: zillow_url}
    """
    try:
        from googleapiclient.discovery import build
        scopes = ['https://www.googleapis.com/auth/spreadsheets.readonly']
        creds = _load_credentials(scopes)
        service = build('sheets', 'v4', credentials=creds)
        result = service.spreadsheets().get(
            spreadsheetId=SPREADSHEET_ID,
            ranges=['Properties_Offer_Tracker_Template!C:C'],
            fields='sheets/data/rowData/values/hyperlink,sheets/data/rowData/values/formattedValue'
        ).execute()
        url_map = {}
        rows = result['sheets'][0]['data'][0].get('rowData', [])
        for row in rows:
            values = row.get('values', [{}])
            if values:
                cell = values[0]
                text = cell.get('formattedValue', '').strip()
                url = cell.get('hyperlink', '')
                if text and url and 'zillow.com' in url:
                    url_map[text.lower()] = url
        print(f"  Loaded {len(url_map)} Zillow URLs from sheet")
        return url_map
    except Exception as e:
        print(f"  Could not load Zillow URLs: {e}")
        return {}

# ============================================================
# HELPER
# ============================================================

def clean_price(price_str):
    if not price_str:
        return None
    try:
        cleaned = str(price_str).replace('$', '').replace(',', '').replace(' ', '').strip()
        if cleaned and cleaned != 'nan':
            return int(float(cleaned))
        return None
    except:
        return None

# ============================================================
# EMAIL READER - Christian's Gmail
# ============================================================

def get_all_addresses(records):
    addresses = []
    for record in records:
        addr = record.get('Address', '').strip()
        if addr:
            addresses.append(addr.lower())
    return addresses

def normalize_address(addr):
    """Normalize address for matching: lowercase, strip unit variations,
    expand street-type abbreviations to canonical full words.
    Without expansion, 'Pl' vs 'Place' silently breaks substring matching.
    """
    a = addr.lower().strip()
    # Normalize unit indicators
    a = re.sub(r'\bapt\b\.?', '#', a)
    a = re.sub(r'\bunit\b\.?', '#', a)
    a = re.sub(r'\bste\b\.?', '#', a)
    a = re.sub(r'\bsuite\b\.?', '#', a)
    # Expand street-type abbreviations to canonical full words so that
    # email '4th Pl' matches sheet '4th Place' (and vice versa).
    for abbrev, full in (
        ('st', 'street'), ('ave', 'avenue'), ('pl', 'place'),
        ('dr', 'drive'), ('ln', 'lane'), ('rd', 'road'),
        ('blvd', 'boulevard'), ('ct', 'court'), ('cir', 'circle'),
        ('hwy', 'highway'), ('pkwy', 'parkway'), ('ter', 'terrace'),
    ):
        a = re.sub(rf'\b{abbrev}\b\.?', full, a)
    return a


def _contains_street(text, street):
    """`street` appears in `text` as whole words: "123 main street" must not
    match inside "1123 main street" (or "123 main streets")."""
    return bool(re.search(r"(?<![0-9a-z])" + re.escape(street) + r"(?![0-9a-z])", text))


def _address_place(address):
    """(zip, city) of a sheet address, lowercased; either may be ''."""
    a = address.lower().replace("\n", ", ")
    z = re.findall(r"\b(\d{5})(?:-\d{4})?\b", a)
    parts = [p.strip() for p in a.split(",")]
    city = parts[1] if len(parts) > 2 and not re.fullmatch(r"[a-z]{2}( \d{5})?", parts[1]) else ""
    return (z[-1] if z else ""), city


def _pick_one(matches, email_lower):
    """One sheet address from several street matches, or None when it is
    ambiguous. Rows for the same property (same street, same ZIP) count as
    one. Otherwise the row whose ZIP, then city, appears in the email wins.

    Before 2026-11-18 the first match won, so a HUD counter for "1206 S Palm
    St, Hemet" could update an "1206 S Palm St, Anaheim" row added from the
    Distressed Deals page."""
    if not matches:
        return None
    distinct = {}
    for m in matches:
        distinct.setdefault((normalize_address(m.split(",")[0].strip()), _address_place(m)[0]), m)
    if len(distinct) == 1:
        return matches[0]
    def score(m):
        z, city = _address_place(m)
        return (2 if z and re.search(rf"\b{z}\b", email_lower) else 0) + (1 if city and city in email_lower else 0)
    ranked = sorted(distinct.values(), key=score, reverse=True)
    if score(ranked[0]) > score(ranked[1]):
        return ranked[0]
    print(f"  AMBIGUOUS ADDRESS — {len(distinct)} rows match and the email does not say which: "
          + " | ".join(distinct.values()))
    return None


def find_matching_address(email_text, sheet_addresses):
    email_lower = email_text.lower()
    email_normalized = normalize_address(email_text)

    # First try: look for "Address: <street>" label in HUD emails
    hud_match = re.search(r'address:\s*([^\n\r]+)', email_lower)
    if hud_match:
        hud_addr = normalize_address(hud_match.group(1).strip())
        found = [a for a in sheet_addresses
                 if (lambda parts: parts and len(parts) > 5 and _contains_street(hud_addr, parts))(
                     normalize_address(a.split(',')[0].strip()))]
        if found:
            return _pick_one(found, email_lower)

    # Second try: exact match with normalization
    found = [a for a in sheet_addresses
             if (lambda parts: parts and len(parts) > 5 and _contains_street(email_normalized, parts))(
                 normalize_address(a.split(',')[0].strip()))]
    if found:
        return _pick_one(found, email_lower)

    # Third try: match on street number + street name only (ignore unit)
    found = []
    for address in sheet_addresses:
        street = address.split(',')[0].strip().lower()
        # Get just the street number and name, drop unit
        street_core = re.sub(r'\s*(apt|unit|ste|suite|#)\s*\S*$', '', street, flags=re.IGNORECASE).strip()
        if street_core and len(street_core) > 5 and _contains_street(email_lower, street_core):
            found.append(address)
    return _pick_one(found, email_lower)


def match_hud_street(hud_address, sheet_addresses, email_text):
    """Fallback for HUD emails: the street extracted from the email against
    each row's street, as whole words in either direction, then _pick_one.
    (It used to be a bare `in` both ways on the full strings.)"""
    hud_street = normalize_address(hud_address.split(',')[0].strip())
    if len(hud_street) <= 5:
        return None
    found = []
    for sheet_addr in sheet_addresses:
        sheet_street = normalize_address(sheet_addr.split(',')[0].strip())
        if _contains_street(sheet_street, hud_street) or (len(sheet_street) > 5 and _contains_street(hud_street, sheet_street)):
            found.append(sheet_addr)
    return _pick_one(found, email_text.lower())

# Phrases that signal the email is describing SOMEONE ELSE's bid being accepted
# (not yours). Anything in this list short-circuits detect_acceptance — the
# email then falls through to counter/rejection detection.
REJECTION_OVERRIDE_PHRASES = [
    # narrow negation of "your bid" outcome
    "not accepted", "not accept", "cannot accept", "won't accept",
    # competing offer was accepted
    "accepted another", "accept another", "accepting another",
    "accepted a different", "accept a different", "accepting a different",
    # seller chose someone else
    "going with another", "went with another",
    "chose another", "choosing another",
    "selected another", "selecting another",
    # HUD/agent describing the WINNING competing offer (third-person passive)
    "offer accepted was", "bid accepted was",
    "the offer accepted", "the bid accepted",
    "offer that was accepted", "bid that was accepted",
    "offer accepted included", "bid accepted included",
    "offer we accepted", "bid we accepted",
    "another offer was accepted", "another bid was accepted",
    # HUD agent boilerplate when revealing competing terms
    "allowed me to disclose",
    # explicit framings
    "decided to go with",
    "decided to accept another",
]

# HIGH confidence — explicitly addresses YOUR bid; we are confident this is a real win
HIGH_CONFIDENCE_ACCEPTANCE_KEYWORDS = [
    "accepted your offer", "accepted your bid",
    "your bid has been accepted",
    "your offer has been accepted",
    "your bid has been provisionally accepted",
    "your bid has been selected",
    "you have been selected",
]

# HIGH-confidence wording with a variable middle, checked after the exact
# phrases above. HUD's "Bid Acceptance Final Verification" email says "Your bid
# to purchase HUD property 045-633026 has been provisionally accepted"; the case
# number broke the exact match, so on 2026-11-17 it was only read as LIKELY.
HIGH_CONFIDENCE_ACCEPTANCE_PATTERNS = [
    r"your bid to purchase hud property [\d-]+ has been provisionally accepted",
    r"your bid to purchase hud property [\d-]+ has been accepted",
]

# LIKELY confidence — positive language but doesn't explicitly name your bid.
# HUD's template subject "Bid Acceptance Notification" appears on every HUD
# email (wins, counters, AND rejections), so these keywords can fire on
# competitor wins. Matches here produce a hedged "LIKELY ACCEPTED — VERIFY"
# alert and leave the sheet Status column UNCHANGED.
LIKELY_ACCEPTANCE_KEYWORDS = [
    "bid acceptance", "bid accepted", "bid has been accepted",
    "provisionally accepted", "bid has been provisionally accepted",
    "offer accepted", "offer has been accepted",
    "congratulations", "winning bid", "winning bidder",
    "proceed to closing", "proceed with closing",
    "under contract", "executed contract",
    "bid acceptance notification",
]


def detect_acceptance(email_text):
    """Check if email contains acceptance language.

    Returns (keyword, context, confidence) where confidence is "high" or
    "likely". Returns (None, None, None) if not an acceptance.

    HIGH keywords explicitly name your bid ("accepted your offer"); LIKELY
    keywords use positive but ambiguous language that could describe a
    competing bid being accepted. Override phrases short-circuit detection
    even if an acceptance keyword would otherwise match.
    """
    import re as _re
    text_lower = email_text.lower()
    clean_text = _re.sub(r'\s+', ' ', text_lower).strip()

    # Short-circuit if the email is actually describing a competing offer
    # being accepted — see REJECTION_OVERRIDE_PHRASES for the full pattern set.
    for rej in REJECTION_OVERRIDE_PHRASES:
        if rej in clean_text:
            return None, None, None

    # HIGH confidence first — explicit "your bid/offer" wording
    for kw in HIGH_CONFIDENCE_ACCEPTANCE_KEYWORDS:
        pos = clean_text.find(kw)
        if pos >= 0:
            start = max(0, pos - 60)
            end = min(len(clean_text), pos + len(kw) + 90)
            context = clean_text[start:end].strip()
            if start > 0:
                space = context.find(' ')
                if space > 0 and space < 15:
                    context = context[space + 1:]
            return kw, context, "high"

    for pattern in HIGH_CONFIDENCE_ACCEPTANCE_PATTERNS:
        m = _re.search(pattern, clean_text)
        if m:
            start = max(0, m.start() - 60)
            end = min(len(clean_text), m.end() + 90)
            context = clean_text[start:end].strip()
            if start > 0:
                space = context.find(' ')
                if space > 0 and space < 15:
                    context = context[space + 1:]
            return m.group(0), context, "high"

    # LIKELY confidence — positive but ambiguous (alert will be hedged)
    for kw in LIKELY_ACCEPTANCE_KEYWORDS:
        pos = clean_text.find(kw)
        if pos >= 0:
            start = max(0, pos - 60)
            end = min(len(clean_text), pos + len(kw) + 90)
            context = clean_text[start:end].strip()
            if start > 0:
                space = context.find(' ')
                if space > 0 and space < 15:
                    context = context[space + 1:]
            return kw, context, "likely"

    return None, None, None


# "Do Not Resubmit" (owner's rule, 2026-12-07): the worker never changes this
# Status, and HUD news on such a property — still in the tracker or already
# moved to the Do_Not_Resubmit tab by the sheet's Apps Script — is a warning to
# the owner and the agent, never a deal alert or a sheet write.
DO_NOT_RESUBMIT = 'Do Not Resubmit'
DO_NOT_RESUBMIT_TAB = 'Do_Not_Resubmit'
DNR_WARNING_EMAILS = [os.getenv('ALERT_EMAIL', 'gescobarrei@gmail.com'),
                      os.getenv('AGENT_FOLLOWUP_TO', 'natalietheinvestor@gmail.com')]


def is_do_not_resubmit(status):
    """'Do Not Resubmit', ignoring case and stray spaces."""
    return ' '.join(str(status or '').split()).lower() == DO_NOT_RESUBMIT.lower()


# Statuses a counter notice must leave alone: settled deals, plus Do Not
# Resubmit (inbox order is not outcome order). Every other status — Resubmit,
# Sent and Pending included — becomes Counter when a counter notice arrives
# (rule set 2026-11-16).
COUNTER_KEEPS_STATUS = ['Accepted', 'STP', DO_NOT_RESUBMIT]

# HUD notices that carry no bid decision. Their boilerplate trips the keyword
# detectors: an "Extension Status Reminder" says "if your upload is rejected",
# which on 2026-11-15 flipped the accepted 77883 Chandler Way to Rejected and
# sent a false "Offer Rejected" alert. Matched against the subject, lowercased.
HUD_INFORMATIONAL_SUBJECTS = [
    'extension status reminder',
]

REJECTION_KEYWORDS = [
    "won't consider", "will not consider", "not considering",
    "rejected", "reject", "declined", "decline",
    "not accepted", "not accept", "cannot accept",
    "resubmit", "re-submit", "submit again",
    "view the property first", "view first", "see the property first",
    "not entertaining", "no longer available", "off the market",
    "too low", "offer is too", "below asking",
    "not interested", "pass on", "passing on",
    "do not wish to", "does not wish to",
    "lower than the lowest", "lower than the highest",
    "highest and best", "best and final",
    "multiple offers", "come up",
    # competing offer accepted — routes "another offer" emails to rejection
    # path after detect_acceptance's override blocks them
    "accepted another offer", "accepted another bid",
    "accept another offer", "accept another bid",
    "accepted a different offer", "accepted a different bid",
    "going with another", "went with another",
    "chose another", "selected another",
    "decided to go with another",
]


def detect_rejection(email_text):
    """Check if email contains rejection language. Returns (keyword, context) or (None, None)."""
    text_lower = email_text.lower()
    # Clean up whitespace for better context extraction
    import re as _re
    clean_text = _re.sub(r'\s+', ' ', text_lower).strip()
    for kw in REJECTION_KEYWORDS:
        pos = clean_text.find(kw)
        if pos >= 0:
            # Extract ~150 chars of context around the keyword
            start = max(0, pos - 60)
            end = min(len(clean_text), pos + len(kw) + 90)
            context = clean_text[start:end].strip()
            # Clean up leading/trailing partial words
            if start > 0:
                space = context.find(' ')
                if space > 0 and space < 15:
                    context = context[space + 1:]
            if end < len(clean_text):
                space = context.rfind(' ')
                if space > len(context) - 15:
                    context = context[:space]
            return kw, context
    return None, None


NOT_COUNTER_PHRASES = [
    "lower than", "below", "higher than", "above",
    "less than", "more than", "short of", "away from",
    "lower than the lowest", "lower than the highest",
    "not enough", "insufficient", "come up", "increase",
    "multiple offers", "highest and best", "best and final",
]


def extract_counter_price(email_text):
    text_lower = email_text.lower()
    clean = re.sub(r'\s+', ' ', text_lower).strip()

    # First check: if the email contains "not a counter" language,
    # the dollar amounts are feedback, not counter prices
    for phrase in NOT_COUNTER_PHRASES:
        if phrase in clean:
            # Check if a dollar amount is near this phrase (within 50 chars)
            pos = clean.find(phrase)
            nearby = clean[max(0, pos-50):pos+len(phrase)+50]
            if re.search(r'\$[\s]*([\d,]+)', nearby) or re.search(r'([\d,]{4,})', nearby):
                return None  # Dollar amount is part of feedback, not a counter

    patterns = [
        # HUD format: "minimum acceptable net to HUD offer amount for this property as 209,000.00"
        r'minimum acceptable net to hud offer amount for[\s\S]*?as\s*([\d,]+)',
        r'minimum acceptable[\s\S]*?as\s*([\d,]+)',
        # Explicit counter offer formats only
        r'counter\s*(?:offer)?\s*(?:price)?\s*(?:of|at|is|:)?\s*\$[\s]*([\d,]+)',
        r'counter\s*(?:offer)?\s*(?:price)?\s*(?:of|at|is|:)?\s*([\d,]{6,})',
        r'\$[\s]*([\d,]+)[\s]*counter',
        r'(?:seller|owner)\s*(?:is\s*)?counter(?:ing|ed)?\s*(?:at|with)?\s*\$[\s]*([\d,]+)',
        r'counter(?:ed)?\s*(?:at|with)\s*\$[\s]*([\d,]+)',
    ]
    for pattern in patterns:
        match = re.search(pattern, text_lower)
        if match:
            price_str = match.group(1).replace(',', '').split('.')[0]
            try:
                price = int(price_str)
                if 50000 < price < 5000000:
                    return price
            except:
                continue
    return None


# ── HUD Case # / Bid Amount extractors (used by LIKELY→HIGH promoter) ─────

HUD_CASE_NUMBER_PATTERNS = [
    # 043-1234567-703 (with sub-case), 043-1234567, 043-123456 (older 6-digit)
    r'case\s*(?:#|number|no\.?)?\s*[:.]?\s*(\d{3}-\d{6,7}(?:-\d{1,3})?)',
    r'fha\s*case\s*(?:#|number|no\.?)?\s*[:.]?\s*(\d{3}-\d{6,7}(?:-\d{1,3})?)',
]

def extract_hud_case_number(email_text):
    """Return the first HUD-format case number found, e.g. '043-1234567-703',
    or None. Case-insensitive."""
    text = email_text.lower()
    for pat in HUD_CASE_NUMBER_PATTERNS:
        m = re.search(pat, text)
        if m:
            return m.group(1).strip()
    return None


BID_AMOUNT_PATTERNS = [
    # "your bid has been provisionally accepted at $209,000.00"
    r'provisionally\s*accepted\s*(?:at|for|of|:)?\s*\$?\s*([\d,]+(?:\.\d+)?)',
    # "your bid of $209,000" / "bid amount: $209,000" / "accepted bid $209,000"
    r'(?:your\s*bid|bid\s*amount|accepted\s*bid|winning\s*bid)\s*(?:of|at|:|is|was)?\s*\$?\s*([\d,]+(?:\.\d+)?)',
    # "for the (net) amount of $209,000"
    r'for\s*the\s*(?:net\s*)?amount\s*of\s*\$?\s*([\d,]+(?:\.\d+)?)',
]

def extract_accepted_bid_amount(email_text):
    """Return the accepted bid as an int (dollars, cents dropped) or None.
    Skips numbers outside a sane property-price range."""
    text = email_text.lower()
    for pat in BID_AMOUNT_PATTERNS:
        m = re.search(pat, text)
        if m:
            raw = m.group(1).replace(',', '').split('.')[0]
            try:
                amt = int(raw)
                if 10000 < amt < 5000000:
                    return amt
            except ValueError:
                continue
    return None


def _case_numbers_match(a, b):
    """Case numbers match if equal, or one is a prefix of the other
    (handles sub-case suffixes like 043-1234567 vs 043-1234567-703)."""
    if not a or not b:
        return False
    a = a.strip()
    b = b.strip()
    if not a or not b:
        return False
    return a == b or a.startswith(b) or b.startswith(a)


def _bid_matches_purchase(bid_amount, purchase_price_str):
    """Exact dollar match on the whole-dollar amount (cents/formatting ignored)."""
    if bid_amount is None or not purchase_price_str:
        return False
    p = clean_price(purchase_price_str)
    if not p:
        return False
    return int(bid_amount) == int(p)


def _do_not_resubmit_addresses(sheet):
    """Addresses (column C) on the Do_Not_Resubmit tab; [] when there is no tab yet."""
    try:
        ws = sheet.spreadsheet.worksheet(DO_NOT_RESUBMIT_TAB)
        return [a.strip() for a in ws.col_values(3)[1:] if str(a).strip()]
    except Exception as e:
        print(f"  {DO_NOT_RESUBMIT_TAB} tab not read ({type(e).__name__}) — only the tracker's own statuses are checked")
        return []


def do_not_resubmit_match(matched_address, records, status_of, dnr_addresses, email_text, hud_address):
    """The property's address when an email is about a Do Not Resubmit
    property, else None.

    matched_address: the tracker match (lowercase) or None. A tracker row
    counts when its Status is Do Not Resubmit (status_of(row_num, record)
    gives the live value); with no tracker match, the Do_Not_Resubmit tab's
    addresses are matched the same way the tracker's are."""
    if matched_address:
        for i, record in enumerate(records):
            if record.get('Address', '').strip().lower() == matched_address:
                return record.get('Address', '').strip() if is_do_not_resubmit(status_of(i + 2, record)) else None
        return None
    if not dnr_addresses:
        return None
    lower = [a.lower() for a in dnr_addresses]
    hit = find_matching_address(email_text, lower)
    if not hit and hud_address:
        hit = match_hud_street(hud_address, lower, email_text)
    return dnr_addresses[lower.index(hit)] if hit in lower else None


def warn_do_not_resubmit(address, full_text, email_subject):
    """Counter or acceptance on a Do Not Resubmit property → one warning to
    the owner and the agent, nothing written to the sheet. Returns True when
    the email is finished with (warning sent, or nothing to warn about)."""
    accept_kw, _ctx, _conf = detect_acceptance(full_text)
    counter_price = None if accept_kw else extract_counter_price(full_text)
    kind = 'acceptance' if accept_kw else 'counter' if counter_price else None
    if not kind:
        rejection_kw, _ = detect_rejection(full_text)
        print(f"  {DO_NOT_RESUBMIT}: {address} — {'rejection' if rejection_kw else 'no counter or acceptance'} "
              f"in this email; nothing written, no alert")
        return True
    subject = f"HUD sent {kind} on {address}, marked Do Not Resubmit – do NOT resubmit"
    detail = f"Counter price: ${counter_price:,}. " if counter_price else ""
    html = (f"<p><b>{subject}</b></p><p>{detail}HUD email: {email_subject}</p>"
            f"<p>The tracker was not changed.</p>")
    from email_sender import send_via_resend
    ok, err = send_via_resend(DNR_WARNING_EMAILS, subject, html)
    try:
        _audit_log_alert(address, 'do_not_resubmit', subject, ok, err)
    except Exception as e:
        sys.stderr.write(f"[AUDIT_LOG_FAILED] {type(e).__name__}: {str(e)[:200]}\n")
    print(f"  ⛔ {DO_NOT_RESUBMIT}: {kind} on {address} — warning "
          f"{'sent to ' + ', '.join(DNR_WARNING_EMAILS) if ok else 'FAILED: ' + str(err)}")
    return ok


def read_christian_emails(sheet, records):
    print("\n--- Checking Christian's Gmail for Counter Emails ---")
    sheet_addresses = get_all_addresses(records)
    headers = sheet.row_values(1)
    try:
        counter_price_col = headers.index('Counter Price') + 1
        counter_date_col = headers.index('Counter Date') + 1
        status_col = headers.index('Status (/Accepted/Rejected/Counter)') + 1
        notes_col = headers.index('Notes') + 1
    except ValueError as e:
        print(f"Column not found: {e}")
        return []

    alerts = []
    dnr_addresses = _do_not_resubmit_addresses(sheet)

    # Live Status per row for the duration of this run. `records` is a snapshot
    # taken before the loop, so a row this run already wrote is stale there —
    # on 2026-09-17 a single run processed a counter notice and then the
    # acceptance for the same HUD case: the counter wrote 'Counter', the
    # acceptance re-read the stale 'Accepted' from the snapshot, skipped its
    # write as redundant, and the row was left downgraded. Read Status through
    # _status_now() and record every write with _set_status().
    live_status = {}

    def _status_now(row_num, record):
        # Stripped: hand-typed statuses carry stray spaces. 77883 Chandler Way
        # was 'Accepted ' on 2026-11-15, slipped past the rejection guard's
        # `not in ['Rejected', 'STP', 'Accepted']`, and was flipped to Rejected.
        raw = live_status.get(row_num, record.get('Status (/Accepted/Rejected/Counter)', ''))
        return str(raw or '').strip()

    def _set_status(row_num, value):
        sheet.update_cell(row_num, status_col, value)
        live_status[row_num] = value

    # Notes needs the same treatment. On 2026-11-17 a Final Verification email
    # wrote a [LIKELY ACCEPTED] note to Woodman Way, then the Notification email
    # for the same case appended its [ACCEPTED] note to the stale snapshot and
    # silently erased it. Read through _notes_now(), write through _set_notes().
    live_notes = {}

    def _notes_now(row_num, record):
        return live_notes.get(row_num, record.get('Notes', '') or '')

    def _set_notes(row_num, value):
        sheet.update_cell(row_num, notes_col, value)
        live_notes[row_num] = value

    try:
        mail = imaplib.IMAP4_SSL('imap.gmail.com', timeout=IMAP_TIMEOUT)
        mail.login(CHRISTIAN_GMAIL, CHRISTIAN_APP_PASSWORD)
        mail.select('inbox')

        # Scan a rolling window regardless of read/unread state, then dedupe
        # against a persistent ledger of already-processed Message-IDs. The old
        # UNSEEN-only gate silently dropped any email marked read (opened on a
        # phone, touched by a Gmail filter, etc.) before the 30-min run fired.
        # IMAP SINCE is date-granular, so this covers a bit more than
        # EMAIL_LOOKBACK_DAYS; the ledger makes the overlap harmless.
        since_date = (datetime.now() - timedelta(days=EMAIL_LOOKBACK_DAYS)).strftime('%d-%b-%Y')
        status, messages = mail.search(None, 'SINCE', since_date)
        email_ids = messages[0].split()

        try:
            from database import load_processed_message_ids, mark_email_processed
            processed_ids = load_processed_message_ids(since_days=EMAIL_LOOKBACK_DAYS + 5)
        except Exception as e:
            print(f"  Could not load processed-email ledger (fail-open): {e}")
            processed_ids = set()
            mark_email_processed = None

        print(f"Found {len(email_ids)} emails since {since_date} in Christian's inbox "
              f"(read+unread); {len(processed_ids)} already in processed ledger")

        def _remember(mid, subj):
            """Record a message as processed so later runs skip it. In-memory
            set guards this run; the DB ledger guards future runs.

            Deleted by accident in 840677b (the batched-triage rewrite replaced
            the whole span this helper sat in), which made every call raise
            NameError into the loop's except — so no email was ever ledgered,
            every run reprocessed the same mail, and 116 Gurnsey Ave re-alerted
            every 30 minutes on 2026-10-02. test_gmail_triage now asserts the
            ledger is written, which is what would have caught it.
            """
            if not mid:
                return
            processed_ids.add(mid)
            if mark_email_processed:
                try:
                    mark_email_processed(mid, subj)
                except Exception as exc:
                    print(f"  Could not record processed email {mid!r}: {exc}")

        # --- Triage pass: ONE batched header fetch, BEFORE any body download ---
        #
        # Two things were wrong here, found in sequence on 2026-10-01.
        #
        # 1. The loop below used to fetch the full RFC822 of every message in the
        #    window and only then check the ledger, so a run paid full download
        #    cost for messages it was about to skip.
        # 2. The real cost is not bytes, it is ROUND TRIPS. Every IMAP command
        #    to Gmail from the Railway container costs ~10s (measured: SELECT
        #    10.1s, SEARCH 10.1s, and a per-message header triage of 53 messages
        #    took 533s — 10.06s each). Fetching headers one message at a time
        #    was just as fatal as fetching bodies: the run blew its budget and
        #    was killed before reaching the newest mail, which sat at the end of
        #    the list because IMAP SINCE returns oldest first.
        #
        # So the triage is a SINGLE batched fetch for the whole window (chunked
        # only to bound the response size), turning ~53 round trips into 1.
        # BODY.PEEK does not set \Seen, so triage leaves unread state alone.
        # Only messages that survive get a full fetch (still marked read, as
        # before). Any id the server does not return falls through to the full
        # fetch, so a gap can never silently drop an email.
        def _fetch_headers_bulk(ids):
            """{seq_id: (msg_id, subject)} from one batched header fetch per chunk.

            A missing id means "undecided" — the caller then fetches it in full.
            The synthetic-id fallback must stay byte-identical to the
            full-message path below or ledger keys would not match.
            """
            out = {}
            chunk_size = int(os.getenv('IMAP_HEADER_CHUNK', '100'))
            for pos in range(0, len(ids), chunk_size):
                chunk = ids[pos:pos + chunk_size]
                try:
                    st, dd = mail.fetch(
                        b','.join(chunk),
                        '(BODY.PEEK[HEADER.FIELDS (MESSAGE-ID SUBJECT DATE FROM)])')
                except Exception as exc:
                    print(f"  Bulk header fetch failed for {len(chunk)} id(s) ({exc}) "
                          f"— they will be fetched in full")
                    continue
                if st != 'OK' or not dd:
                    print(f"  Bulk header fetch returned {st!r} for {len(chunk)} id(s) "
                          f"— they will be fetched in full")
                    continue
                for item in dd:
                    if not (isinstance(item, tuple) and len(item) >= 2 and item[1]):
                        continue
                    seq_match = re.match(rb'\s*(\d+)', item[0] or b'')
                    if not seq_match:
                        continue
                    hdr = email.message_from_bytes(item[1])
                    mid = (hdr.get('Message-ID') or '').strip()
                    subj = hdr.get('Subject', '')
                    if not mid:
                        raw_key = '|'.join([
                            subj, hdr.get('Date', ''), hdr.get('From', '')
                        ]).encode('utf-8', 'ignore')
                        mid = 'synthetic:' + hashlib.md5(raw_key).hexdigest()
                    out[seq_match.group(1)] = (mid, subj)
            return out

        triage_start = time.time()
        chunk_size = int(os.getenv('IMAP_HEADER_CHUNK', '100'))
        batches = (len(email_ids) + chunk_size - 1) // chunk_size
        header_map = _fetch_headers_bulk(email_ids)
        pending = []          # [(email_id, msg_id_or_None)]
        skipped_known = 0
        undecided = 0
        for email_id in email_ids:
            info = header_map.get(email_id)
            if info is None:
                undecided += 1
                pending.append((email_id, None))
                continue
            if info[0] in processed_ids:
                skipped_known += 1
                continue
            pending.append((email_id, info[0]))
        print(f"  Triage: {len(email_ids)} header(s) via {batches} batched fetch(es) in "
              f"{time.time() - triage_start:.1f}s — {skipped_known} already processed, "
              f"{len(pending)} to fetch in full ({undecided} undecided)")

        for email_id, peeked_msg_id in pending:
            try:
                status, msg_data = mail.fetch(email_id, '(RFC822)')
                raw_email = msg_data[0][1]
                msg = email.message_from_bytes(raw_email)

                # Dedup key: RFC822 Message-ID, or a synthetic hash of stable
                # headers if the message lacks one. Skip anything already handled.
                # (Triage above already dropped known ids; this re-check keeps the
                # guard in place for messages whose header peek failed.)
                msg_id = peeked_msg_id or (msg.get('Message-ID') or '').strip()
                if not msg_id:
                    raw_key = '|'.join([
                        msg.get('Subject', ''), msg.get('Date', ''), msg.get('From', '')
                    ]).encode('utf-8', 'ignore')
                    msg_id = 'synthetic:' + hashlib.md5(raw_key).hexdigest()
                if msg_id in processed_ids:
                    continue
                body = ''
                html_body = ''
                if msg.is_multipart():
                    for part in msg.walk():
                        if part.get_content_type() == 'text/plain':
                            body += part.get_payload(decode=True).decode('utf-8', errors='ignore')
                        elif part.get_content_type() == 'text/html':
                            html_body += part.get_payload(decode=True).decode('utf-8', errors='ignore')
                else:
                    ct = msg.get_content_type()
                    payload = msg.get_payload(decode=True).decode('utf-8', errors='ignore')
                    if ct == 'text/html':
                        html_body = payload
                    else:
                        body = payload

                # Always fold the HTML body in — Gmail forwards commonly carry the
                # actual HUD notification content in the HTML part while text/plain
                # is just the wrapper boilerplate ("---------- Forwarded message ----------").
                # The old guard skipped HTML whenever any plain text was present,
                # which meant HIGH-confidence keywords like "your bid has been
                # provisionally accepted" (only in the HTML) never reached the parser.
                if html_body:
                    stripped = re.sub(r'<[^>]+>', ' ', html_body)
                    stripped = re.sub(r'&nbsp;', ' ', stripped)
                    stripped = re.sub(r'\s+', ' ', stripped).strip()
                    body = f"{body} {stripped}" if body else stripped

                subject = msg.get('Subject', '')
                sender = msg.get('From', '').lower()
                full_text = subject + ' ' + body

                # Skip our own alert emails being forwarded back
                own_alert_signatures = [
                    'back on market', 'hot alert', 'close deal alert',
                    'dealflow', 'offer rejected', 'deal alert'
                ]
                subject_lower = subject.lower()
                is_own_alert = any(sig in subject_lower for sig in own_alert_signatures)
                if is_own_alert:
                    print(f"  Skipping forwarded alert email: {subject[:60]}")
                    _remember(msg_id, subject)
                    continue

                # Informational HUD notices: no acceptance / rejection / counter
                # detection, no sheet writes, no alert.
                subject_flat = ' '.join(subject_lower.split())
                if any(s in subject_flat for s in HUD_INFORMATIONAL_SUBJECTS):
                    print(f"  Skipping informational HUD notice: {' '.join(subject.split())[:80]}")
                    _remember(msg_id, subject)
                    continue

                # HUD/bid-specific: extract address from email body or subject
                hud_address_match = None
                clean_subject = re.sub(r'^(re:|fw:|fwd:)\s*', '', subject.lower(), flags=re.IGNORECASE).strip()
                is_hud = ('hud' in clean_subject and any(kw in clean_subject for kw in ['counter', 'bid'])) \
                    or 'bid acceptance' in clean_subject \
                    or 'bid notification' in clean_subject

                # Also extract address from subject format: "case#; 4001 Terra Granada Dr #1A"
                subject_addr_match = re.search(r'[\d-]+;\s*(\d+\s+[A-Za-z].*?)$', clean_subject)
                if subject_addr_match:
                    hud_address_match = subject_addr_match.group(1).strip()
                    print(f"  Subject address extracted: {hud_address_match}")
                if is_hud:
                    addr_match = re.search(r'address[:\s]+(\d+[^,\n]+,\s*[^,\n]+,\s*[A-Z]{2}\s*\d{5})', body, re.IGNORECASE) or \
                                 re.search(r'property[:\s]+(\d+[^,\n]+,\s*[^,\n]+,\s*[A-Z]{2}\s*\d{5})', body, re.IGNORECASE) or \
                                 re.search(r'(\d+\s+[A-Za-z]+(?:\s+[A-Za-z]+){0,3}(?:\s+(?:Ave|St|Dr|Ln|Rd|Blvd|Way|Ct|Pl|Cir))[^,]*,\s*[^,]+,\s*[A-Z]{2}\s*\d{5})', body, re.IGNORECASE)
                    if addr_match:
                        hud_address_match = addr_match.group(1).strip().lower()
                        print(f"  HUD email — extracted address: {hud_address_match}")

                matched_address = find_matching_address(full_text, sheet_addresses)

                # If normal matching failed but HUD address was extracted, try fuzzy match
                if not matched_address and hud_address_match:
                    matched_address = match_hud_street(hud_address_match, sheet_addresses, full_text)
                    if matched_address:
                        print(f"  HUD fuzzy match: {matched_address}")

                # Do Not Resubmit: a warning instead of the normal alert, and no
                # sheet writes. A failed warning is retried next run (not ledgered).
                dnr_address = do_not_resubmit_match(matched_address, records, _status_now, dnr_addresses,
                                                    full_text, hud_address_match)
                if dnr_address:
                    if warn_do_not_resubmit(dnr_address, full_text, ' '.join(subject.split())):
                        _remember(msg_id, subject)
                    continue

                if matched_address:
                    print(f"  Match found: {matched_address}")

                    # Check acceptance FIRST — before counter price extraction
                    # (HUD acceptance emails contain dollar amounts that confuse the counter parser)
                    accept_kw, accept_context, accept_confidence = detect_acceptance(full_text)
                    if accept_kw:
                        emoji = "🎉" if accept_confidence == "high" else "⚠️"
                        label = "ACCEPTANCE" if accept_confidence == "high" else "LIKELY ACCEPTANCE (VERIFY)"
                        print(f"  {emoji} {label} detected: '{accept_kw}' (confidence={accept_confidence})")
                        for i, record in enumerate(records):
                            if record.get('Address', '').strip().lower() == matched_address:
                                row_num = i + 2
                                current_status = _status_now(row_num, record)
                                existing_notes = _notes_now(row_num, record)
                                try:
                                    alert_sent_col = headers.index('Alert Sent') + 1
                                except ValueError:
                                    alert_sent_col = None

                                if accept_confidence == "high":
                                    # HIGH: write Status to Accepted, note in Notes, alert.
                                    #
                                    # Only STP suppresses. A row already 'Accepted' still alerts:
                                    # HUD re-accepts after a later counter round (4271 Council Trl
                                    # was accepted 09/17, countered 09/28-10/09, re-accepted 10/13),
                                    # and since ea4239d counters no longer downgrade the Status,
                                    # so a Status-based dedup silently swallowed the new acceptance.
                                    # The Message-ID ledger already guarantees one alert per email.
                                    if current_status == 'STP':
                                        print(f"  Skipping ACCEPTED for row {row_num} — status is STP")
                                    else:
                                        if current_status != 'Accepted':
                                            _set_status(row_num, 'Accepted')
                                        accept_note = f"[ACCEPTED: {accept_context} — {datetime.now().strftime('%m/%d/%Y')}]"
                                        new_notes = f"{existing_notes} | {accept_note}" if existing_notes else accept_note
                                        _set_notes(row_num, new_notes)
                                        print(f"  Sheet updated to Accepted for row {row_num} (HIGH confidence)")
                                        alerts.append({
                                            'type': 'ACCEPTED',
                                            'address': record.get('Address'),
                                            'purchase_price': clean_price(record.get('Purchase Contract Price', '')),
                                            'counter_price': None, 'difference': None,
                                            'row': row_num, 'alert_col': alert_sent_col,
                                            'reason': accept_context,
                                            'confidence': 'high',
                                        })
                                else:
                                    # LIKELY: try to PROMOTE to HIGH by cross-checking two independent
                                    # signals against the matched row — HUD Case # (column U) AND the
                                    # accepted bid amount (vs column E Purchase Contract Price).
                                    # Both must match — a single-signal match is not enough. If either
                                    # is missing or mismatched we KEEP the LIKELY signal (never suppress).
                                    row_case_number = (record.get('HUD Case #') or '').strip()
                                    email_case_number = extract_hud_case_number(full_text)
                                    email_bid_amount = extract_accepted_bid_amount(full_text)
                                    purchase_price_str = record.get('Purchase Contract Price', '')

                                    case_match = _case_numbers_match(row_case_number, email_case_number)
                                    bid_match = _bid_matches_purchase(email_bid_amount, purchase_price_str)
                                    promote = case_match and bid_match

                                    if promote:
                                        # PROMOTED — treat as HIGH: write Status=Accepted, tag Notes, alert high.
                                        # Same rule as HIGH above: only STP suppresses.
                                        if current_status != 'STP':
                                            if current_status != 'Accepted':
                                                _set_status(row_num, 'Accepted')
                                            accept_note = (
                                                f"[ACCEPTED (promoted from LIKELY — Case# {email_case_number} "
                                                f"+ Bid ${email_bid_amount:,} matched): {accept_context} — "
                                                f"{datetime.now().strftime('%m/%d/%Y')}]"
                                            )
                                            new_notes = f"{existing_notes} | {accept_note}" if existing_notes else accept_note
                                            _set_notes(row_num, new_notes)
                                            print(f"  🎉 PROMOTED LIKELY→HIGH for row {row_num} (Case# + Bid matched)")
                                            alerts.append({
                                                'type': 'ACCEPTED',
                                                'address': record.get('Address'),
                                                'purchase_price': clean_price(purchase_price_str),
                                                'counter_price': None, 'difference': None,
                                                'row': row_num, 'alert_col': alert_sent_col,
                                                'reason': f"{accept_context} (promoted: case# {email_case_number}, bid ${email_bid_amount:,})",
                                                'confidence': 'high',
                                                'promoted_from': 'likely',
                                            })
                                        else:
                                            print(f"  Skipping promoted ACCEPTED for row {row_num} — status is STP")
                                    else:
                                        # Standard LIKELY path: annotate Notes + send hedged amber alert.
                                        # Dedup: skip if already flagged or a definitive status is set.
                                        why_not = []
                                        if not case_match:
                                            why_not.append(
                                                f"case# mismatch (row={row_case_number!r}, email={email_case_number!r})"
                                                if row_case_number or email_case_number else "no case# on row or in email"
                                            )
                                        if not bid_match:
                                            why_not.append(
                                                f"bid mismatch (email=${email_bid_amount}, row=${clean_price(purchase_price_str)})"
                                                if email_bid_amount else "no bid amount extracted"
                                            )
                                        print(f"  Not promoting LIKELY→HIGH for row {row_num}: {'; '.join(why_not)}")

                                        if "[LIKELY ACCEPTED — VERIFY" in existing_notes:
                                            print(f"  Skipping LIKELY alert for row {row_num} — already flagged in Notes")
                                        elif current_status in ['Accepted', 'Rejected', 'STP']:
                                            print(f"  Skipping LIKELY alert for row {row_num} — definitive status already set ({current_status!r})")
                                        else:
                                            likely_note = f"[LIKELY ACCEPTED — VERIFY: {accept_context} — {datetime.now().strftime('%m/%d/%Y')}]"
                                            new_notes = f"{existing_notes} | {likely_note}" if existing_notes else likely_note
                                            _set_notes(row_num, new_notes)
                                            print(f"  Notes flagged LIKELY ACCEPTED for row {row_num} (status unchanged: {current_status!r})")
                                            alerts.append({
                                                'type': 'ACCEPTED',
                                                'address': record.get('Address'),
                                                'purchase_price': clean_price(purchase_price_str),
                                                'counter_price': None, 'difference': None,
                                                'row': row_num, 'alert_col': alert_sent_col,
                                                'reason': accept_context,
                                                'confidence': 'likely',
                                                'preserved_status': current_status,
                                            })
                                break
                        # Skip to next email — don't process as counter
                        _remember(msg_id, subject)
                        continue

                    counter_price = extract_counter_price(full_text)
                    counter_date = datetime.now().strftime('%m/%d/%Y')

                    if counter_price:
                        print(f"  Counter price: ${counter_price:,}")
                        for i, record in enumerate(records):
                            if record.get('Address', '').strip().lower() == matched_address:
                                row_num = i + 2

                                # Check if there's already a counter price - save to notes
                                existing_counter = record.get('Counter Price', '')
                                existing_date = record.get('Counter Date', '')
                                existing_notes = _notes_now(row_num, record)
                                current_status = _status_now(row_num, record)

                                # Only worth a history note when the number actually moved.
                                # A re-forwarded notice carrying the same counter was appending
                                # "[Previous counter: $217,500 ... ]" to Notes on every run,
                                # which is both noise and a wasted Sheets write.
                                if (existing_counter and clean_price(existing_counter)
                                        and abs(clean_price(existing_counter) - counter_price) >= 1):
                                    # Save previous counter to notes
                                    prev_price = clean_price(existing_counter)
                                    prev_price_fmt = f"${prev_price:,}" if prev_price else existing_counter
                                    prev_date_fmt = existing_date if existing_date else "unknown date"
                                    history_note = f"[Previous counter: {prev_price_fmt} on {prev_date_fmt} — updated {datetime.now().strftime('%m/%d/%Y')}]"
                                    if existing_notes:
                                        new_notes = f"{existing_notes} | {history_note}"
                                    else:
                                        new_notes = history_note
                                    _set_notes(row_num, new_notes)
                                    print(f"  Previous counter saved to Notes!")

                                # Update with new counter price and date
                                sheet.update_cell(row_num, counter_price_col, f"${counter_price:,}")
                                sheet.update_cell(row_num, counter_date_col, counter_date)

                                # A counter notice must never downgrade a settled row.
                                # HUD sends the counter notice and the acceptance for the
                                # same case, and inbox order is not outcome order — whichever
                                # is processed last would otherwise win, turning an Accepted
                                # deal back into 'Counter'. This mirrors the guard the
                                # rejection path below already has. Counter price/date are
                                # still recorded; only Status is protected.
                                if current_status in COUNTER_KEEPS_STATUS:
                                    print(f"  Status left as {current_status!r} for row {row_num} — "
                                          f"a counter notice must not downgrade a settled deal "
                                          f"(counter price/date still recorded)")
                                else:
                                    _set_status(row_num, 'Counter')
                                print(f"  Sheet updated for row {row_num}!")

                                # Check alert thresholds — skipped for settled rows, where a
                                # "counter below your offer" alert would be actively misleading.
                                purchase_price = clean_price(record.get('Purchase Contract Price', ''))
                                try:
                                    alert_sent_col = headers.index('Alert Sent') + 1
                                except ValueError:
                                    alert_sent_col = None
                                if purchase_price and current_status not in ['Accepted', 'STP']:
                                    diff = counter_price - purchase_price

                                    # ONE ALERT PER COUNTER EMAIL — not per counter price.
                                    # Every counter notice HUD sends that lands within
                                    # CLOSE_DEAL_THRESHOLD is worth knowing about, even when it
                                    # repeats a price already alerted on, so there is
                                    # deliberately no Alert Sent check here.
                                    #
                                    # What stops the 30-minute repeats is the dedup ledger: each
                                    # Message-ID is recorded by _remember() once it reaches a
                                    # terminal state, and a recorded message is dropped during
                                    # triage on later runs. So a given email alerts exactly once,
                                    # while tomorrow's re-forward of the same counter is a new
                                    # email and alerts again — which is the intent.
                                    #
                                    # Alert Sent is still stamped by the caller after a
                                    # successful send; it is what the sheet-scan recovery path
                                    # (check_existing_counter_alerts) uses to retry a send that
                                    # failed, and it must stay out of this decision.
                                    if diff <= 0:
                                        alerts.append({'type': 'HOT', 'address': record.get('Address'), 'purchase_price': purchase_price, 'counter_price': counter_price, 'difference': diff, 'row': row_num, 'alert_col': alert_sent_col})
                                    elif diff <= CLOSE_DEAL_THRESHOLD:
                                        alerts.append({'type': 'CLOSE', 'address': record.get('Address'), 'purchase_price': purchase_price, 'counter_price': counter_price, 'difference': diff, 'row': row_num, 'alert_col': alert_sent_col})
                                break
                    else:
                        # Check if it's a rejection
                            rejection_kw, rejection_context = detect_rejection(full_text)
                            if rejection_kw:
                                print(f"  REJECTION detected: '{rejection_kw}'")
                                for i, record in enumerate(records):
                                    if record.get('Address', '').strip().lower() == matched_address:
                                        row_num = i + 2
                                        current_status = _status_now(row_num, record)
                                        if current_status not in ['Rejected', 'STP', 'Accepted']:
                                            _set_status(row_num, 'Rejected')
                                            existing_notes = _notes_now(row_num, record)
                                            rejection_note = f"[Rejected: {rejection_context} — {datetime.now().strftime('%m/%d/%Y')}]"
                                            new_notes = f"{existing_notes} | {rejection_note}" if existing_notes else rejection_note
                                            _set_notes(row_num, new_notes)
                                            print(f"  Sheet updated to Rejected for row {row_num}!")
                                            try:
                                                alert_sent_col = headers.index('Alert Sent') + 1
                                            except ValueError:
                                                alert_sent_col = None
                                            alerts.append({
                                                'type': 'REJECTED',
                                                'address': record.get('Address'),
                                                'purchase_price': clean_price(record.get('Purchase Contract Price', '')),
                                                'counter_price': None,
                                                'difference': None,
                                                'row': row_num,
                                                'alert_col': alert_sent_col,
                                                'reason': rejection_context
                                            })
                                        break
                            else:
                                print(f"  Could not extract price from email")
                else:
                    print(f"  No match - ignoring email")

                # Reached a normal terminal state (counter / rejection / no
                # match) — record it so future windowed runs skip it. The
                # except path below intentionally does NOT mark, so a transient
                # error retries on the next run instead of being lost.
                _remember(msg_id, subject)
            except Exception as e:
                print(f"  Error processing email: {e}")
                continue

        mail.logout()
    except Exception as e:
        print(f"Error connecting to Christian's Gmail: {e}")

    return alerts

# ============================================================
# ARCHIVE STP — WRITE SOLD PRICE
# ============================================================

def write_sold_price_to_archive(address, sold_price):
    try:
        from google.oauth2.service_account import Credentials
        import gspread
        scopes = [
            'https://www.googleapis.com/auth/spreadsheets',
            'https://www.googleapis.com/auth/drive'
        ]
        creds = _load_credentials(scopes)
        client = gspread.authorize(creds)
        spreadsheet = client.open_by_key(SPREADSHEET_ID)
        stp_sheet = spreadsheet.worksheet('Archive_STP')
        records = stp_sheet.get_all_records()
        for i, record in enumerate(records):
            if record.get('Address', '').strip().lower() == address.lower():
                stp_sheet.update_cell(i + 2, 17, f"${sold_price:,}")
                # Write STP date to column R (18)
                from datetime import datetime as dt
                stp_sheet.update_cell(i + 2, 18, dt.now().strftime('%m/%d/%Y'))
                print(f"  → Sold price ${sold_price:,} + STP Date written to Archive_STP row {i+2}")
                return True
        print(f"  → Address not found in Archive_STP: {address}")
        return False
    except Exception as e:
        print(f"  → Could not write to Archive_STP: {e}")
        return False

# ============================================================
# ============================================================
# ZILLOW STATUS CHECKER — powered by OpenWeb Ninja
# ============================================================

def _check_zillow_status_owin(address, zillow_url=None):
    """Check Zillow status via OpenWeb Ninja (address-based lookup).

    Returns: 'active' | 'pending' | 'sold' | None
    Fails loudly if API key is missing or rate-limited — no Apify fallback.
    """
    try:
        OWIN_KEY = OPENWEB_NINJA_API_KEY
        if not OWIN_KEY:
            print(f"  [OpenWeb] ERROR: OPENWEB_NINJA_API_KEY not set — cannot check status")
            return None

        print(f"  [OpenWeb] Looking up: {address}")

        resp = requests.get(
            "https://api.openwebninja.com/realtime-zillow-data/property-details-address",
            params={"address": address},
            headers={"x-api-key": OWIN_KEY},
            timeout=30,
        )

        if resp.status_code == 404:
            print(f"  [OpenWeb] Not found on Zillow")
            return None
        if resp.status_code == 429:
            print(f"  [OpenWeb] ERROR: Rate limited (429) — skipping property")
            return None
        if resp.status_code not in (200, 201):
            print(f"  [OpenWeb] HTTP {resp.status_code}: {resp.text[:200]}")
            return None

        body = resp.json()
        data = body.get("data") or body
        if not data or not data.get("zpid"):
            if resp.status_code == 200 and body.get("status") == "OK" and not body.get("error"):
                print(f"  [API_EMPTY_RESPONSE] address='{address}' request_id='{body.get('request_id', 'unknown')}' — endpoint returned empty data, treating as unknown")
            else:
                print(f"  [OpenWeb] No results returned")
            return None

        # Verify returned address matches queried address (multi-unit protection)
        returned_addr = data.get("streetAddress") or data.get("address") or ""
        from worker import _verify_address_match
        accept, unit_verified = _verify_address_match(address, returned_addr)
        if not accept:
            print(f"  [OpenWeb] Address mismatch — skipping (queried '{address}', got '{returned_addr}')")
            return None

        home_status = str(data.get("homeStatus", "")).upper()
        print(f"  [OpenWeb] homeStatus={home_status}")

        # Check contingentListingType FIRST
        contingent = str(data.get("contingentListingType", "") or "").upper()
        if "UNDER_CONTRACT" in contingent or "CONTINGENT" in contingent:
            print(f"  [OpenWeb] contingentListingType={contingent} — treating as pending")
            return "pending"

        if "SOLD" in home_status or "RECENTLY_SOLD" in home_status or "FORECLOSED" in home_status or "CLOSED" in home_status:
            return "sold"
        elif "PENDING" in home_status or "UNDER_CONTRACT" in home_status:
            return "pending"
        elif "FOR_SALE" in home_status or "ACTIVE" in home_status:
            sub_type = data.get("listing_sub_type", {}) or {}
            if sub_type.get("is_pending", False):
                print(f"  [OpenWeb] listing_sub_type.is_pending=True — treating as pending")
                return "pending"
            return "active"
        elif home_status == "OTHER":
            print(f"  [OpenWeb] Status OTHER = likely Under Contract, treating as pending")
            return "pending"
        else:
            print(f"  [OpenWeb] Unrecognized status: {home_status}")
            return None

    except Exception as e:
        print(f"  [OpenWeb] Error: {e}")
        return None


# ============================================================
# COUNTER PRICE ALERTS FROM EXISTING SHEET DATA
# ============================================================

def check_existing_counter_alerts(records, sheet, headers):
    alerts = []

    # Get or create Alert Sent column
    if 'Alert Sent' not in headers:
        sheet.update_cell(1, len(headers) + 1, 'Alert Sent')
        headers.append('Alert Sent')
        print("  Added 'Alert Sent' column to sheet")

    alert_sent_col = headers.index('Alert Sent') + 1

    for i, record in enumerate(records):
        address = record.get('Address', '').strip()
        if not address:
            continue

        # Skip if already alerted
        already_alerted = record.get('Alert Sent', '').strip()
        if already_alerted == 'Yes':
            continue

        purchase_price = clean_price(record.get('Purchase Contract Price'))
        counter_price = clean_price(record.get('Counter Price'))
        status = record.get('Status (/Accepted/Rejected/Counter)', '')
        if not purchase_price or not counter_price:
            continue
        if 'counter' not in str(status).lower():
            continue
        diff = counter_price - purchase_price
        if diff <= 0:
            alerts.append({'type': 'HOT', 'address': address, 'purchase_price': purchase_price, 'counter_price': counter_price, 'difference': diff, 'row': i + 2, 'alert_col': alert_sent_col})
        elif diff <= CLOSE_DEAL_THRESHOLD:
            alerts.append({'type': 'CLOSE', 'address': address, 'purchase_price': purchase_price, 'counter_price': counter_price, 'difference': diff, 'row': i + 2, 'alert_col': alert_sent_col})
    return alerts

# ============================================================
# EMAIL SENDER
# ============================================================

def send_email(subject, html_body, property_label=None, alert_type=None):
    """Send an alert via Resend HTTP API.

    Replaces Gmail SMTP, which failed with OSError ENETUNREACH from
    Railway (outbound SMTP egress blocked or IPv6 route pothole — 3
    confirmed silent failures in 3 days on 2026-06-24/25/26). Resend
    uses HTTPS port 443 which Railway always permits.

    Retry + sentinel logic lives in email_sender.send_via_resend.
    Failures write [RESEND_ALERT_FAILED] to stderr, which the worker
    surfaces in Railway logs via _surface_stderr_sentinels (even when
    the subprocess exits 0).

    Also writes to SentNotification audit log.

    Args:
        subject: email subject line
        html_body: HTML content
        property_label: address or identifier for the audit log
        alert_type: 'hot' / 'close' / 'accepted' / 'likely_accepted' /
                    'rejected' / 'back_on_market' — for audit log
    """
    from email_sender import send_via_resend
    sent_ok, error_msg = send_via_resend(ALERT_EMAILS, subject, html_body)

    # Audit log — write to Postgres SentNotification (best-effort; never raises)
    try:
        _audit_log_alert(property_label, alert_type, subject, sent_ok, error_msg)
    except Exception as e:
        sys.stderr.write(f"[AUDIT_LOG_FAILED] {type(e).__name__}: {str(e)[:200]}\n")
        sys.stderr.flush()

    return sent_ok


def _audit_log_alert(property_label, alert_type, subject, sent_ok, error_msg):
    """Write outbound-alert attempt to SentNotification table for audit.

    property_id is left NULL — dealflow_updater works off sheet addresses,
    not PreForeclosure IDs. The property_label goes into email_subject so
    "did the Coral St alert fire today?" is a single grep. notification_type
    keeps the 'gmail_alert_' prefix for backward-compat with existing audit
    rows; semantically these are "outbound user alerts" regardless of the
    underlying provider.
    """
    if not alert_type:
        return  # Skip audit for one-off email_sent flows that didn't pass a type
    sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
    from database import get_session, SentNotification
    from datetime import datetime as _dt
    db = get_session()
    try:
        full_subject = f"[{property_label or 'unknown'}] {subject}"[:500]
        db.add(SentNotification(
            property_id=None,
            notification_type=f"gmail_alert_{alert_type}",
            sent_at=_dt.utcnow(),
            email_subject=full_subject,
            email_status="sent" if sent_ok else "failed",
            error_message=error_msg,
        ))
        db.commit()
    finally:
        db.close()

def _clear_alert_sent(sheet, alert):
    """Blank the Alert Sent cell for an alert whose send failed.

    Keeps the column honest — it means "delivered", not "attempted" — and is
    what lets check_existing_counter_alerts re-queue the row on a later run.
    Without it, a failed send on a row already marked 'Yes' from an earlier
    counter round was lost: the email is in the dedup ledger (so the email path
    skips it) and the sheet-scan path skips 'Yes' rows.

    Best-effort: a Sheets error here must not abort the remaining alerts.
    """
    try:
        sheet.update_cell(alert['row'], alert['alert_col'], '')
        print(f"  Alert Sent cleared for {alert['address']} — send failed, "
              f"a later run will retry it")
    except Exception as exc:
        print(f"  Could not clear Alert Sent for {alert['address']}: {exc}")


# Priority when one address has several alerts in a run (lower = more important).
ALERT_PRIORITY = {('ACCEPTED', 'high'): 0, ('ACCEPTED', 'likely'): 1,
                  'REJECTED': 2, 'HOT': 3, 'CLOSE': 4}


def _alert_rank(a):
    if a['type'] == 'ACCEPTED':
        return ALERT_PRIORITY.get(('ACCEPTED', a.get('confidence', 'high')), 0)
    return ALERT_PRIORITY.get(a['type'], 99)


def _pick_alerts(alerts):
    """One alert per address: the most important one, not the first one.

    The first-one-wins merge dropped both BID ACCEPTED alerts on 2026-11-17:
    each case's Final Verification email (read as LIKELY) was processed seconds
    before its Notification email (HIGH), so only the hedged LIKELY alert went
    out. Exception: an acceptance (firm or LIKELY) and a REJECTED for the same
    address are both sent, so the conflict is visible. Input order is kept for
    the survivors.
    """
    by_addr = {}
    for a in alerts:
        by_addr.setdefault(a['address'], []).append(a)
    keep = set()
    for group in by_addr.values():
        best = min(group, key=_alert_rank)
        keep.add(id(best))
        if best['type'] == 'ACCEPTED':
            rejected = [a for a in group if a['type'] == 'REJECTED']
            if rejected:
                keep.add(id(rejected[0]))
    return [a for a in alerts if id(a) in keep]


def send_alerts(alerts, back_on_market=[]):
    """Send the alert digests. Returns the set of addresses actually delivered.

    Callers use the return value to decide whether to stamp 'Alert Sent' = Yes.
    Previously they stamped it unconditionally, so a failed send (e.g. a missing
    RESEND_API_KEY) still marked the row as alerted and the miss was invisible —
    the row looked handled and no later run would retry it.
    """
    delivered = set()

    def _dispatch(group, subject, html, alert_type):
        """Send one digest; record its addresses only if the send succeeded."""
        label = ", ".join(a['address'] for a in group[:3])
        if send_email(subject, html, property_label=label, alert_type=alert_type):
            delivered.update(a['address'] for a in group)
        else:
            print(f"  [alert] {alert_type} digest FAILED to send — "
                  f"not marking Alert Sent for: {label}")

    hot = [a for a in alerts if a['type'] == 'HOT']
    if hot:
        html = "<html><body>"
        html += "<h2 style='color:red;'>🚨 HOT ALERT — Counter At or Below Your Offer!</h2>"
        html += "<p>Move fast on these properties!</p>"
        html += "<table border='1' cellpadding='8' style='border-collapse:collapse;width:100%;'>"
        html += "<tr style='background:#ff4444;color:white;'><th>Address</th><th>Your Offer</th><th>Their Counter</th><th>Difference</th><th>Offer to Net Counter (6%)</th></tr>"
        for a in hot:
            offer_to_net = int(a['counter_price'] / 0.94)
            html += f"<tr><td><b>{a['address']}</b></td><td>${a['purchase_price']:,}</td><td>${a['counter_price']:,}</td><td style='color:green;'><b>${abs(a['difference']):,} BELOW your offer!</b></td><td style='color:blue;'><b>${offer_to_net:,}</b></td></tr>"
        html += "</table></body></html>"
        _dispatch(hot, "🚨 HOT ALERT - Counter At or Below Your Offer Price!", html, 'hot')

    close = [a for a in alerts if a['type'] == 'CLOSE']
    if close:
        html = "<html><body>"
        html += "<h2 style='color:orange;'>⚠️ CLOSE DEAL ALERT — Counter Within $30k of Your Offer!</h2>"
        html += "<p>Worth negotiating on these properties!</p>"
        html += "<table border='1' cellpadding='8' style='border-collapse:collapse;width:100%;'>"
        html += "<tr style='background:#ff9900;color:white;'><th>Address</th><th>Your Offer</th><th>Their Counter</th><th>Gap</th><th>Offer to Net Counter (6%)</th></tr>"
        for a in close:
            offer_to_net = int(a['counter_price'] / 0.94)
            html += f"<tr><td><b>{a['address']}</b></td><td>${a['purchase_price']:,}</td><td>${a['counter_price']:,}</td><td style='color:orange;'><b>${a['difference']:,} apart</b></td><td style='color:blue;'><b>${offer_to_net:,}</b></td></tr>"
        html += "</table></body></html>"
        _dispatch(close, "⚠️ CLOSE DEAL ALERT - Counter Within $30k of Your Offer!", html, 'close')

    # Split ACCEPTED alerts by confidence — HIGH gets the confident "DEAL WON"
    # email; LIKELY gets a hedged "VERIFY" email so the user knows to check
    # the original message before treating as a real win (Status is unchanged
    # in the sheet for LIKELY — only Notes is flagged).
    high_conf = [a for a in alerts if a['type'] == 'ACCEPTED' and a.get('confidence') != 'likely']
    likely = [a for a in alerts if a['type'] == 'ACCEPTED' and a.get('confidence') == 'likely']

    if high_conf:
        html = "<html><body>"
        html += "<h2 style='color:#22c55e;'>🎉 BID ACCEPTED — DEAL WON!</h2>"
        html += "<p style='font-size:16px;'>Congratulations! The following bid(s) have been accepted:</p>"
        html += "<table border='1' cellpadding='8' style='border-collapse:collapse;width:100%;'>"
        html += "<tr style='background:#166534;color:white;'><th>Address</th><th>Your Offer</th><th>Details</th></tr>"
        for a in high_conf:
            offer_str = f"${a['purchase_price']:,}" if a.get('purchase_price') else "N/A"
            html += f"<tr><td><b>{a['address']}</b></td><td>{offer_str}</td><td>{a.get('reason', '')[:150]}</td></tr>"
        html += "</table>"
        html += "<p style='color:#22c55e;font-weight:bold;font-size:18px;'>⚡ TAKE IMMEDIATE ACTION — Proceed to closing!</p>"
        html += "</body></html>"
        _dispatch(high_conf, "🎉 BID ACCEPTED — " + ", ".join(a['address'] for a in high_conf[:3]),
                  html, 'accepted')

    if likely:
        html = "<html><body>"
        html += "<h2 style='color:#f59e0b;'>⚠️ LIKELY ACCEPTED — VERIFY</h2>"
        html += "<p style='font-size:14px;'>The following email(s) matched positive acceptance language but did NOT explicitly name your bid. The keyword may be describing a competing offer being accepted. <b>Open the actual email in Christian's Gmail and confirm before treating as a win.</b></p>"
        html += "<table border='1' cellpadding='8' style='border-collapse:collapse;width:100%;'>"
        html += "<tr style='background:#92400e;color:white;'><th>Address</th><th>Your Offer</th><th>Status (unchanged)</th><th>Matched context (verify against email)</th></tr>"
        for a in likely:
            offer_str = f"${a['purchase_price']:,}" if a.get('purchase_price') else "N/A"
            preserved = a.get('preserved_status') or '(unknown)'
            html += f"<tr><td><b>{a['address']}</b></td><td>{offer_str}</td><td><i>{preserved}</i></td><td style='font-style:italic;color:#475569;'>{a.get('reason', '')[:200]}</td></tr>"
        html += "</table>"
        html += "<p style='color:#92400e;font-weight:bold;font-size:14px;'>Sheet Status was LEFT UNCHANGED. The Notes column has been tagged [LIKELY ACCEPTED — VERIFY] so you can review. After verifying the actual email, manually update Status to Accepted (real win) or Rejected (false positive).</p>"
        html += "</body></html>"
        _dispatch(likely, "⚠️ LIKELY ACCEPTED (VERIFY) — " + ", ".join(a['address'] for a in likely[:3]),
                  html, 'likely_accepted')

    rejected = [a for a in alerts if a['type'] == 'REJECTED']
    if rejected:
        html = "<html><body>"
        html += "<h2 style='color:#dc2626;'>❌ OFFER REJECTED</h2>"
        html += "<p>The following offers were rejected by the seller. Consider resubmitting with better terms or moving on.</p>"
        html += "<table border='1' cellpadding='8' style='border-collapse:collapse;width:100%;'>"
        html += "<tr style='background:#dc2626;color:white;'><th>Address</th><th>Your Offer</th><th>Reason</th></tr>"
        for a in rejected:
            offer_str = f"${a['purchase_price']:,}" if a.get('purchase_price') else "N/A"
            html += f"<tr><td><b>{a['address']}</b></td><td>{offer_str}</td><td>{a.get('reason', 'Unknown')}</td></tr>"
        html += "</table></body></html>"
        _dispatch(rejected, "❌ Offer Rejected — " + ", ".join(a['address'] for a in rejected[:3]),
                  html, 'rejected')

    if back_on_market:
        hud = [a for a in back_on_market if str(a.get('lead_source','')).upper() == 'HUD']
        other = [a for a in back_on_market if str(a.get('lead_source','')).upper() != 'HUD']
        html = "<html><body>"
        html += "<h2 style='color:blue;'>🔄 BACK ON MARKET — Previously Pending Properties!</h2>"
        html += "<p>These properties fell out of escrow and are back for sale. Consider resubmitting!</p>"
        if hud:
            html += "<h3 style='color:red;background:#fff3cd;padding:8px;'>🚨 HUD PROPERTIES — RESUBMIT IMMEDIATELY!</h3>"
            html += "<table border='1' cellpadding='8' style='border-collapse:collapse;width:100%;margin-bottom:20px;'>"
            html += "<tr style='background:#ff4444;color:white;'><th>Address</th><th>Your Offer</th><th>ARV</th><th>Status</th></tr>"
            for a in hud:
                html += f"<tr style='background:#fff3cd;'><td><b>🏠 {a['address']}</b></td><td>${a['purchase_price']:,}</td><td>{a['arv']}</td><td style='color:red;'><b>⚡ HUD - RESUBMIT NOW!</b></td></tr>"
            html += "</table>"
        if other:
            html += "<h3 style='color:blue;'>Other Properties Back on Market</h3>"
            html += "<table border='1' cellpadding='8' style='border-collapse:collapse;width:100%;'>"
            html += "<tr style='background:#1a73e8;color:white;'><th>Address</th><th>Your Offer</th><th>ARV</th><th>Status</th></tr>"
            for a in other:
                html += f"<tr><td><b>{a['address']}</b></td><td>${a['purchase_price']:,}</td><td>{a['arv']}</td><td style='color:blue;'><b>Verify & Consider Resubmitting</b></td></tr>"
            html += "</table>"
        html += "</body></html>"
        subject = "🚨 HUD BACK ON MARKET!" if hud else "🔄 BACK ON MARKET - Previously Pending Properties!"
        _dispatch(back_on_market, subject, html, 'back_on_market')

    return delivered

# ============================================================
# GMAIL-ONLY RUN (counters only, no Zillow)
# ============================================================

def run_gmail_only(sheet, records, headers):
    print("\n[MODE: Gmail-Only — Skipping Zillow]")

    # Step 1: Read Christian's Gmail
    email_alerts = read_christian_emails(sheet, records)
    records = sheet.get_all_records()

    # Step 2: Check existing counter alerts
    print("\n--- Checking Existing Counter Prices ---")
    existing_alerts = check_existing_counter_alerts(records, sheet, headers)

    # Combine: the most important alert per address (see _pick_alerts)
    unique_alerts = _pick_alerts(email_alerts + existing_alerts)

    # Send alerts
    if unique_alerts:
        print(f"\nSending {len(unique_alerts)} alert(s)...")
        delivered = send_alerts(unique_alerts)
        for a in unique_alerts:
            if 'row' in a and 'alert_col' in a and a['alert_col']:
                if a['address'] not in delivered:
                    # Clear the flag rather than leaving whatever was there.
                    # 'Alert Sent' means "an alert was delivered", so a failed
                    # send must not leave a stale 'Yes' from an earlier round
                    # standing — that combination lost the alert outright: the
                    # email is already in the dedup ledger so the email path
                    # will not see it again, and check_existing_counter_alerts
                    # skips rows marked 'Yes', so nothing retried it. Clearing
                    # hands the row back to that recovery path on the next run.
                    _clear_alert_sent(sheet, a)
                    continue
                sheet.update_cell(a['row'], a['alert_col'], 'Yes')
                print(f"  Marked Alert Sent for: {a['address']}")
    else:
        print("\nNo new alerts.")

# ============================================================
# FULL RUN (Gmail + Zillow + Alerts)
# ============================================================

def run_full(sheet, records, headers, status_col):
    print("\n[MODE: Full Run — Gmail + Zillow + Alerts]")

    # Step 1: Read Christian's Gmail
    email_alerts = read_christian_emails(sheet, records)
    records = sheet.get_all_records()

    # Step 2: Check existing counter alerts
    print("\n--- Checking Existing Counter Prices ---")
    existing_alerts = check_existing_counter_alerts(records, sheet, headers)

    # Combine: the most important alert per address (see _pick_alerts)
    unique_alerts = _pick_alerts(email_alerts + existing_alerts)

    # Step 3: Check Zillow status
    print("\n--- Checking Zillow Status ---")
    updated_count = 0
    back_on_market = []

    # Load Zillow URLs from sheet hyperlinks
    zillow_url_map = get_zillow_urls_from_sheet()

    for i, record in enumerate(records):
        address = record.get('Address', '').strip()
        if not address or len(address) < 10:
            continue
        # Stripped for the same reason as _status_now: 'Rejected ' / 'Accepted '
        # would otherwise skip this guard and be overwritten to STP.
        current_status = str(record.get('Status (/Accepted/Rejected/Counter)', '') or '').strip()
        if current_status in ['Accepted', 'Rejected', 'Closed', 'STP'] or is_do_not_resubmit(current_status):
            continue

        # Get Zillow URL from hyperlink map
        zillow_url = zillow_url_map.get(address.lower())
        if zillow_url and '?' in zillow_url:
            zillow_url = zillow_url.split('?')[0]

        print(f"[{i+1}/{len(records)}] {address}")
        zillow_status = _check_zillow_status_owin(address, zillow_url=zillow_url)

        if zillow_status == 'sold':
            if current_status not in ['STP', 'Closed', 'Accepted', 'Rejected']:
                print(f"  → Sold! Updating to STP")
                sheet.update_cell(i + 2, status_col, 'STP')
                updated_count += 1
                # Write STP date to main sheet
                if 'STP Date' in headers:
                    stp_date_col = headers.index('STP Date') + 1
                    sheet.update_cell(i + 2, stp_date_col, datetime.now().strftime('%m/%d/%Y'))
                # Write to Archive_STP
                write_sold_price_to_archive(address, None)
        elif zillow_status == 'active':
            if current_status in ['Pending', 'Resubmit']:
                # Skip if alert already sent for this property
                already_alerted = record.get('Alert Sent', '').strip()
                if already_alerted == 'Yes':
                    print(f"  → Active but alert already sent — skipping")
                    continue
                print(f"  → Zillow shows Active — sending alert to verify manually")
                updated_count += 1
                purchase_price = clean_price(record.get('Purchase Contract Price', ''))
                alert_sent_col = headers.index('Alert Sent') + 1 if 'Alert Sent' in headers else None
                back_on_market.append({
                    'address': address,
                    'purchase_price': purchase_price or 0,
                    'arv': record.get('ARV', 'N/A'),
                        'lead_source': record.get('Lead Source', ''),
                    'row': i + 2,
                    'alert_col': alert_sent_col
                })
            else:
                print(f"  → Active (no change needed)")
        elif zillow_status == 'pending':
            if current_status == 'Sent':
                print(f"  → Now Pending on Zillow, was Sent → updating to Pending")
                sheet.update_cell(i + 2, status_col, 'Pending')
                updated_count += 1
            elif current_status == 'Pending':
                print(f"  → Still Pending (no change)")
            else:
                print(f"  → Pending on Zillow, status is {current_status} (no change)")
        else:
            print(f"  → Could not determine status")

        time.sleep(2)

    # Send all alerts
    if unique_alerts or back_on_market:
        print(f"\nSending alerts...")
        delivered = send_alerts(unique_alerts, back_on_market)
        for a in unique_alerts + back_on_market:
            if 'row' in a and 'alert_col' in a and a['alert_col']:
                if a['address'] not in delivered:
                    _clear_alert_sent(sheet, a)
                    continue
                sheet.update_cell(a['row'], a['alert_col'], 'Yes')
                print(f"  Marked Alert Sent for: {a['address']}")
    else:
        print("\nNo alerts to send.")

    print(f"\nDone! Updated {updated_count} properties.")

# ============================================================
# TEST MODE — pass/fail report, zero sheet writes
# ============================================================

def run_test():
    results = []

    def check(label, fn):
        try:
            result = fn()
            status = 'PASS' if result else 'FAIL'
            detail = result if isinstance(result, str) else ''
        except Exception as e:
            status = 'FAIL'
            detail = str(e)
        results.append((label, status, detail))
        icon = '✅' if status == 'PASS' else '❌'
        print(f"  {icon}  {label:<40} {status}  {detail}")

    print("\n" + "="*60)
    print("DealFlow Updater — TEST MODE")
    print("Read-only. Nothing will be written to the sheet.")
    print("="*60 + "\n")

    # ── 1. Google Sheet connection ──────────────────────────
    print("[ 1 / 4 ] Google Sheet")
    sheet_obj = [None]
    def test_sheet():
        scopes = [
            'https://www.googleapis.com/auth/spreadsheets',
            'https://www.googleapis.com/auth/drive'
        ]
        creds = _load_credentials(scopes)
        client = gspread.authorize(creds)
        sheet = client.open_by_key(SPREADSHEET_ID).sheet1
        sheet_obj[0] = sheet
        records = sheet.get_all_records()
        headers = sheet.row_values(1)
        required = ['Address', 'Status (/Accepted/Rejected/Counter)',
                    'Counter Price', 'Counter Date', 'Notes']
        missing = [c for c in required if c not in headers]
        if missing:
            return f"Connected but missing columns: {missing}"
        return f"Connected — {len(records)} rows, all required columns found"
    check("Sheet connection + columns", test_sheet)

    # ── 2. Christian's Gmail (IMAP read) ───────────────────
    print("\n[ 2 / 4 ] Christian's Gmail (unmatched.dealflow@gmail.com)")
    def test_christian_gmail():
        mail = imaplib.IMAP4_SSL('imap.gmail.com', timeout=IMAP_TIMEOUT)
        mail.login(CHRISTIAN_GMAIL, CHRISTIAN_APP_PASSWORD)
        mail.select('inbox')
        status, messages = mail.search(None, 'UNSEEN')
        count = len(messages[0].split()) if messages[0] else 0
        mail.logout()
        return f"Login OK — {count} unread email(s) in inbox"
    check("IMAP login + inbox access", test_christian_gmail)

    # ── 3. Your Gmail SMTP (outbound alerts) ───────────────
    print("\n[ 3 / 4 ] Your Gmail SMTP (dealflow.alerts@gmail.com)")
    def test_smtp():
        with smtplib.SMTP_SSL('smtp.gmail.com', 465) as server:
            server.login(YOUR_GMAIL, YOUR_APP_PASSWORD)
        return "SMTP login OK — outbound email ready"
    check("SMTP login (outbound alerts)", test_smtp)

    # ── 4. OpenWeb Ninja Zillow lookup ──────────────────────
    print("\n[ 4 / 4 ] OpenWeb Ninja Zillow API")
    def test_owin():
        key = OPENWEB_NINJA_API_KEY
        if not key:
            raise Exception("OPENWEB_NINJA_API_KEY not set")
        r = requests.get(
            "https://api.openwebninja.com/realtime-zillow-data/property-details-address",
            params={"address": "3524 E Elgin St, Gilbert, AZ 85295"},
            headers={"x-api-key": key},
            timeout=30,
        )
        if r.status_code not in [200, 201]:
            raise Exception(f"HTTP {r.status_code}: {r.text[:200]}")
        data = r.json().get("data") or r.json()
        if not data or not data.get("zpid"):
            raise Exception("No data returned")
        return f"OK — zpid={data.get('zpid')} homeStatus={data.get('homeStatus')}"
    check("Zillow lookup via OpenWeb Ninja", test_owin)

    # ── Summary ────────────────────────────────────────────
    passed = sum(1 for _, s, _ in results if s == 'PASS')
    total  = len(results)
    print("\n" + "="*60)
    print(f"  Result: {passed}/{total} checks passed")
    if passed == total:
        print("  All systems go — safe to run full mode.")
    else:
        print("  Fix the failing checks above before running full mode.")
    print("="*60 + "\n")



# ============================================================
# REFRESH STP REPORT
# ============================================================

def run_refresh_report():
    print("\n[MODE: Refresh STP Report]")
    from google.oauth2.service_account import Credentials
    import gspread

    scopes = [
        'https://www.googleapis.com/auth/spreadsheets',
        'https://www.googleapis.com/auth/drive'
    ]
    creds = _load_credentials(scopes)
    client = gspread.authorize(creds)
    spreadsheet = client.open_by_key(SPREADSHEET_ID)

    stp_report = spreadsheet.worksheet('STP Report')
    stp_report.clear()
    stp_sheet = spreadsheet.worksheet('Archive_STP')
    records = stp_sheet.get_all_records()
    print(f"Found {len(records)} STP records")

    def parse_price(val):
        if not val:
            return None
        try:
            return int(float(str(val).replace('$','').replace(',','')))
        except:
            return None

    def parse_month(date_str):
        if not date_str:
            return None
        date_str = str(date_str).strip().split(' ')[0]
        for fmt in ['%m/%d/%Y', '%Y-%m-%d', '%m/%d/%y']:
            try:
                return datetime.strptime(date_str, fmt)
            except:
                continue
        return None

    months = {}
    all_props = [r for r in records if r.get('Status (/Accepted/Rejected/Counter)','').strip() == 'STP']
    for r in all_props:
        date_str = r.get('STP Date', '') or r.get('Sent Date', '') or r.get('Date Entered', '')
        dt = parse_month(str(date_str))
        if dt:
            key = dt.strftime('%Y-%m')
            label = dt.strftime('%B %Y')
            if key not in months:
                months[key] = label

    months_sorted = sorted(months.items())
    print(f"Found months: {[m[1] for m in months_sorted]}")

    all_data = []
    all_data.append(['STP REPORT — Deal Performance Analysis', '', '', '', '', '', ''])
    all_data.append([f'Last updated: {datetime.now().strftime("%m/%d/%Y %I:%M %p")}', '', '', '', '', '', ''])
    all_data.append(['', '', '', '', '', '', ''])

    total_stp = len(all_props)
    offers = [parse_price(r.get('Purchase Contract Price')) for r in all_props]
    sold_prices = [parse_price(r.get('Sold Price')) for r in all_props]
    offers_valid = [p for p in offers if p]
    sold_valid = [p for p in sold_prices if p]
    avg_offer = int(sum(offers_valid)/len(offers_valid)) if offers_valid else 0
    avg_sold = int(sum(sold_valid)/len(sold_valid)) if sold_valid else 0
    avg_gap = int(avg_sold - avg_offer) if avg_offer and avg_sold else 0

    hud = len([r for r in all_props if str(r.get('Lead Source','')).upper() == 'HUD'])
    reo = len([r for r in all_props if str(r.get('Lead Source','')).upper() == 'REO'])
    other = len([r for r in all_props if str(r.get('Lead Source','')).upper() not in ['HUD','REO']])

    all_data.append(['📊 OVERALL STATS', '', '', '', '', '', ''])
    all_data.append(['Total STPs', total_stp, '', 'Lead Source Breakdown', '', '', ''])
    all_data.append(['Avg Offer Price', f'${avg_offer:,}' if avg_offer else 'N/A', '', 'HUD', hud, '', ''])
    all_data.append(['Avg Sold Price', f'${avg_sold:,}' if avg_sold else 'N/A', '', 'REO', reo, '', ''])
    all_data.append(['Avg Gap', f'${avg_gap:,}' if avg_gap else 'N/A (no sold prices yet)', '', 'Other', other, '', ''])
    all_data.append(['', '', '', '', '', '', ''])

    for month_key, month_label in months_sorted:
        month_records = []
        for r in all_props:
            date_str = r.get('STP Date', '') or r.get('Sent Date', '') or r.get('Date Entered', '')
            dt = parse_month(str(date_str))
            if dt and dt.strftime('%Y-%m') == month_key:
                month_records.append(r)

        if not month_records:
            continue

        all_data.append([f'📅 {month_label.upper()}', '', '', '', '', '', ''])
        all_data.append(['Address', 'Lead Source', 'Your Offer', 'Sold Price', 'Difference', '% Gap', 'Notes'])

        month_offers = []
        month_sold = []

        for r in month_records:
            address = r.get('Address', '')
            lead = r.get('Lead Source', '')
            offer = parse_price(r.get('Purchase Contract Price'))
            sold = parse_price(r.get('Sold Price'))
            notes = r.get('Notes', '')

            offer_str = f'${offer:,}' if offer else 'N/A'
            if sold:
                sold_str = f'${sold:,}'
                diff = sold - offer if offer else None
                diff_str = f'${diff:,}' if diff is not None else 'N/A'
                pct = f'{((diff/offer)*100):.1f}%' if offer and diff is not None else 'N/A'
                month_offers.append(offer)
                month_sold.append(sold)
            else:
                sold_str = 'Sold price pending'
                diff_str = 'N/A'
                pct = 'N/A'
                if offer:
                    month_offers.append(offer)

            all_data.append([address, lead, offer_str, sold_str, diff_str, pct, notes[:50] if notes else ''])

        m_avg_offer = int(sum(month_offers)/len(month_offers)) if month_offers else 0
        m_avg_sold = int(sum(month_sold)/len(month_sold)) if month_sold else 0
        m_avg_gap = m_avg_sold - m_avg_offer if m_avg_offer and m_avg_sold else 0
        all_data.append([f'Month Total: {len(month_records)} STPs', '',
                         f'Avg: ${m_avg_offer:,}' if m_avg_offer else '',
                         f'Avg: ${m_avg_sold:,}' if m_avg_sold else 'No sold prices yet',
                         f'Avg gap: ${m_avg_gap:,}' if m_avg_gap else '', '', ''])
        all_data.append(['', '', '', '', '', '', ''])

    stp_report.update(values=all_data, range_name='A1')

    # Apply formatting
    requests = [
        {"updateDimensionProperties": {"range": {"sheetId": stp_report.id, "dimension": "COLUMNS", "startIndex": 0, "endIndex": 1}, "properties": {"pixelSize": 280}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": stp_report.id, "dimension": "COLUMNS", "startIndex": 1, "endIndex": 2}, "properties": {"pixelSize": 100}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": stp_report.id, "dimension": "COLUMNS", "startIndex": 2, "endIndex": 3}, "properties": {"pixelSize": 120}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": stp_report.id, "dimension": "COLUMNS", "startIndex": 3, "endIndex": 4}, "properties": {"pixelSize": 150}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": stp_report.id, "dimension": "COLUMNS", "startIndex": 4, "endIndex": 5}, "properties": {"pixelSize": 120}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": stp_report.id, "dimension": "COLUMNS", "startIndex": 5, "endIndex": 6}, "properties": {"pixelSize": 80}, "fields": "pixelSize"}},
        {"updateDimensionProperties": {"range": {"sheetId": stp_report.id, "dimension": "COLUMNS", "startIndex": 6, "endIndex": 7}, "properties": {"pixelSize": 300}, "fields": "pixelSize"}},
        {"repeatCell": {"range": {"sheetId": stp_report.id, "startRowIndex": 0, "endRowIndex": 1, "startColumnIndex": 0, "endColumnIndex": 7}, "cell": {"userEnteredFormat": {"backgroundColor": {"red": 0.1, "green": 0.2, "blue": 0.5}, "textFormat": {"bold": True, "fontSize": 16, "foregroundColor": {"red": 1, "green": 1, "blue": 1}}}}, "fields": "userEnteredFormat"}},
        {"repeatCell": {"range": {"sheetId": stp_report.id, "startRowIndex": 3, "endRowIndex": 4, "startColumnIndex": 0, "endColumnIndex": 7}, "cell": {"userEnteredFormat": {"backgroundColor": {"red": 0.2, "green": 0.2, "blue": 0.2}, "textFormat": {"bold": True, "fontSize": 12, "foregroundColor": {"red": 1, "green": 1, "blue": 1}}}}, "fields": "userEnteredFormat"}},
        {"updateSheetProperties": {"properties": {"sheetId": stp_report.id, "gridProperties": {"frozenRowCount": 1}}, "fields": "gridProperties.frozenRowCount"}},
    ]

    all_values = stp_report.get_all_values()
    for i, row in enumerate(all_values):
        if row and row[0].startswith('📅'):
            requests.append({"repeatCell": {"range": {"sheetId": stp_report.id, "startRowIndex": i, "endRowIndex": i+1, "startColumnIndex": 0, "endColumnIndex": 7}, "cell": {"userEnteredFormat": {"backgroundColor": {"red": 0.1, "green": 0.4, "blue": 0.7}, "textFormat": {"bold": True, "fontSize": 12, "foregroundColor": {"red": 1, "green": 1, "blue": 1}}}}, "fields": "userEnteredFormat"}})
        elif row and row[0] == 'Address':
            requests.append({"repeatCell": {"range": {"sheetId": stp_report.id, "startRowIndex": i, "endRowIndex": i+1, "startColumnIndex": 0, "endColumnIndex": 7}, "cell": {"userEnteredFormat": {"backgroundColor": {"red": 0.7, "green": 0.85, "blue": 1.0}, "textFormat": {"bold": True}}}, "fields": "userEnteredFormat"}})
        elif row and row[0].startswith('Month Total'):
            requests.append({"repeatCell": {"range": {"sheetId": stp_report.id, "startRowIndex": i, "endRowIndex": i+1, "startColumnIndex": 0, "endColumnIndex": 7}, "cell": {"userEnteredFormat": {"backgroundColor": {"red": 0.9, "green": 0.9, "blue": 0.9}, "textFormat": {"bold": True, "italic": True}}}, "fields": "userEnteredFormat"}})

    spreadsheet.batch_update({"requests": requests})
    print(f"\n✅ STP Report refreshed with {len(all_data)} rows and formatting applied!")

# ============================================================
# MAIN
# ============================================================

def main():
    # Determine mode: CLI arg takes priority, else schedule logic
    if len(sys.argv) > 1:
        mode = sys.argv[1].lower()
    else:
        mode = get_run_mode_from_schedule()

    now_pst = datetime.now(PST)
    print("\n" + "="*60)
    print(f"DealFlow Updater — {now_pst.strftime('%Y-%m-%d %I:%M %p %Z')}")
    print(f"Run mode: {mode.upper()}")
    print("="*60 + "\n")

    if mode == 'test':
        run_test()
        return

    if mode == 'skip':
        print("Outside scheduled hours (9AM–8PM PST). Nothing to do.")
        return

    sheet = connect_to_sheet()
    records = sheet.get_all_records()
    print(f"Found {len(records)} properties in sheet.")

    headers = sheet.row_values(1)
    try:
        status_col = headers.index('Status (/Accepted/Rejected/Counter)') + 1
    except ValueError:
        print("Could not find Status column!")
        return

    if mode == 'gmail_only':
        run_gmail_only(sheet, records, headers)
    elif mode == 'refresh_report':
        run_refresh_report()
        return
    else:
        # 'full' or any unrecognized arg defaults to full
        run_full(sheet, records, headers, status_col)

    print("\n" + "="*60)
    print("All done!")
    print("="*60 + "\n")

if __name__ == "__main__":
    main()
