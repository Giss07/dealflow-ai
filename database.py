"""
DealFlow Database — SQLite locally, auto-migrate to Postgres on Railway.
"""

import os
import json
import logging
from datetime import datetime

logger = logging.getLogger(__name__)

# Auto-detect Railway Postgres or fall back to SQLite
DATABASE_URL = os.getenv("DATABASE_URL")


# One engine per process. get_engine() used to build a new engine (and a new
# connection pool) on every call, and the worker calls it every 5 seconds, so
# it leaked connections: on 2026-11-16 the worker held 23 idle Postgres
# connections when its main loop froze.
_ENGINE = None

# libpq has no timeouts by default, so a connection that dies silently (no RST)
# blocks the caller forever. On 2026-11-16 the worker's main loop sat in a
# Postgres call from 13:21 to 22:38 UTC while Postgres showed every session
# idle; the Gmail scanner runs on that loop, so no email was processed. These
# turn a dead connection into an exception within about a minute.
PG_CONNECT_ARGS = {
    "connect_timeout": 10,          # whole connection setup, incl. startup handshake
    "keepalives": 1,
    "keepalives_idle": 30,
    "keepalives_interval": 10,
    "keepalives_count": 3,          # idle connection declared dead after ~60s
    "tcp_user_timeout": 60000,      # unacknowledged data (a sent query) after 60s
}
# Statement timeout in ms; 0 disables it (e.g. for a long one-off migration).
DB_STATEMENT_TIMEOUT_MS = int(os.getenv("DB_STATEMENT_TIMEOUT_MS", "60000"))


def get_engine():
    """Return the process-wide SQLAlchemy engine — Postgres on Railway, SQLite locally."""
    global _ENGINE
    if _ENGINE is not None:
        return _ENGINE

    from sqlalchemy import create_engine

    if DATABASE_URL:
        # Railway Postgres
        url = DATABASE_URL
        if url.startswith("postgres://"):
            url = url.replace("postgres://", "postgresql://", 1)
        if not url.startswith("postgresql"):
            # e.g. a test pointing DATABASE_URL at a SQLite file; the libpq
            # options below would make sqlite3.connect() raise TypeError.
            logger.info(f"Using database: {url.split(':', 1)[0]}")
            _ENGINE = create_engine(url)
            return _ENGINE
        connect_args = dict(PG_CONNECT_ARGS)
        if DB_STATEMENT_TIMEOUT_MS > 0:
            connect_args["options"] = f"-c statement_timeout={DB_STATEMENT_TIMEOUT_MS}"
        logger.info("Using PostgreSQL database")
        _ENGINE = create_engine(url, connect_args=connect_args, pool_pre_ping=True)
    else:
        db_path = os.path.join(os.path.dirname(__file__), "dealflow.db")
        logger.info(f"Using SQLite database: {db_path}")
        _ENGINE = create_engine(f"sqlite:///{db_path}")
    return _ENGINE


def get_session():
    """Get a database session."""
    from sqlalchemy.orm import sessionmaker
    engine = get_engine()
    Session = sessionmaker(bind=engine)
    return Session()


# --- Models ---
from sqlalchemy import Column, Integer, Float, String, Text, DateTime, Boolean, LargeBinary
from sqlalchemy.orm import declarative_base

Base = declarative_base()


class Deal(Base):
    __tablename__ = "deals"

    id = Column(Integer, primary_key=True, autoincrement=True)
    zpid = Column(String(50), unique=True, nullable=True)
    address = Column(String(255))
    city = Column(String(100))
    state = Column(String(10), default="CA")
    zip_code = Column(String(10))
    price = Column(Float)
    bedrooms = Column(Integer)
    bathrooms = Column(Float)
    sqft = Column(Float)
    lot_sqft = Column(Float)
    year_built = Column(Integer)
    description = Column(Text)
    home_type = Column(String(50))
    listing_url = Column(Text)
    latitude = Column(Float)
    longitude = Column(Float)
    days_on_zillow = Column(Integer)
    status = Column(String(50))

    # Analysis results
    score = Column(Integer)
    score_reasoning = Column(Text)
    overall_condition = Column(String(20))
    photo_grades = Column(Text)  # JSON
    arv = Column(Float)
    comp_count = Column(Integer)
    comps = Column(Text)  # JSON
    privy_url = Column(Text)

    # Repair estimates
    repairs_mid = Column(Float)
    repairs_worst = Column(Float)
    repair_breakdown = Column(Text)  # JSON

    # Offer analysis
    max_offer = Column(Float)
    max_offer_worst = Column(Float)
    estimated_profit = Column(Float)
    roi_pct = Column(Float)
    offer_analysis = Column(Text)  # JSON

    # Meta
    has_deal_keywords = Column(Boolean, default=False)
    matched_keywords = Column(Text)  # JSON
    date_found = Column(DateTime, default=datetime.utcnow)
    last_updated = Column(DateTime, default=datetime.utcnow, onupdate=datetime.utcnow)
    alert_sent = Column(Boolean, default=False)

    # Archive & Offer tracking
    is_archived = Column(Boolean, default=False)
    offer_amount = Column(Float)
    offer_date = Column(String(50))
    offer_notes = Column(Text)
    offer_status = Column(String(20))  # Pending, Accepted, Rejected, Countered

    # Comps & ARV justification
    user_comps = Column(Text)  # JSON list of comp addresses
    arv_justification = Column(Text)

    # Hidden (not interested, but not archived)
    is_hidden = Column(Boolean, default=False)

    # Source tracking
    source = Column(String(20), default="zillow")  # zillow or manual


class PreForeclosure(Base):
    __tablename__ = "preforeclosures"

    id = Column(Integer, primary_key=True, autoincrement=True)
    address = Column(String(255))
    city = Column(String(100))
    state = Column(String(10), default="CA")
    zip_code = Column(String(10))
    property_type = Column(String(50), default="SFR")
    source_list = Column(String(50), default="pre-foreclosure")
    estimated_value = Column(Float)
    auction_date = Column(String(50))
    notes = Column(Text)
    mls_status = Column(String(50), default="unknown")
    mls_price = Column(Float)
    ai_notes = Column(Text)
    last_scanned = Column(DateTime)
    is_new = Column(Boolean, default=False)
    is_archived = Column(Boolean, default=False)
    archive_reason = Column(String(30))    # already_sold, no_equity, not_real_lead
    archive_notes = Column(Text)
    archived_at = Column(DateTime)
    linked_deal_id = Column(Integer)  # ID of Deal created from this property
    date_added = Column(DateTime, default=datetime.utcnow)

    # MLS monitoring fields (added for mls-monitoring feature)
    listed_at = Column(DateTime)              # Set when Monitoring → On Market
    previous_mls_status = Column(String(50))  # Previous status for transition detection
    zillow_url = Column(Text)                 # Manual Zillow URL override / auto-populated from scan
    scan_error_count = Column(Integer, default=0)
    last_scan_error = Column(Text)            # Last error message (why scan failed)

    # Foreclosure data (from OpenWeb Ninja / Zillow)
    foreclosing_bank = Column(Text)
    foreclosure_default_description = Column(Text)
    foreclosure_default_filing_date = Column(DateTime)
    foreclosure_auction_filing_date = Column(DateTime)
    foreclosure_auction_city = Column(Text)
    foreclosure_auction_location = Column(Text)
    foreclosure_auction_time = Column(DateTime)
    foreclosure_unpaid_balance = Column(Float)
    foreclosure_past_due_balance = Column(Float)
    foreclosure_loan_amount = Column(Float)
    foreclosure_loan_originator = Column(Text)
    foreclosure_loan_date = Column(DateTime)
    foreclosure_judicial_type = Column(Text)

    # Foreclosure stage tracking
    foreclosure_stage = Column(String(20), default="NOD")  # NOD, Auction, Sold, REO
    foreclosure_stage_manual_override = Column(Boolean, default=False)
    notification_priority = Column(String(20), default="auto")  # auto, watch, mute

    # Address verification
    unit_verified = Column(Boolean, default=True)  # False when API returned a unit we didn't query for

    # Property/listing data (from OpenWeb Ninja / Zillow)
    last_sold_price = Column(Float)
    year_built = Column(Integer)
    listing_type_dimension = Column(Text)
    price_change = Column(Float)
    price_change_date = Column(DateTime)
    days_on_zillow = Column(Integer)


def preforeclosure_to_dict(pf):
    return {
        "id": pf.id,
        "address": pf.address,
        "city": pf.city,
        "state": pf.state,
        "zip_code": pf.zip_code,
        "property_type": pf.property_type,
        "source_list": pf.source_list,
        "estimated_value": pf.estimated_value,
        "auction_date": pf.auction_date,
        "notes": pf.notes,
        "mls_status": pf.mls_status,
        "mls_price": pf.mls_price,
        "ai_notes": pf.ai_notes,
        "last_scanned": pf.last_scanned.isoformat() + "Z" if pf.last_scanned else None,
        "is_new": pf.is_new or False,
        "is_archived": pf.is_archived or False,
        "archive_reason": pf.archive_reason,
        "archive_notes": pf.archive_notes,
        "archived_at": pf.archived_at.isoformat() + "Z" if pf.archived_at else None,
        "linked_deal_id": pf.linked_deal_id,
        "date_added": pf.date_added.isoformat() + "Z" if pf.date_added else None,
        "listed_at": pf.listed_at.isoformat() + "Z" if pf.listed_at else None,
        "previous_mls_status": pf.previous_mls_status,
        "zillow_url": pf.zillow_url,
        "unit_verified": pf.unit_verified if pf.unit_verified is not None else True,
        "scan_error_count": pf.scan_error_count or 0,
        "last_scan_error": pf.last_scan_error,
        # Foreclosure stage
        "foreclosure_stage": pf.foreclosure_stage or "NOD",
        "foreclosure_stage_manual_override": pf.foreclosure_stage_manual_override or False,
        "notification_priority": pf.notification_priority or "auto",
        # Foreclosure data
        "foreclosing_bank": pf.foreclosing_bank,
        "foreclosure_default_description": pf.foreclosure_default_description,
        "foreclosure_default_filing_date": pf.foreclosure_default_filing_date.isoformat() if pf.foreclosure_default_filing_date else None,
        "foreclosure_auction_filing_date": pf.foreclosure_auction_filing_date.isoformat() if pf.foreclosure_auction_filing_date else None,
        "foreclosure_auction_city": pf.foreclosure_auction_city,
        "foreclosure_auction_location": pf.foreclosure_auction_location,
        "foreclosure_auction_time": pf.foreclosure_auction_time.isoformat() if pf.foreclosure_auction_time else None,
        "foreclosure_unpaid_balance": pf.foreclosure_unpaid_balance,
        "foreclosure_past_due_balance": pf.foreclosure_past_due_balance,
        "foreclosure_loan_amount": pf.foreclosure_loan_amount,
        "foreclosure_loan_originator": pf.foreclosure_loan_originator,
        "foreclosure_loan_date": pf.foreclosure_loan_date.isoformat() if pf.foreclosure_loan_date else None,
        "foreclosure_judicial_type": pf.foreclosure_judicial_type,
        # Property/listing data
        "last_sold_price": pf.last_sold_price,
        "year_built": pf.year_built,
        "listing_type_dimension": pf.listing_type_dimension,
        "price_change": pf.price_change,
        "price_change_date": pf.price_change_date.isoformat() if pf.price_change_date else None,
        "days_on_zillow": pf.days_on_zillow,
    }


class ScanJob(Base):
    __tablename__ = "scan_jobs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    status = Column(String(20), default="pending")  # pending, running, completed, failed
    property_ids = Column(Text)       # JSON array of IDs
    total = Column(Integer, default=0)
    scanned = Column(Integer, default=0)
    new_on_market = Column(Integer, default=0)
    errors = Column(Integer, default=0)
    actual_cost = Column(Float, default=0)
    result = Column(Text)             # Final summary JSON
    error_message = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)
    started_at = Column(DateTime)
    completed_at = Column(DateTime)
    expires_at = Column(DateTime)     # Max runtime (created + 2hr)


class DistressedSearch(Base):
    """One Distressed Deals page search (search_distressed over 1+ ZIPs).

    A search takes minutes, longer than the web request timeout, so the page
    starts it in a background thread and polls this row. Read-only: it stores
    listings and comps, never offers.
    """
    __tablename__ = "distressed_searches"

    id = Column(Integer, primary_key=True, autoincrement=True)
    zips = Column(String(200))               # "92703,92704"
    status = Column(String(20), default="running")   # running, completed, failed
    zips_done = Column(Integer, default=0)
    result = Column(Text)                    # JSON: {zip: search_distressed output}
    error_message = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)
    completed_at = Column(DateTime)


class AddressAnalysis(Base):
    """One Analyze Address run: any address (listed or off-market) through the
    Distressed Deals comps / ARV / rehab / MAO. result holds the listing in the
    same shape search_distressed returns, so the same card renders it."""
    __tablename__ = "address_analyses"

    id = Column(Integer, primary_key=True, autoincrement=True)
    query = Column(String(500))            # what the owner typed or pasted
    asking_price = Column(Float)           # optional: a wholesaler's price
    status = Column(String(20))            # running / completed / failed
    zip_code = Column(String(10))
    result = Column(Text)                  # JSON listing (with "analysis")
    error_message = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)
    completed_at = Column(DateTime)


class FollowupReminder(Base):
    """One email from the daily agent follow-up (agent_followup.py): a reminder
    to the agent (kind 'agent') or a pending / sold alert to the owner
    ('status_pending' / 'status_sold'). Failed sends are kept with success
    False and retried the next day."""
    __tablename__ = "followup_reminders"

    id = Column(Integer, primary_key=True, autoincrement=True)
    address_key = Column(String(255), index=True)     # tracker_sheet.address_key street|zip
    address = Column(String(255))
    sheet_row = Column(Integer)
    kind = Column(String(30))
    sent_to = Column(String(500))
    subject = Column(String(500))
    body = Column(Text)
    success = Column(Boolean)
    error = Column(Text)
    list_price = Column(Float)
    days_on_market = Column(Integer)
    sent_date = Column(String(30))                    # the row's Sent Date, as typed
    offer = Column(String(50))                        # the row's offer (column E), as typed
    created_at = Column(DateTime, default=datetime.utcnow)


class DirectOffer(Base):
    """An offer the owner emails to a listing agent herself (Email Agent on a
    Distressed Deals / Analyze Address card) — never through the agent's
    tracker. direct_offers.py creates the Gmail draft, notices when it is sent,
    follows up in the same thread and records everything in the owner's
    "My Direct Offers" sheet.

    status: draft → sent → done / replied / stopped (pending_sold / by_owner)
            / draft_deleted
    """
    __tablename__ = "direct_offers"

    id = Column(Integer, primary_key=True, autoincrement=True)
    address_key = Column(String(255), index=True)     # tracker_sheet.address_key street|zip
    address = Column(String(255))
    zip_code = Column(String(10))
    zillow_url = Column(String(500))
    offer = Column(Float)
    arv = Column(Float)
    rehab = Column(Float)
    agent_name = Column(String(200))
    agent_email = Column(String(200))
    agent_phone = Column(String(50))
    agent_brokerage = Column(String(200))
    subject = Column(String(500))
    body = Column(Text)
    attached_pof = Column(Boolean, default=False)
    gmail_draft_id = Column(String(100))
    gmail_thread_id = Column(String(100))
    status = Column(String(30), default="draft")
    stop_reason = Column(String(200))
    sent_at = Column(DateTime)                         # UTC, when the owner pressed Send in Gmail
    followups_sent = Column(Integer, default=0)
    last_followup_at = Column(DateTime)
    replied_at = Column(DateTime)
    listing_checked_at = Column(DateTime)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow)


class Wholesaler(Base):
    """Someone who sends the owner deals (Wholesaler Deals page)."""
    __tablename__ = "wholesalers"

    id = Column(Integer, primary_key=True, autoincrement=True)
    name = Column(String(200))
    company = Column(String(200))
    phone = Column(String(50))
    email = Column(String(200))
    created_at = Column(DateTime, default=datetime.utcnow)


class WholesalerDeal(Base):
    """A deal another wholesaler sent the owner, run through Analyze Address
    (analysis_id) and compared with their numbers. Never part of the agent's
    offer tracker; mirrored to the owner's own "Wholesaler Deals" sheet.

    status: New / Analyzing / Offer made / Under contract / Passed / Closed
    tag (from the analysis): GOOD DEAL / NEGOTIATE / PASS / CAN'T PRICE
    """
    __tablename__ = "wholesaler_deals"

    id = Column(Integer, primary_key=True, autoincrement=True)
    wholesaler_id = Column(Integer, index=True)
    received_date = Column(String(20))                 # as entered (YYYY-MM-DD)
    source = Column(String(50))
    address = Column(String(500))
    asking = Column(Float)
    their_arv = Column(Float)
    their_rehab = Column(Float)
    deadline = Column(String(30))
    photos_url = Column(String(1000))
    notes = Column(Text)
    status = Column(String(30), default="New")
    analysis_id = Column(Integer)
    my_arv = Column(Float)
    my_rehab = Column(Float)
    my_mao = Column(Float)
    tag = Column(String(20))
    result = Column(Text)                              # JSON: comps, ARV calculation, Zillow link
    # The owner's own work on the card (JSON): {"mode": "auto" | "manual", "arv", "rehab",
    # "fee", "comps": [{address, sold_price, sold_date, sqft, url}]} — arv / rehab / fee
    # None = use the analysis (fee: $0). Added 2026-12-15; _add_missing_columns adds it.
    work = Column(Text)
    created_at = Column(DateTime, default=datetime.utcnow)
    updated_at = Column(DateTime, default=datetime.utcnow)


class PropertyComps(Base):
    """The owner's own comps for a property ("+ Add my own comp" in the comp
    picker), kept by address (tracker_sheet.address_key street|zip) so they
    follow the property into later searches and Analyze Address."""
    __tablename__ = "property_comps"

    id = Column(Integer, primary_key=True, autoincrement=True)
    address_key = Column(String(255), unique=True, index=True)
    address = Column(String(255))
    comps = Column(Text)                               # JSON list
    updated_at = Column(DateTime, default=datetime.utcnow)


class AppSetting(Base):
    """Owner settings (key → text), e.g. direct_name, direct_phone."""
    __tablename__ = "app_settings"

    key = Column(String(100), primary_key=True)
    value = Column(Text)
    updated_at = Column(DateTime, default=datetime.utcnow)


class StoredFile(Base):
    """A file the owner uploaded once, e.g. the proof of funds PDF (name 'pof')."""
    __tablename__ = "stored_files"

    name = Column(String(100), primary_key=True)
    filename = Column(String(255))
    content_type = Column(String(100))
    data = Column(LargeBinary)
    uploaded_at = Column(DateTime, default=datetime.utcnow)


class PropertyDecision(Base):
    """The owner's decision on a Distressed Deals property, kept across searches.

    One row per property (address_key = normalized street + ZIP, as
    tracker_sheet.address_key builds it). decision:
      passed — hidden from the main list; comes back when the list price drops
               below list_price (the price when it was passed)
      sent   — added to the tracker from the page
      active — the owner pressed Undo: show it in the main list even if the
               tracker sheet already has it
    """
    __tablename__ = "property_decisions"

    id = Column(Integer, primary_key=True, autoincrement=True)
    address_key = Column(String(255), unique=True, index=True)
    address = Column(String(255))
    decision = Column(String(20))
    reason = Column(String(100))
    list_price = Column(Float)
    tracker_row = Column(Integer)
    decided_at = Column(DateTime, default=datetime.utcnow)


def scan_job_to_dict(job):
    return {
        "id": job.id,
        "status": job.status,
        "total": job.total or 0,
        "scanned": job.scanned or 0,
        "new_on_market": job.new_on_market or 0,
        "errors": job.errors or 0,
        "actual_cost": job.actual_cost or 0,
        "result": json.loads(job.result) if job.result else None,
        "error_message": job.error_message,
        "created_at": job.created_at.isoformat() if job.created_at else None,
        "started_at": job.started_at.isoformat() if job.started_at else None,
        "completed_at": job.completed_at.isoformat() if job.completed_at else None,
    }


class SentNotification(Base):
    __tablename__ = "sent_notifications"

    id = Column(Integer, primary_key=True, autoincrement=True)
    property_id = Column(Integer)  # References preforeclosures.id
    notification_type = Column(String(50))  # new_auction_scheduled, auction_warning_7d, etc.
    sent_at = Column(DateTime, default=datetime.utcnow)
    email_subject = Column(Text)
    email_status = Column(String(20))  # sent, failed, retry
    error_message = Column(Text)


def sent_notification_to_dict(n):
    return {
        "id": n.id,
        "property_id": n.property_id,
        "notification_type": n.notification_type,
        "sent_at": n.sent_at.isoformat() if n.sent_at else None,
        "email_subject": n.email_subject,
        "email_status": n.email_status,
        "error_message": n.error_message,
    }


class PipelineRun(Base):
    __tablename__ = "pipeline_runs"

    id = Column(Integer, primary_key=True, autoincrement=True)
    started_at = Column(DateTime, default=datetime.utcnow)
    finished_at = Column(DateTime)
    listings_scraped = Column(Integer, default=0)
    listings_filtered = Column(Integer, default=0)
    listings_scored = Column(Integer, default=0)
    alerts_sent = Column(Integer, default=0)
    status = Column(String(20), default="running")
    error = Column(Text)


class ProcessedEmail(Base):
    """Ledger of inbox messages the Gmail scanner has already handled.

    The scanner searches a rolling date window (read + unread) instead of the
    old UNSEEN-only gate, so it needs an explicit dedup key to avoid re-alerting
    the same email on every run. We key on the RFC822 Message-ID header (or a
    synthetic hash when a message lacks one).
    """
    __tablename__ = "processed_emails"

    id = Column(Integer, primary_key=True, autoincrement=True)
    message_id = Column(String(512), unique=True, index=True)
    subject = Column(Text)
    processed_at = Column(DateTime, default=datetime.utcnow, index=True)


class NewBuild(Base):
    """A new-construction listing found by the Builder Zones scan.

    One row per builder listing seen in a target zip. Deduped on zpid
    (address+zip fallback for the rare listing with no zpid) — a build that
    stays on the market for months keeps its original date_found and has
    last_seen/price refreshed instead of being inserted again.
    """
    __tablename__ = "new_builds"

    id = Column(Integer, primary_key=True, autoincrement=True)
    zpid = Column(String(50), unique=True, index=True, nullable=True)
    address = Column(String(255))
    city = Column(String(100))
    state = Column(String(10), default="CA")
    zip_code = Column(String(10), index=True)
    latitude = Column(Float)
    longitude = Column(Float)
    builder_name = Column(String(255))
    price = Column(Float)
    home_type = Column(String(50))
    listing_url = Column(Text)
    source = Column(String(50), default="openweb_ninja")
    date_found = Column(DateTime, default=datetime.utcnow)
    last_seen = Column(DateTime, default=datetime.utcnow)


def new_build_to_dict(nb):
    return {
        "id": nb.id,
        "zpid": nb.zpid,
        "address": nb.address,
        "city": nb.city,
        "state": nb.state,
        "zip_code": nb.zip_code,
        "latitude": nb.latitude,
        "longitude": nb.longitude,
        "builder_name": nb.builder_name,
        "price": nb.price,
        "home_type": nb.home_type,
        "listing_url": nb.listing_url,
        "source": nb.source,
        "date_found": nb.date_found.isoformat() + "Z" if nb.date_found else None,
        "last_seen": nb.last_seen.isoformat() + "Z" if nb.last_seen else None,
    }


class BuilderZoneMatch(Base):
    """A regular for-sale listing sitting within the alert radius of a new build.

    listing_key is the dedupe identity of the resale listing ("zpid:123" or
    "addr:<normalized>|<zip>"); together with new_build_id it keeps the daily
    job from re-emailing the same pairing every morning. alert_sent flips only
    after Resend accepts the message.
    """
    __tablename__ = "builder_zone_matches"

    id = Column(Integer, primary_key=True, autoincrement=True)
    listing_key = Column(String(300), index=True)
    listing_zpid = Column(String(50), index=True)
    listing_address = Column(String(255))
    city = Column(String(100))
    state = Column(String(10), default="CA")
    zip_code = Column(String(10), index=True)
    listing_price = Column(Float)
    latitude = Column(Float)
    longitude = Column(Float)
    home_type = Column(String(50))
    listing_url = Column(Text)
    days_on_zillow = Column(Integer)

    new_build_id = Column(Integer, index=True)   # references new_builds.id
    builder_name = Column(String(255))
    new_build_address = Column(String(255))
    distance_miles = Column(Float)

    alert_sent = Column(Boolean, default=False)
    alert_sent_at = Column(DateTime)
    date_found = Column(DateTime, default=datetime.utcnow)
    last_seen = Column(DateTime, default=datetime.utcnow)


def builder_zone_match_to_dict(m):
    return {
        "id": m.id,
        "listing_zpid": m.listing_zpid,
        "listing_address": m.listing_address,
        "city": m.city,
        "state": m.state,
        "zip_code": m.zip_code,
        "listing_price": m.listing_price,
        "latitude": m.latitude,
        "longitude": m.longitude,
        "home_type": m.home_type,
        "listing_url": m.listing_url,
        "days_on_zillow": m.days_on_zillow,
        "new_build_id": m.new_build_id,
        "builder_name": m.builder_name,
        "new_build_address": m.new_build_address,
        "distance_miles": m.distance_miles,
        "alert_sent": m.alert_sent or False,
        "alert_sent_at": m.alert_sent_at.isoformat() + "Z" if m.alert_sent_at else None,
        "date_found": m.date_found.isoformat() + "Z" if m.date_found else None,
    }


_DB_INITIALIZED = False


def init_db():
    """Create all tables (once per process — the worker calls this every 5s)."""
    global _DB_INITIALIZED
    if _DB_INITIALIZED:
        return
    engine = get_engine()
    Base.metadata.create_all(engine)
    _add_missing_columns(engine)
    _DB_INITIALIZED = True
    logger.info("Database initialized")


# Columns added to existing tables after they were first created (create_all
# only creates missing tables). (table, column, SQL type)
ADDED_COLUMNS = [("wholesaler_deals", "work", "TEXT")]


def _add_missing_columns(engine):
    from sqlalchemy import inspect, text
    insp = inspect(engine)
    for table, column, sql_type in ADDED_COLUMNS:
        if not insp.has_table(table):
            continue
        if column in {c["name"] for c in insp.get_columns(table)}:
            continue
        with engine.begin() as conn:
            conn.execute(text(f"ALTER TABLE {table} ADD COLUMN {column} {sql_type}"))
        logger.info(f"Added column {table}.{column}")


def _ensure_processed_emails_table():
    """Idempotently create just the processed_emails table.

    The gmail_only subprocess does not call init_db(), so the ledger creates
    itself on first use rather than depending on another service's startup."""
    try:
        ProcessedEmail.__table__.create(bind=get_engine(), checkfirst=True)
    except Exception as e:
        logger.warning(f"Could not ensure processed_emails table: {e}")


def load_processed_message_ids(since_days=7):
    """Return the set of Message-IDs processed within the last `since_days`.

    Fail-open: returns an empty set on any DB error so a database hiccup never
    stops the scanner from running (worst case is a duplicate alert, never a
    missed one)."""
    from datetime import timedelta
    _ensure_processed_emails_table()
    session = get_session()
    try:
        cutoff = datetime.utcnow() - timedelta(days=since_days)
        rows = (
            session.query(ProcessedEmail.message_id)
            .filter(ProcessedEmail.processed_at >= cutoff)
            .all()
        )
        return {r[0] for r in rows if r[0]}
    except Exception as e:
        logger.warning(f"load_processed_message_ids failed (fail-open): {e}")
        return set()
    finally:
        session.close()


def mark_email_processed(message_id, subject=None):
    """Record a Message-ID as processed. Idempotent and fail-open."""
    if not message_id:
        return
    session = get_session()
    try:
        exists = (
            session.query(ProcessedEmail.id)
            .filter_by(message_id=message_id)
            .first()
        )
        if exists:
            return
        session.add(ProcessedEmail(message_id=message_id, subject=(subject or "")[:2000]))
        session.commit()
    except Exception as e:
        # A concurrent run may have inserted the same id (unique constraint) —
        # that is fine; log and move on either way.
        session.rollback()
        logger.warning(f"mark_email_processed failed for {message_id!r}: {e}")
    finally:
        session.close()


def save_deal(listing, session=None):
    """Save or update a deal in the database."""
    close_session = False
    if session is None:
        session = get_session()
        close_session = True

    try:
        # Check if deal exists by zpid or address
        existing = None
        if listing.get("zpid"):
            existing = session.query(Deal).filter_by(zpid=listing["zpid"]).first()
        if not existing and listing.get("address"):
            existing = session.query(Deal).filter_by(
                address=listing["address"],
                zip_code=listing.get("zip_code")
            ).first()

        is_update = existing is not None
        if existing:
            deal = existing
        else:
            deal = Deal()
            session.add(deal)

        # On update from scraper: only update volatile fields, preserve user data
        if is_update and listing.get("_scraper_update"):
            deal.price = listing.get("price") or deal.price
            deal.days_on_zillow = listing.get("days_on_zillow") if listing.get("days_on_zillow") is not None else deal.days_on_zillow
            deal.status = listing.get("status") or deal.status
            deal.last_updated = datetime.utcnow()
        else:
            # Full update — map all listing fields
            deal.zpid = listing.get("zpid")
            deal.address = listing.get("address")
            deal.city = listing.get("city")
            deal.state = listing.get("state", "CA")
            deal.zip_code = listing.get("zip_code")
            deal.price = listing.get("price")
            deal.bedrooms = listing.get("bedrooms")
            deal.bathrooms = listing.get("bathrooms")
            deal.sqft = listing.get("sqft")
            deal.lot_sqft = listing.get("lot_sqft")
            deal.year_built = listing.get("year_built")
            deal.description = listing.get("description")
            deal.home_type = listing.get("home_type")
            deal.listing_url = listing.get("listing_url")
            deal.latitude = listing.get("latitude")
            deal.longitude = listing.get("longitude")
            deal.days_on_zillow = listing.get("days_on_zillow")
            deal.status = listing.get("status")

            deal.score = listing.get("score")
            deal.score_reasoning = listing.get("score_reasoning")
            deal.overall_condition = listing.get("overall_condition")
            deal.photo_grades = json.dumps(listing.get("photo_grades")) if listing.get("photo_grades") else None
            deal.arv = listing.get("arv")
            deal.comp_count = listing.get("comp_count")
            deal.comps = json.dumps(listing.get("comps")) if listing.get("comps") else None
            deal.privy_url = listing.get("privy_url")

            repair_est = listing.get("repair_estimate", {})
            deal.repairs_mid = repair_est.get("total_mid")
            deal.repairs_worst = repair_est.get("total_worst")
            deal.repair_breakdown = json.dumps(repair_est.get("breakdown")) if repair_est.get("breakdown") else None

            offer = listing.get("offer_analysis", {})
            deal.max_offer = offer.get("max_offer")
            deal.max_offer_worst = offer.get("max_offer_worst")
            deal.estimated_profit = offer.get("estimated_profit")
            deal.roi_pct = offer.get("roi_pct")
            deal.offer_analysis = json.dumps(offer) if offer else None

            deal.has_deal_keywords = listing.get("has_deal_keywords", False)
            deal.matched_keywords = json.dumps(listing.get("matched_keywords")) if listing.get("matched_keywords") else None
            deal.last_updated = datetime.utcnow()

        session.commit()
        return deal

    except Exception as e:
        session.rollback()
        logger.error(f"Failed to save deal: {e}")
        raise
    finally:
        if close_session:
            session.close()


def save_deals(listings):
    """Save all deals to database."""
    session = get_session()
    saved = 0
    try:
        for listing in listings:
            try:
                save_deal(listing, session)
                saved += 1
            except Exception as e:
                logger.warning(f"Failed to save {listing.get('address')}: {e}")
        logger.info(f"Saved {saved}/{len(listings)} deals to database")
    finally:
        session.close()
    return saved


def get_all_deals(session=None):
    """Get all deals from database."""
    close_session = False
    if session is None:
        session = get_session()
        close_session = True
    try:
        deals = session.query(Deal).order_by(Deal.score.desc().nullslast()).all()
        return deals
    finally:
        if close_session:
            session.close()


def deal_to_dict(deal):
    """Convert a Deal ORM object to a dictionary."""
    return {
        "id": deal.id,
        "zpid": deal.zpid,
        "address": deal.address,
        "city": deal.city,
        "state": deal.state,
        "zip_code": deal.zip_code,
        "price": deal.price,
        "bedrooms": deal.bedrooms,
        "bathrooms": deal.bathrooms,
        "sqft": deal.sqft,
        "lot_sqft": deal.lot_sqft,
        "year_built": deal.year_built,
        "description": deal.description,
        "home_type": deal.home_type,
        "listing_url": deal.listing_url,
        "latitude": deal.latitude,
        "longitude": deal.longitude,
        "days_on_zillow": deal.days_on_zillow,
        "status": deal.status,
        "score": deal.score,
        "score_reasoning": deal.score_reasoning,
        "overall_condition": deal.overall_condition,
        "photo_grades": json.loads(deal.photo_grades) if deal.photo_grades else {},
        "arv": deal.arv,
        "comp_count": deal.comp_count,
        "comps": json.loads(deal.comps) if deal.comps else [],
        "privy_url": deal.privy_url,
        "repairs_mid": deal.repairs_mid,
        "repairs_worst": deal.repairs_worst,
        "repair_breakdown": json.loads(deal.repair_breakdown) if deal.repair_breakdown else {},
        "max_offer": deal.max_offer,
        "max_offer_worst": deal.max_offer_worst,
        "estimated_profit": deal.estimated_profit,
        "roi_pct": deal.roi_pct,
        "offer_analysis": json.loads(deal.offer_analysis) if deal.offer_analysis else {},
        "has_deal_keywords": deal.has_deal_keywords,
        "matched_keywords": json.loads(deal.matched_keywords) if deal.matched_keywords else [],
        "date_found": deal.date_found.isoformat() if deal.date_found else None,
        "last_updated": deal.last_updated.isoformat() if deal.last_updated else None,
        "alert_sent": deal.alert_sent,
        "is_archived": deal.is_archived or False,
        "offer_amount": deal.offer_amount,
        "offer_date": deal.offer_date,
        "offer_notes": deal.offer_notes,
        "offer_status": deal.offer_status,
        "user_comps": json.loads(deal.user_comps) if deal.user_comps else [],
        "arv_justification": deal.arv_justification,
        "is_hidden": deal.is_hidden or False,
        "source": deal.source or "zillow",
    }


def log_pipeline_run(started_at, finished_at, scraped, filtered, scored, alerts, status, error=None):
    """Log a pipeline run."""
    session = get_session()
    try:
        run = PipelineRun(
            started_at=started_at,
            finished_at=finished_at,
            listings_scraped=scraped,
            listings_filtered=filtered,
            listings_scored=scored,
            alerts_sent=alerts,
            status=status,
            error=error,
        )
        session.add(run)
        session.commit()
    except Exception as e:
        session.rollback()
        logger.error(f"Failed to log pipeline run: {e}")
    finally:
        session.close()


if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    init_db()
    print("Database initialized successfully")
