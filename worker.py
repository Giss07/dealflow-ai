"""
DealFlow Worker — Runs on Railway 24/7.
- 8AM PT: Full run (Gmail + Zillow + Alerts) — daily, DST-aware
- 6AM-6PM PT hourly: Gmail-only (counter offer checks) — 13 runs/day
- Pre-foreclosure MLS scan: manual only by default (MLS_AUTO_SCAN_ENABLED=true to schedule)
"""

import sys
import os

# Force unbuffered output so Railway sees logs immediately
sys.stdout.reconfigure(line_buffering=True) if hasattr(sys.stdout, 'reconfigure') else None
os.environ['PYTHONUNBUFFERED'] = '1'

print("Worker script starting...", flush=True)

from dotenv import load_dotenv
load_dotenv()

import json
import time
import signal
import subprocess
import threading
import logging
import functools
import faulthandler
import schedule
import pytz
from datetime import datetime

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
    stream=sys.stdout,
)
logger = logging.getLogger(__name__)

PST = pytz.timezone("America/Los_Angeles")

# ── Main-loop watchdog ────────────────────────────────────────────────
# Every scheduled job (Gmail scanner included) runs on the main loop, so one
# call that never returns stops all of them while the container still reports
# RUNNING. On 2026-11-16 the loop sat in a Postgres call from 13:21 to 22:38 UTC
# and ten HUD counter notices went unprocessed. The loop now beats a heartbeat;
# if it goes quiet for longer than the allowed budget, the watchdog logs every
# thread's stack and exits the process so Railway restarts it.
WATCHDOG_STALL_SECONDS = int(os.getenv("WATCHDOG_STALL_SECONDS", "2400"))  # > run_full's 1800s budget
WATCHDOG_CHECK_SECONDS = 60
_heartbeat = time.monotonic()
_long_job_budgets = []          # extra allowance while a known-long job runs
_long_job_lock = threading.Lock()


def _beat():
    global _heartbeat
    _heartbeat = time.monotonic()


def _long_job(budget_seconds):
    """Mark a job that may legitimately hold the main loop longer than
    WATCHDOG_STALL_SECONDS (a pre-foreclosure scan can run for up to 2 hours)."""
    def wrap(fn):
        @functools.wraps(fn)
        def inner(*args, **kwargs):
            with _long_job_lock:
                _long_job_budgets.append(budget_seconds)
            try:
                return fn(*args, **kwargs)
            finally:
                with _long_job_lock:
                    _long_job_budgets.remove(budget_seconds)
        return inner
    return wrap


def _watchdog_overdue(now, heartbeat, budgets, base=WATCHDOG_STALL_SECONDS):
    """Seconds past the allowed stall, or 0 if the loop is within budget."""
    allowed = max([base] + list(budgets))
    return max(0.0, (now - heartbeat) - allowed)


def _watchdog():
    while True:
        time.sleep(WATCHDOG_CHECK_SECONDS)
        with _long_job_lock:
            budgets = list(_long_job_budgets)
        if _watchdog_overdue(time.monotonic(), _heartbeat, budgets) > 0:
            stalled = time.monotonic() - _heartbeat
            logger.critical(f"[WATCHDOG] main loop has not cycled in {stalled:.0f}s "
                            f"(allowed {max([WATCHDOG_STALL_SECONDS] + budgets)}s) — "
                            f"dumping all thread stacks and exiting so Railway restarts the worker")
            sys.stdout.flush()
            faulthandler.dump_traceback(file=sys.stderr, all_threads=True)
            sys.stderr.flush()
            os._exit(1)

# Add current dir to path so imports work
sys.path.insert(0, os.path.dirname(__file__))

# ── API cost constants ────────────────────────────────────────────────
# OpenWeb Ninja Real-Time Zillow Data API:
#   $0.0025 per call, direct address lookup, 1-2s response time
#   Pro tier: 10,000 requests/month
COST_OPENWEB_NINJA = 0.0025

# ── Gmail scanner subprocess budget ──────────────────────────────────
# Was a hardcoded 300s. On 2026-10-01 the scanner crossed that ceiling and
# every run from 10:00 AM on was killed mid-window, so 8 HUD counter notices
# sat unprocessed for hours while the logs showed only "timed out". The
# scanner's own triage pass is the real fix; this is headroom so a slow run
# (big window, Sheets 429 backoff) finishes instead of dying.
GMAIL_SUBPROCESS_TIMEOUT = int(os.getenv("GMAIL_SUBPROCESS_TIMEOUT", "600"))


# Sentinels written to subprocess stderr by dealflow_updater.send_email /
# email_sender.send_via_resend. The subprocess can exit 0 (send_email catches
# exceptions and returns False without raising), so without explicit scanning
# these lines would be silently discarded — which is exactly what hid the
# 3 silent ENETUNREACH failures on 2026-06-24/25/26.
_ALERT_FAILURE_SENTINELS = (
    "[RESEND_ALERT_FAILED]",
    "[AUDIT_LOG_FAILED]",
    # legacy SMTP sentinels — kept for the transition deploy in case any
    # in-flight subprocess still emits them; safe to delete in a later cleanup
    "[GMAIL_ALERT_FAILED]",
    "[FALLBACK_ALERT_FAILED]",
    "[FALLBACK_ALERT_SENT]",
    "[FALLBACK_ALERT_SKIPPED]",
)


def _surface_stderr_sentinels(stderr_text):
    """Log alert-failure sentinels at ERROR level even on exit-0 subprocess.

    Reads each line of the subprocess's stderr and re-emits any line containing
    a known failure sentinel via logger.error, so Railway log filters catch
    delivery failures in real time without needing to query SentNotification.
    """
    if not stderr_text:
        return
    for line in stderr_text.splitlines():
        if any(s in line for s in _ALERT_FAILURE_SENTINELS):
            logger.error(line.strip())


def run_full():
    """Run dealflow_updater in full mode — daily at 8 AM Pacific (DST-aware).

    Registered to fire at both 15:00 UTC (= 8 AM PDT) and 16:00 UTC (= 8 AM PST).
    This gate ensures only the registration matching local 8 AM Pacific proceeds,
    so exactly one full run happens per day regardless of DST.
    """
    now_pst = datetime.now(PST)
    if now_pst.hour != 8:
        return
    logger.info(f"=== FULL RUN started at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} ===")
    try:
        import subprocess
        result = subprocess.run(
            [sys.executable, os.path.join(os.path.dirname(__file__), 'dealflow_updater.py'), 'full'],
            timeout=1800, capture_output=True, text=True
        )
        if result.returncode != 0:
            logger.error(f"Full run exited {result.returncode}: {result.stderr[:500]}")
        else:
            logger.info("Full run completed successfully")
        # Always surface alert-failure sentinels from subprocess stderr —
        # exit-0 does NOT mean alerts delivered (send_email catches and returns False).
        _surface_stderr_sentinels(result.stderr)
    except subprocess.TimeoutExpired:
        logger.error("Full run timed out after 30 minutes")
    except Exception as e:
        logger.error(f"Full run failed: {e}")


def _log_subprocess_failure(label, result):
    """Log the FULL stderr/stdout tail of a failed subprocess.

    The old code logged `result.stderr[:500]`, and the child's stderr leads with
    warning spam (urllib3 NotOpenSSLWarning, google FutureWarning, …), so the
    first 500 chars were consumed before the real traceback — which is why prior
    aborts showed only 'Traceback (most recent call last):'. Here we drop the
    known warning lines and log the whole remaining traceback, and name the
    signal when the child was killed rather than exiting cleanly."""
    rc = result.returncode
    if rc < 0:
        logger.error(f"{label} killed by signal {-rc}")
    else:
        logger.error(f"{label} exited {rc}")
    if result.stderr:
        noise = ('NotOpenSSLWarning', 'FutureWarning', 'warnings.warn',
                 'urllib3 v2 only supports', 'past its end of life')
        real = [ln for ln in result.stderr.splitlines()
                if ln.strip() and not any(n in ln for n in noise)]
        if real:
            logger.error(f"{label} stderr:\n" + "\n".join(real))
    if result.stdout:
        logger.error(f"{label} stdout tail:\n" + result.stdout.strip()[-1200:])


def _run_gmail_subprocess():
    """One gmail_only attempt. Returns (ok, retryable).

    `retryable` is True on an abnormal exit (non-zero / signal death) that is
    worth another attempt. Retrying is safe because the Gmail scanner now
    dedupes against a persistent Message-ID ledger, so a re-run cannot re-alert
    an email a prior (aborted) attempt already recorded."""
    started = time.time()
    try:
        result = subprocess.run(
            [sys.executable, '-u', os.path.join(os.path.dirname(__file__), 'dealflow_updater.py'), 'gmail_only'],
            timeout=GMAIL_SUBPROCESS_TIMEOUT, capture_output=True, text=True,
            env={**os.environ, 'PYTHONUNBUFFERED': '1'},
        )
    except subprocess.TimeoutExpired as e:
        # Log what the child managed to say before it was killed. Without this
        # the only evidence of the 2026-10-01 stall was the word "timed out",
        # which said nothing about which inbox or which message it died on.
        elapsed = time.time() - started
        logger.error(f"Gmail check exceeded {GMAIL_SUBPROCESS_TIMEOUT}s budget (ran {elapsed:.0f}s) — killed")
        partial = e.stdout.decode('utf-8', 'ignore') if isinstance(e.stdout, bytes) else (e.stdout or '')
        if partial:
            logger.error("Gmail check partial stdout tail:\n" + partial.strip()[-1500:])
        raise
    # Always surface alert-failure sentinels from subprocess stderr —
    # exit-0 does NOT mean alerts delivered (send_email catches and returns False).
    _surface_stderr_sentinels(result.stderr)
    elapsed = time.time() - started
    if result.returncode == 0:
        # Duration is logged on every run: the 2026-10-01 failure was preceded by
        # a 290s success, which would have been an obvious warning sign.
        level = logger.warning if elapsed > GMAIL_SUBPROCESS_TIMEOUT * 0.6 else logger.info
        level(f"Gmail check completed in {elapsed:.0f}s")
        # Keep the scanner's own per-email lines (match / skip / acceptance /
        # counter). Success used to discard them, so the 2026-10-13 missed
        # acceptance for 4271 Council Trl left nothing in Railway but
        # "completed in 4s" — no way to tell fetched from skipped.
        out = (result.stdout or '').strip()
        marker = out.find("--- Checking Christian's Gmail")
        if marker >= 0:
            out = out[marker:]
        if out:
            logger.info("Gmail check output:\n" + out[-4000:])
        return True, False
    _log_subprocess_failure("Gmail check", result)
    return False, True


def run_gmail_only():
    """Run dealflow_updater in gmail_only mode (only during 6AM-6PM PT, 26 runs/day — fires at :00 and :30).

    Retries once on an abnormal subprocess exit (the intermittent gmail_only
    abort first seen 2026-06-10). The retry is safe because the scanner dedupes
    processed messages against a persistent ledger — no email is re-alerted."""
    now_pst = datetime.now(PST)
    hour = now_pst.hour
    if hour < 6 or hour > 18:
        logger.info(f"Skipping Gmail check — outside 6AM-6PM PT (currently {hour}:00)")
        return
    logger.info(f"=== GMAIL-ONLY RUN started at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} ===")
    MAX_ATTEMPTS = 2
    for attempt in range(1, MAX_ATTEMPTS + 1):
        try:
            ok, retryable = _run_gmail_subprocess()
            if ok or not retryable:
                return
        except subprocess.TimeoutExpired:
            logger.error(f"Gmail check timed out after {GMAIL_SUBPROCESS_TIMEOUT}s (attempt {attempt}/{MAX_ATTEMPTS})")
        except Exception as e:
            logger.error(f"Gmail-only run failed (attempt {attempt}/{MAX_ATTEMPTS}): {e}")
            return  # parent-side error — retrying won't help
        if attempt < MAX_ATTEMPTS:
            logger.warning(f"Retrying Gmail check (attempt {attempt + 1}/{MAX_ATTEMPTS})")
            time.sleep(5)
    logger.error(f"Gmail check failed after {MAX_ATTEMPTS} attempts")


def estimate_scan_cost(property_ids):
    """Estimate cost for scanning a set of properties via OpenWeb Ninja."""
    from database import init_db, get_session, PreForeclosure
    init_db()
    db = get_session()
    try:
        count = db.query(PreForeclosure).filter(PreForeclosure.id.in_(property_ids)).count()
        total = count * COST_OPENWEB_NINJA
        return {
            "property_count": count,
            "provider": "openweb_ninja",
            "estimated_calls": count,
            "cost_per_call": COST_OPENWEB_NINJA,
            "total_cost": round(total, 2),
        }
    finally:
        db.close()


def _update_job_progress(job_id, db, **kwargs):
    """Update a ScanJob row with progress data. No-op if job_id is None."""
    if not job_id:
        return
    from database import ScanJob
    job = db.query(ScanJob).filter_by(id=job_id).first()
    if job:
        for k, v in kwargs.items():
            setattr(job, k, v)
        db.commit()


def check_pending_scan_jobs():
    """Check for pending scan jobs and execute the oldest one.

    Called every iteration of the worker's main loop (~30s).
    Picks up one job at a time to avoid overloading Apify.
    """
    from database import init_db, get_session, ScanJob
    from datetime import datetime as dt, timedelta
    init_db()
    db = get_session()
    try:
        # Clean up stale running jobs (exceeded expires_at)
        stale = db.query(ScanJob).filter(
            ScanJob.status == "running",
            ScanJob.expires_at < dt.utcnow()
        ).all()
        for job in stale:
            logger.warning(f"Scan job {job.id} expired — marking failed")
            job.status = "failed"
            job.error_message = "Exceeded 2 hour time limit"
            job.completed_at = dt.utcnow()
        if stale:
            db.commit()

        # Pick up oldest pending job
        job = db.query(ScanJob).filter(
            ScanJob.status == "pending"
        ).order_by(ScanJob.created_at).first()

        if not job:
            return

        pickup_delay = (dt.utcnow() - job.created_at).total_seconds() if job.created_at else 0
        logger.info(f"[SCAN_JOB_PICKUP] id={job.id} created_at={job.created_at.isoformat() if job.created_at else '?'} pickup_at={dt.utcnow().isoformat()} pickup_delay_seconds={pickup_delay:.1f}")
        job.status = "running"
        job.started_at = dt.utcnow()
        db.commit()

        property_ids = json.loads(job.property_ids)
        summary = run_preforeclosure_scan(property_ids=property_ids, job_id=job.id)

        # Mark job complete FIRST — so polling sees completed immediately
        job = db.query(ScanJob).filter_by(id=job.id).first()
        if summary.get("error"):
            job.status = "failed"
            job.error_message = summary["error"]
        else:
            job.status = "completed"
            job.scanned = summary.get("scanned", 0)
            job.new_on_market = summary.get("new_on_market", 0)
            job.errors = summary.get("errors", 0)
            job.actual_cost = summary.get("actual_cost", 0)
            job.result = json.dumps(summary)
        job.completed_at = dt.utcnow()
        db.commit()
        logger.info(f"Scan job {job.id} completed: {job.status}")

        # Send alerts AFTER job is marked complete — don't block UX
        alert_data = summary.get("_alert_data", [])
        if alert_data:
            try:
                _send_new_listing_alert(alert_data)
            except Exception as e:
                logger.error(f"Alert email failed (job already marked complete): {e}")

    except Exception as e:
        logger.error(f"Error processing scan job: {e}", exc_info=True)
        db.rollback()
    finally:
        db.close()


@_long_job(3 * 3600)
def run_preforeclosure_scan(property_ids=None, job_id=None):
    """Scan pre-foreclosure properties on Zillow for MLS status changes.

    Args:
        property_ids: List of property IDs to scan. None = scan all (auto-scheduler).
        job_id: Optional ScanJob ID to update with progress during scan.

    Groups properties by zip code to minimize Apify calls.
    Detects Monitoring -> On Market transitions and sends email + sets is_new flag.
    After zip-search pass, runs detail-scraper fallback for "not found" properties.

    Returns dict with scan results summary.
    """
    now_pst = datetime.now(PST)
    logger.info(f"=== PRE-FORECLOSURE SCAN started at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} ===")

    delay_seconds = int(os.getenv("MLS_DELAY_SECONDS", "1"))
    OPENWEB_KEY = os.getenv("OPENWEB_NINJA_API_KEY", "")

    if not OPENWEB_KEY:
        logger.error("OPENWEB_NINJA_API_KEY not set — cannot scan")
        return {"error": "OPENWEB_NINJA_API_KEY not configured"}

    try:
        from database import init_db, get_session, PreForeclosure
        from datetime import datetime as dt

        init_db()
        db = get_session()

        if property_ids:
            properties = db.query(PreForeclosure).filter(PreForeclosure.id.in_(property_ids)).all()
        else:
            properties = db.query(PreForeclosure).filter(
                (PreForeclosure.is_archived == False) | (PreForeclosure.is_archived == None)
            ).filter(PreForeclosure.mls_status != "offer-submitted").all()

        logger.info(f"Scanning {len(properties)} properties via OpenWeb Ninja (delay={delay_seconds}s)...")
        scanned = 0
        errors = 0
        api_calls = 0
        actual_cost = 0.0
        new_on_market = []

        progress_interval = max(5, len(properties) // 4)  # Update progress at most every 5 properties
        for i, pf in enumerate(properties):
            try:
                found = _scan_via_openweb_ninja(pf, OPENWEB_KEY, delay_seconds, new_on_market)
                api_calls += 1
                actual_cost += COST_OPENWEB_NINJA
                if found:
                    pf.scan_error_count = 0
                    pf.last_scan_error = None
                scanned += 1
            except Exception as e:
                logger.error(f"  Error processing {pf.address}: {e}")
                pf.last_scanned = dt.utcnow()
                pf.scan_error_count = (pf.scan_error_count or 0) + 1
                pf.last_scan_error = f"{type(e).__name__}: {str(e)[:100]}"
                errors += 1

            # Batch commit every 5 properties or at the end
            if (i + 1) % 5 == 0 or i == len(properties) - 1:
                db.commit()

            # Progress update only at 25% intervals or at the end
            if (i + 1) % progress_interval == 0 or i == len(properties) - 1:
                _update_job_progress(job_id, db, scanned=scanned, errors=errors,
                                     actual_cost=round(actual_cost, 4),
                                     new_on_market=len(new_on_market))

            if i < len(properties) - 1:
                time.sleep(delay_seconds)

        # Collect alert data before returning — caller will send alerts AFTER marking job complete
        alert_data = [{"address": pf.address, "city": pf.city,
                       "mls_price": pf.mls_price, "estimated_value": pf.estimated_value}
                      for pf in new_on_market]

        summary = {
            "scanned": scanned, "errors": errors,
            "api_calls": api_calls, "actual_cost": round(actual_cost, 4),
            "new_on_market": len(new_on_market), "provider": "openweb_ninja",
            "_alert_data": alert_data,  # Passed to caller for post-completion alerting
        }
        from datetime import datetime as dt2
        duration = (dt2.utcnow() - now_pst.astimezone(pytz.utc).replace(tzinfo=None)).total_seconds()
        logger.info(f"[SCAN_JOB_COMPLETE] job_id={job_id} duration_seconds={duration:.1f} scanned={scanned} errors={errors} new_on_market={len(new_on_market)}")
        return summary

    except Exception as e:
        logger.error(f"Pre-foreclosure scan failed: {e}", exc_info=True)
        return {"error": str(e)}


def _extract_unit(address):
    """Extract unit/apt number from an address. Returns (street, unit) tuple.

    Examples:
        "2001 Club Center Dr APT 8126" → ("2001 club center dr", "8126")
        "123 Main St" → ("123 main st", None)
        "456 Oak Ave Unit 5B" → ("456 oak ave", "5b")
    """
    if not address:
        return ("", None)
    import re
    addr = address.strip().lower()
    m = re.search(r'\s*(?:apt|unit|ste|suite|#)\s*\.?\s*(\S+)\s*$', addr, re.IGNORECASE)
    if m:
        unit = m.group(1)
        street = addr[:m.start()].strip()
        return (street, unit)
    return (addr, None)


def _verify_address_match(queried, returned):
    """Verify API-returned address matches what we queried.

    Returns (accept, unit_verified) tuple:
      (True, True)  — clean match, unit verified or not applicable
      (True, False) — accepted but unit unverified (query had no unit, response had one)
      (False, False) — rejected (different units)
    """
    q_street, q_unit = _extract_unit(queried.split(',')[0] if ',' in queried else queried)
    r_street, r_unit = _extract_unit(returned)

    if q_unit and r_unit and q_unit != r_unit:
        logger.warning(f"[ADDRESS_MISMATCH] Queried '{queried}' but API returned '{returned}' — different unit, skipping")
        return (False, False)
    if not q_unit and r_unit:
        logger.info(f"[UNIT_UNVERIFIED] Queried '{queried}' (no unit), API returned '{returned}' (unit {r_unit}) — accepting, needs manual verification")
        return (True, False)
    return (True, True)


def _parse_date_safe(value):
    """Parse a date string to datetime. Returns None if unparseable.

    Handles: "2026-05-01", "2026-05-01T12:00:00", "05/01/2026", epoch ints.
    All date fields from OpenWeb Ninja should go through this — store NULL
    rather than unparseable strings.
    """
    if not value:
        return None
    from datetime import datetime as dt
    if isinstance(value, (int, float)):
        try:
            return dt.utcfromtimestamp(value / 1000 if value > 1e12 else value)
        except (ValueError, OSError):
            return None
    value = str(value).strip()
    for fmt in ("%Y-%m-%d", "%Y-%m-%dT%H:%M", "%Y-%m-%dT%H:%M:%S", "%Y-%m-%dT%H:%M:%S.%f",
                "%Y-%m-%d %H:%M:%S", "%Y-%m-%d %H:%M:%S.%f",
                "%m/%d/%Y", "%m-%d-%Y", "%Y/%m/%d"):
        try:
            return dt.strptime(value, fmt)
        except ValueError:
            continue
    logger.warning(f"Could not parse date: {value!r}")
    return None


def _scan_via_openweb_ninja(pf, api_key, delay_seconds, new_on_market):
    """Scan a single property via OpenWeb Ninja Real-Time Zillow Data API.

    Direct address lookup — no zip grouping, no address matching needed.
    Populates MLS status, foreclosure data, and property details.
    Returns True if data found, False if not found.
    Does NOT increment scan_error_count on clean not-found.

    FREE TIER WARNING: Basic plan has only 100 requests/month.
    Keep dev/test scans to <=5 properties to preserve quota.
    """
    import requests as req
    from datetime import datetime as dt

    full_addr = f"{pf.address}, {pf.city}, {pf.state or 'CA'} {pf.zip_code or ''}".strip()
    logger.info(f"  OpenWeb [{pf.id}] {full_addr}")

    prev_status = pf.mls_status
    pf.previous_mls_status = prev_status
    prev_last_scanned = pf.last_scanned   # restored on hard failure so the row isn't parked out of T3
    pf.last_scanned = dt.utcnow()

    # Transient server-side statuses worth retrying — vendor returns these during
    # brief outages/overload. Same retry approach as scripts/run_distressed.py.
    RETRYABLE_STATUS = {500, 502, 503, 504}

    # Retry with backoff
    result_data = None
    lookup_error = None
    for attempt in range(4):
        try:
            resp = req.get(
                "https://api.openwebninja.com/realtime-zillow-data/property-details-address",
                params={"address": full_addr},
                headers={"x-api-key": api_key},
                timeout=30,
            )
            if resp.status_code == 429:
                if attempt < 3:
                    wait = 2 ** (attempt + 1)
                    logger.warning(f"  OpenWeb rate limited (429), waiting {wait}s")
                    time.sleep(wait)
                    continue
                # final attempt: fall through to the non-2xx handler below → recorded as failure
            if resp.status_code == 404:
                # Property not found — clean not-found, not an error
                break
            if resp.status_code in RETRYABLE_STATUS:
                if attempt < 3:
                    wait = 2 ** (attempt + 1)  # 2s, 4s, 8s
                    logger.warning(f"  OpenWeb HTTP {resp.status_code} (transient), retrying in {wait}s (attempt {attempt+1}/4)")
                    time.sleep(wait)
                    continue
                lookup_error = f"OpenWeb HTTP {resp.status_code} (after 4 attempts)"
                break
            if resp.status_code not in (200, 201):
                lookup_error = f"OpenWeb HTTP {resp.status_code}"
                break

            body = resp.json()
            data = body.get("data") or body
            if not data or not data.get("zpid"):
                if resp.status_code == 200 and body.get("status") == "OK" and not body.get("error"):
                    logger.warning(f"[API_EMPTY_RESPONSE] address='{full_addr}' request_id='{body.get('request_id', 'unknown')}' — endpoint returned empty data, treating as unknown")
                break
            result_data = data
            break

        except req.exceptions.Timeout:
            lookup_error = "OpenWeb timeout"
            logger.warning(f"  OpenWeb timeout attempt {attempt+1}/4 for {pf.address}")
            if attempt < 3:
                time.sleep(2 ** attempt)
        except req.exceptions.ConnectionError as e:
            lookup_error = f"Connection error: {str(e)[:80]}"
            if attempt < 3:
                time.sleep(2 ** attempt)
        except (ValueError, KeyError) as e:
            lookup_error = f"Response parse error: {str(e)[:80]}"
            break

    if lookup_error:
        # Real failure — increment error count. Restore last_scanned so a failed
        # scan doesn't count as "scanned": the row stays in the T3 unscanned tier
        # (last_scanned still NULL) and is retried on the next run instead of being
        # parked ~30 days until T4.
        pf.last_scanned = prev_last_scanned
        pf.scan_error_count = (pf.scan_error_count or 0) + 1
        pf.last_scan_error = lookup_error
        pf.ai_notes = f"OpenWeb lookup failed: {lookup_error}"
        logger.error(f"  OpenWeb FAILED for {pf.address}: {lookup_error}")
        return False

    if not result_data:
        # Clean not-found — property not on Zillow. NOT an error.
        pf.mls_status = "unknown"
        pf.ai_notes = "Not found on Zillow (OpenWeb Ninja)"
        pf.is_new = False
        return False

    # Verify returned address matches queried address (multi-unit protection)
    returned_addr = result_data.get("streetAddress") or result_data.get("address") or ""
    accept, unit_verified = _verify_address_match(full_addr, returned_addr)
    if not accept:
        pf.mls_status = "unknown"
        pf.ai_notes = f"Address mismatch: queried '{pf.address}', API returned '{returned_addr}'"
        pf.is_new = False
        return False
    pf.unit_verified = unit_verified

    # ── Map response fields to PreForeclosure model ──

    # MLS status — safe-default logic:
    # "on-market" ONLY when agent-listed MLS, NOT auction.
    # Default to "pre-foreclosure" or "auction" when ambiguous.
    home_status = (result_data.get("homeStatus") or "").upper()
    listing_type = (result_data.get("listingTypeDimension") or "").lower()
    listing_source = (result_data.get("listingDataSource") or "").lower()
    is_agent_listed = "by agent" in listing_type
    is_auction_source = "auction" in listing_source

    # Check for contingent/under-contract FIRST (overrides homeStatus)
    contingent = (result_data.get("contingentListingType") or "").upper()
    is_pending = ("PENDING" in home_status or "UNDER_CONTRACT" in home_status
                  or "CONTINGENT" in contingent or "UNDER_CONTRACT" in contingent)

    if "SOLD" in home_status or "RECENTLY_SOLD" in home_status:
        pf.mls_status = "unknown"
    elif is_pending:
        pf.mls_status = "pending"
    elif "FOR_SALE" in home_status:
        if is_agent_listed and not is_auction_source:
            pf.mls_status = "on-market"
        else:
            pf.mls_status = "auction"
    elif "FORECLOSURE" in home_status or "PRE_FORECLOSURE" in home_status:
        pf.mls_status = "pre-foreclosure"
    elif "OFF_MARKET" in home_status or "OTHER" in home_status:
        pf.mls_status = "unknown"
    else:
        pf.mls_status = "pre-foreclosure"  # Default: safer than on-market

    # Price
    price = result_data.get("price")
    if price:
        try:
            pf.mls_price = float(price)
        except (ValueError, TypeError):
            pass

    # Zillow URL (auto-populate from hdpUrl)
    hdp_url = result_data.get("hdpUrl")
    if hdp_url and not pf.zillow_url:
        pf.zillow_url = f"https://www.zillow.com{hdp_url}" if hdp_url.startswith("/") else hdp_url

    # Foreclosure data
    pf.foreclosing_bank = result_data.get("foreclosingBank") or pf.foreclosing_bank
    pf.foreclosure_default_description = result_data.get("foreclosureDefaultDescription") or pf.foreclosure_default_description
    pf.foreclosure_default_filing_date = _parse_date_safe(result_data.get("foreclosureDefaultFilingDate")) or pf.foreclosure_default_filing_date
    pf.foreclosure_auction_filing_date = _parse_date_safe(result_data.get("foreclosureAuctionFilingDate")) or pf.foreclosure_auction_filing_date
    pf.foreclosure_auction_city = result_data.get("foreclosureAuctionCity") or pf.foreclosure_auction_city
    pf.foreclosure_auction_location = result_data.get("foreclosureAuctionLocation") or pf.foreclosure_auction_location
    pf.foreclosure_auction_time = _parse_date_safe(result_data.get("foreclosureAuctionTime")) or pf.foreclosure_auction_time
    pf.foreclosure_unpaid_balance = _safe_float(result_data.get("foreclosureUnpaidBalance")) or pf.foreclosure_unpaid_balance
    pf.foreclosure_past_due_balance = _safe_float(result_data.get("foreclosurePastDueBalance")) or pf.foreclosure_past_due_balance
    pf.foreclosure_loan_amount = _safe_float(result_data.get("foreclosureLoanAmount")) or pf.foreclosure_loan_amount
    pf.foreclosure_loan_originator = result_data.get("foreclosureLoanOriginator") or pf.foreclosure_loan_originator
    pf.foreclosure_loan_date = _parse_date_safe(result_data.get("foreclosureLoanDate")) or pf.foreclosure_loan_date
    pf.foreclosure_judicial_type = result_data.get("foreclosureJudicialType") or pf.foreclosure_judicial_type

    # Property/listing data
    pf.last_sold_price = _safe_float(result_data.get("lastSoldPrice")) or pf.last_sold_price
    pf.year_built = result_data.get("yearBuilt") if isinstance(result_data.get("yearBuilt"), int) else pf.year_built
    pf.listing_type_dimension = result_data.get("listingTypeDimension") or pf.listing_type_dimension
    pf.price_change = _safe_float(result_data.get("priceChange")) or pf.price_change
    pf.price_change_date = _parse_date_safe(result_data.get("priceChangeDateString")) or pf.price_change_date
    pf.days_on_zillow = result_data.get("daysOnZillow") if isinstance(result_data.get("daysOnZillow"), int) else pf.days_on_zillow

    # Property type from Zillow's authoritative homeType. This runs only in the
    # success path — after the lookup_error / not-found / address-mismatch guards
    # above have already returned — and only overwrites property_type when homeType
    # maps to a known value. A failed or empty scan (no result_data) never reaches
    # here, and an absent/unrecognized homeType leaves the existing value untouched.
    _PTYPE_MAP = {
        "SINGLE_FAMILY": "SFR", "CONDO": "Condo", "TOWNHOUSE": "Condo",
        "MULTI_FAMILY": "MFR", "APARTMENT": "MFR",
        "MANUFACTURED": "Manufactured", "LOT": "Land", "LAND": "Land",
    }
    mapped_ptype = _PTYPE_MAP.get((result_data.get("homeType") or "").upper())
    if mapped_ptype:
        pf.property_type = mapped_ptype

    # Build notes
    notes = [f"Zillow: {home_status}"]
    if price:
        notes.append(f"${float(price):,.0f}")
    zest = result_data.get("zestimate")
    if zest:
        notes.append(f"Zest: ${float(zest):,.0f}")
    if result_data.get("foreclosingBank"):
        notes.append(f"Bank: {result_data['foreclosingBank']}")
    pf.ai_notes = " | ".join(notes)

    # Clear error tracking on success
    pf.scan_error_count = 0
    pf.last_scan_error = None

    # Detect Monitoring -> On Market transition
    is_new_listing = (prev_status != "on-market" and pf.mls_status == "on-market")
    pf.is_new = is_new_listing
    if is_new_listing:
        pf.listed_at = dt.utcnow()
        new_on_market.append(pf)
        logger.info(f"  NEW ON MARKET: {pf.address}, {pf.city}")

    return True


def _safe_float(value):
    """Convert a value to float, returning None on failure."""
    if value is None:
        return None
    try:
        return float(value)
    except (ValueError, TypeError):
        return None


def _send_new_listing_alert(alert_data):
    """Send email alert for newly listed pre-foreclosure properties."""
    try:
        from alerts import GMAIL_USER, GMAIL_PASSWORD, ALERT_EMAIL
        if not GMAIL_USER or not GMAIL_PASSWORD:
            return
        import smtplib
        from email.mime.text import MIMEText
        from email.mime.multipart import MIMEMultipart

        html = "<html><body>"
        html += "<h2 style='color:#22c55e;'>Pre-Foreclosure NOW ON MARKET!</h2>"
        html += "<p>These pre-foreclosure properties just appeared on Zillow:</p>"
        html += "<table border='1' cellpadding='8' style='border-collapse:collapse;'>"
        html += "<tr style='background:#166534;color:white;'><th>Address</th><th>Price</th><th>Value</th></tr>"
        for ad in alert_data:
            price_str = f"${ad['mls_price']:,.0f}" if ad.get('mls_price') else "N/A"
            val_str = f"${ad['estimated_value']:,.0f}" if ad.get('estimated_value') else "N/A"
            html += f"<tr><td><b>{ad['address']}, {ad['city']}</b></td><td>{price_str}</td><td>{val_str}</td></tr>"
        html += "</table></body></html>"

        msg = MIMEMultipart("alternative")
        msg["Subject"] = f"{len(alert_data)} Pre-Foreclosure Properties NOW ON MARKET!"
        msg["From"] = GMAIL_USER
        msg["To"] = ALERT_EMAIL or GMAIL_USER
        msg.attach(MIMEText(html, "html"))

        with smtplib.SMTP_SSL("smtp.gmail.com", 465) as server:
            server.login(GMAIL_USER, GMAIL_PASSWORD)
            server.sendmail(GMAIL_USER, ALERT_EMAIL or GMAIL_USER, msg.as_string())
        logger.info(f"Alert email sent for {len(alert_data)} new listings")
    except Exception as e:
        logger.error(f"Failed to send alert: {e}")


def check_upcoming_auctions():
    """Daily cron: send digest email for properties with auctions in next 7 days.

    Priority filter:
      - mute: always excluded
      - watch: always included (bypass MLS check)
      - auto: included only if MLS-verified (last_scanned set + listing_type_dimension contains 'by Agent')

    Runs at 8AM Pacific (15:00 UTC). Skips properties already notified.
    """
    now_pst = datetime.now(PST)
    logger.info(f"=== CHECK UPCOMING AUCTIONS at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} ===")

    try:
        from database import init_db, get_session, PreForeclosure
        from notifications import send_auction_digest, log_notification, was_notification_sent
        from datetime import datetime as dt, timedelta

        init_db()
        db = get_session()

        now = dt.utcnow()
        window_end = now + timedelta(days=7)

        # Get all Auction-stage properties with auction in next 7 days
        candidates = db.query(PreForeclosure).filter(
            PreForeclosure.foreclosure_stage == "Auction",
            PreForeclosure.foreclosure_auction_time > now,
            PreForeclosure.foreclosure_auction_time <= window_end,
            (PreForeclosure.is_archived == False) | (PreForeclosure.is_archived == None),
        ).all()

        total_in_window = len(candidates)

        # Apply priority filter
        muted = 0
        skipped_non_mls = 0
        already_notified = 0
        watch_count = 0
        auto_mls_count = 0
        qualify = []

        for pf in candidates:
            priority = pf.notification_priority or "auto"

            if priority == "mute":
                muted += 1
                continue

            if priority == "watch":
                # Check if already notified
                if was_notification_sent(db, pf.id, "auction_warning_7d"):
                    already_notified += 1
                    continue
                watch_count += 1
                qualify.append(pf)
            else:
                # auto: must be MLS-verified
                listing_type = (pf.listing_type_dimension or "").lower()
                if pf.last_scanned and "by agent" in listing_type:
                    if was_notification_sent(db, pf.id, "auction_warning_7d"):
                        already_notified += 1
                        continue
                    auto_mls_count += 1
                    qualify.append(pf)
                else:
                    skipped_non_mls += 1

        logger.info(f"  Found {total_in_window} properties with auction in next 7 days")
        logger.info(f"  After priority filter: {len(qualify)} qualify ({watch_count} watched, {auto_mls_count} auto+MLS)")
        logger.info(f"  Muted: {muted}, skipped non-MLS: {skipped_non_mls}, already notified: {already_notified}")

        if not qualify:
            logger.info("  No properties qualify for digest — skipping email")
            db.close()
            return

        # Sort by auction time ascending (soonest first)
        qualify.sort(key=lambda pf: pf.foreclosure_auction_time)

        # Send digest
        subject = f"Auction alert: {len(qualify)} propert{'y' if len(qualify)==1 else 'ies'} with auctions in next 7 days"
        sent = send_auction_digest(qualify)

        # Log notification for each property
        for pf in qualify:
            log_notification(db, pf.id, "auction_warning_7d", subject, sent,
                             None if sent else "Digest email send failed")

        logger.info(f"  Sent digest with {len(qualify)} properties: {'OK' if sent else 'FAILED'}")
        db.close()

    except Exception as e:
        logger.error(f"check_upcoming_auctions failed: {e}", exc_info=True)


def rescan_nod_properties():
    """Every-3-day cron: rescan NOD properties via OpenWeb Ninja to detect new auction dates.

    When foreclosureAuctionTime newly appears in API response:
      - Sets foreclosure_stage='Auction'
      - Sends immediate auction_scheduled email
      - Logs notification

    Config: RESCAN_BATCH_LIMIT env var (default 500).
    Requires OPENWEB_NINJA_API_KEY set.
    """
    now_pst = datetime.now(PST)
    logger.info(f"=== RESCAN NOD PROPERTIES at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} ===")

    OPENWEB_KEY = os.getenv("OPENWEB_NINJA_API_KEY", "")
    if not OPENWEB_KEY:
        logger.error("OPENWEB_NINJA_API_KEY not set — aborting NOD rescan")
        return

    batch_limit = int(os.getenv("RESCAN_BATCH_LIMIT", "500"))

    try:
        from database import init_db, get_session, PreForeclosure
        from notifications import send_auction_scheduled, log_notification
        from datetime import datetime as dt, timedelta

        init_db()
        db = get_session()

        # Properties: NOD stage, not manually overridden, not scanned in last 3 days
        cutoff = dt.utcnow() - timedelta(days=3)
        properties = db.query(PreForeclosure).filter(
            PreForeclosure.foreclosure_stage == "NOD",
            (PreForeclosure.foreclosure_stage_manual_override == False) | (PreForeclosure.foreclosure_stage_manual_override == None),
            (PreForeclosure.is_archived == False) | (PreForeclosure.is_archived == None),
        ).filter(
            (PreForeclosure.last_scanned == None) | (PreForeclosure.last_scanned < cutoff)
        ).limit(batch_limit).all()

        logger.info(f"  Found {len(properties)} NOD properties to rescan (limit={batch_limit})")

        scanned = 0
        moved_to_auction = 0
        errors = 0
        rate_limited = 0

        for i, pf in enumerate(properties):
            prev_auction_time = pf.foreclosure_auction_time

            try:
                new_on_market = []  # Not used for NOD rescan but required by function signature
                found = _scan_via_openweb_ninja(pf, OPENWEB_KEY, 0, new_on_market)

                if found:
                    pf.scan_error_count = 0
                    pf.last_scan_error = None

                    # Detect new auction date: was NULL, now set
                    if pf.foreclosure_auction_time and not prev_auction_time:
                        pf.foreclosure_stage = "Auction"
                        moved_to_auction += 1
                        logger.info(f"  NOD -> AUCTION: {pf.address} (auction: {pf.foreclosure_auction_time})")

                        # Send immediate notification (regardless of priority — rare event)
                        subject = f"New auction scheduled: {pf.address}"
                        sent = send_auction_scheduled(pf)
                        log_notification(db, pf.id, "new_auction_scheduled", subject, sent,
                                         None if sent else "Email send failed")

                scanned += 1
            except Exception as e:
                logger.error(f"  Error scanning {pf.address}: {e}")
                pf.last_scanned = dt.utcnow()
                pf.scan_error_count = (pf.scan_error_count or 0) + 1
                pf.last_scan_error = f"{type(e).__name__}: {str(e)[:100]}"
                errors += 1

            # Commit every 10 properties
            if (i + 1) % 10 == 0:
                db.commit()

            # Rate limit: 200ms between calls
            time.sleep(0.2)

        db.commit()
        db.close()

        logger.info(f"  NOD rescan complete: {scanned} scanned, {moved_to_auction} moved to Auction, {errors} errors, {rate_limited} rate-limited")

    except Exception as e:
        logger.error(f"rescan_nod_properties failed: {e}", exc_info=True)


def run_dealflow_pipeline():
    """Run the DealFlow AI scraper pipeline (Mon & Thu at 7AM PST)."""
    now_pst = datetime.now(PST)
    logger.info(f"=== DEALFLOW PIPELINE started at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} ===")
    try:
        from main import run_full_pipeline
        run_full_pipeline()
    except Exception as e:
        logger.error(f"Pipeline failed: {e}")


def run_photo_sync():
    """Create/link a per-address Drive photo folder for any new sheet rows
    (column C non-blank, column S blank). Idempotent; guarded so a failure
    never breaks the schedule loop."""
    try:
        from photo_folder_sync import sync
        logger.info("Photo folder sync starting...")
        sync()
    except Exception as e:
        logger.error(f"Photo folder sync failed: {e}", exc_info=True)


# ─── MLS Tier Scheduler (Phase 2) ──────────────────────────────────────────
# Tier-aware daily MLS rescanning for the Pre-Foreclosure tab.
# Reuses ScanJob + check_pending_scan_jobs + run_preforeclosure_scan unchanged.

MLS_TIER_HARD_CAP = int(os.getenv("MLS_TIER_HARD_CAP", "200"))
MLS_T3_DAILY_LIMIT = int(os.getenv("MLS_T3_DAILY_LIMIT", "50"))
MLS_T4_WEEKLY_LIMIT = int(os.getenv("MLS_T4_WEEKLY_LIMIT", "200"))


def run_agent_followups():
    """Daily 9 AM Pacific: follow-up reminders for the agent (agent_followup.py).

    Tracker rows with Lead Source "Other", Status "Sent" and a Sent Date 14 to
    60 days ago: still for sale → one email to the agent (cc the owner), one more
    14 days later, then stop; pending / sold → a short alert to the owner.
    Read-only on the sheet. DST gate: only proceeds when Pacific hour == 9
    (registered at both 16:00 and 17:00 UTC). AGENT_FOLLOWUP_ENABLED=false
    turns it off.
    """
    now_pst = datetime.now(PST)
    if now_pst.hour != 9:
        return
    import agent_followup
    logger.info(f"=== AGENT FOLLOW-UP started at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} ===")
    try:
        agent_followup.run()
    except Exception as e:
        logger.error(f"[FOLLOWUP] run failed: {e}", exc_info=True)


def run_direct_followups():
    """Every 15 min: the owner's own offers to listing agents (direct_offers.py).

    Notices when she sends a Gmail draft, when the agent replies and when the
    listing goes pending / sold; sends the day 2 / 5 / 10 follow-ups in the
    same Gmail thread, Mon–Fri 9 AM–5 PM Pacific only (the gate is inside).
    Off until GMAIL_OAUTH_JSON is set.
    """
    if not os.getenv("GMAIL_OAUTH_JSON"):
        return
    try:
        import direct_offers
        direct_offers.run()
    except Exception as e:
        logger.error(f"[DIRECT_FOLLOWUPS] run failed: {e}", exc_info=True)


def run_wholesale_watch():
    """Daily 10 AM Pacific: check every Watching wholesaler deal's listing
    (wholesale_watch.py) and email the owner — only her — when it comes back on
    the market, the price drops, or it sells / goes off market. DST gate:
    Pacific hour == 10 (registered at 17:00 and 18:00 UTC)."""
    if datetime.now(PST).hour != 10:
        return
    try:
        import wholesale_watch
        wholesale_watch.run()
    except Exception as e:
        logger.error(f"[WHOLESALE_WATCH] run failed: {e}", exc_info=True)


def run_hud_no_response():
    """Daily 10 AM Pacific: HUD No-Response Warning (hud_no_response.py). Fills
    each HUD row's Bid Open Date from hudhomestore.gov (only while empty) and
    emails the owner, Christian and Natalie once per bid when no counter or
    acceptance came 1+ business day after bids opened. Never changes Status.
    DST gate: Pacific hour == 10 (registered at 17:00 and 18:00 UTC)."""
    if datetime.now(PST).hour != 10:
        return
    try:
        import hud_no_response
        hud_no_response.run()
    except Exception as e:
        logger.error(f"[HUD_NO_RESPONSE] run failed: {e}", exc_info=True)


def run_hud_investor_alert():
    """Daily 8 AM Pacific: HUD Now Open to Investors (hud_investor_alert.py) —
    one summary email to the owner only, when California HUD listings become
    Extended / All Bidders. Read-only on hudhomestore.gov and the tracker.
    DST gate: Pacific hour == 8 (registered at 15:00 and 16:00 UTC)."""
    if datetime.now(PST).hour != 8:
        return
    try:
        import hud_investor_alert
        hud_investor_alert.run()
    except Exception as e:
        logger.error(f"[HUD_INVESTOR] run failed: {e}", exc_info=True)


def select_due_properties():
    """Decide which PreForeclosure IDs to scan today, by tier.

    Returns a dict: {"ids": [..], "tier_breakdown": {"T1": n, "T2": n, ...},
    "weekday": "Monday"|...}.  All selections are read-only.
    """
    from database import init_db, get_session, PreForeclosure
    from datetime import datetime as dt, timedelta
    from sqlalchemy import or_, and_

    init_db()
    db = get_session()
    try:
        today_pst = datetime.now(PST)
        is_monday = today_pst.weekday() == 0  # 0=Mon

        not_archived = or_(PreForeclosure.is_archived == False, PreForeclosure.is_archived == None)
        not_offer = PreForeclosure.mls_status != "offer-submitted"
        scan_ok = or_(PreForeclosure.scan_error_count <= 3, PreForeclosure.scan_error_count == None)
        skip_base = and_(not_archived, not_offer, scan_ok)

        # T1 — auction
        t1_ids = [p.id for p in db.query(PreForeclosure.id).filter(
            skip_base, PreForeclosure.mls_status == "auction"
        ).all()]

        # T2 — live MLS
        t2_ids = [p.id for p in db.query(PreForeclosure.id).filter(
            skip_base, PreForeclosure.mls_status.in_(["on-market", "pending"])
        ).all()]

        # T3 — unscanned, capped at MLS_T3_DAILY_LIMIT. Prioritize soonest auction
        # date first so imminent auctions get scanned before ones months out.
        # auction_date is a MM/DD/YYYY string populated at import, so parse it in
        # Python — a lexical string sort misorders dates across months/years. Rows
        # with no/unparseable auction date sort last, tiebroken by oldest import.
        def _t3_sort_key(row):
            raw = (row.auction_date or "").strip()
            try:
                auction = dt.strptime(raw, "%m/%d/%Y")
            except (ValueError, TypeError):
                auction = None
            return (auction is None, auction or dt.max, row.date_added or dt.max)
        t3_rows = db.query(
            PreForeclosure.id, PreForeclosure.auction_date, PreForeclosure.date_added
        ).filter(skip_base, PreForeclosure.last_scanned == None).all()
        t3_ids = [r.id for r in sorted(t3_rows, key=_t3_sort_key)[:MLS_T3_DAILY_LIMIT]]

        # T4 — stale dormant (Monday only), capped at MLS_T4_WEEKLY_LIMIT,
        # oldest last_scanned first so the full pool rotates over ~4-5 weeks
        t4_ids = []
        if is_monday:
            cutoff = dt.utcnow() - timedelta(days=30)
            t4_ids = [p.id for p in db.query(PreForeclosure.id).filter(
                skip_base,
                PreForeclosure.mls_status.in_(["unknown", "pre-foreclosure"]),
                PreForeclosure.last_scanned != None,
                PreForeclosure.last_scanned < cutoff,
            ).order_by(PreForeclosure.last_scanned.asc()).limit(MLS_T4_WEEKLY_LIMIT).all()]

        # Deduplicate while preserving insertion order (a property could appear
        # in multiple selectors in unusual data states — scan once, not twice)
        seen = set()
        combined = []
        for tid in (t1_ids + t2_ids + t3_ids + t4_ids):
            if tid not in seen:
                seen.add(tid)
                combined.append(tid)

        return {
            "ids": combined,
            "tier_breakdown": {
                "T1_auction": len(t1_ids),
                "T2_live_mls": len(t2_ids),
                "T3_unscanned": len(t3_ids),
                "T4_stale_dormant": len(t4_ids),
                "after_dedup": len(combined),
            },
            "weekday": today_pst.strftime("%A"),
        }
    finally:
        db.close()


def run_mls_tier_scan():
    """Daily MLS tier scan — enqueues a ScanJob with the IDs selected by
    select_due_properties(). The worker's existing check_pending_scan_jobs()
    picks it up within ~5s and runs it via run_preforeclosure_scan.

    DST gate: only proceeds when Pacific local hour == 8 (mirrors run_full).
    Hard cap: aborts if select_due_properties returns > MLS_TIER_HARD_CAP IDs.
    Reuses the ScanJob plumbing — no new scan path.
    """
    now_pst = datetime.now(PST)
    if now_pst.hour != 8:
        return
    logger.info(f"=== MLS TIER SCAN started at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} ===")

    try:
        selection = select_due_properties()
        breakdown = selection["tier_breakdown"]
        weekday = selection["weekday"]
        ids = selection["ids"]
        logger.info(f"  [MLS_TIER_SELECTION] {weekday} — {breakdown}")

        if not ids:
            logger.info("  No properties due — nothing to scan.")
            return

        if len(ids) > MLS_TIER_HARD_CAP:
            logger.error(f"  [MLS_TIER_CAP_EXCEEDED] selected {len(ids)} > cap {MLS_TIER_HARD_CAP} — ABORTING (no scan calls made). Tier breakdown: {breakdown}")
            return

        # Reuse the existing ScanJob plumbing — same as POST /api/scan-jobs.
        # Block if there's already a pending/running job (manual scan in flight).
        from database import init_db, get_session, ScanJob
        from datetime import datetime as dt, timedelta
        init_db()
        db = get_session()
        try:
            active = db.query(ScanJob).filter(ScanJob.status.in_(["pending", "running"])).first()
            if active:
                logger.warning(f"  [MLS_TIER_SKIP] existing scan job {active.id} ({active.status}) — skipping today's tier run to avoid pile-up")
                return

            job = ScanJob(
                status="pending",
                property_ids=json.dumps(ids),
                total=len(ids),
                created_at=dt.utcnow(),
                expires_at=dt.utcnow() + timedelta(hours=2),
            )
            db.add(job)
            db.commit()
            logger.info(f"  [MLS_TIER_ENQUEUED] scan_job_id={job.id} property_count={len(ids)} estimated_cost=${len(ids)*COST_OPENWEB_NINJA:.3f}")
        finally:
            db.close()

    except Exception as e:
        logger.error(f"run_mls_tier_scan failed: {e}", exc_info=True)


# ── BUILDER ZONES ─────────────────────────────────────────────────────
# Two daily jobs, 30 minutes apart:
#   1. run_builder_zone_scan    — pull new-construction listings for the target
#                                 zips into new_builds (dedup on zpid)
#   2. run_builder_zone_matches — find regular for-sale listings (older homes,
#                                 lots, teardowns) within BUILDER_ZONE_RADIUS_MILES
#                                 of a new build and email the digest via Resend
#
# Job 2 reuses job 1's cached zip searches (builder_zones._search_cache,
# TTL BUILDER_ZONE_SEARCH_TTL, default 2h), so at the default 30-minute gap it
# makes ZERO extra API calls. Widen the gap past the TTL and job 2 re-pays for
# every zip.
#
# Cost: 1 call per zip per page. 74 zips x 2 pages = 148 calls = $0.37/day
# (~$11/month) — that is well past the free Basic tier's 100 requests/MONTH,
# so this stays off until BUILDER_ZONES_ENABLED=true is set deliberately.


def _builder_zone_api_key():
    key = os.getenv("OPENWEB_NINJA_API_KEY", "")
    if not key:
        logger.error("OPENWEB_NINJA_API_KEY not set — cannot run Builder Zones")
    return key


def run_builder_zone_scan():
    """Daily: pull new-construction listings for the target zips into new_builds.

    DST gate: only proceeds when Pacific local hour == 9 (mirrors run_full's
    8 AM gate — registered at both 16:00 and 17:00 UTC).
    """
    now_pst = datetime.now(PST)
    if now_pst.hour != 9:
        return

    import builder_zones as bz

    zips = bz.target_zips()
    logger.info(f"=== BUILDER ZONE SCAN started at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} "
                f"— {len(zips)} zip(s), up to {bz.max_pages()} page(s) each ===")

    api_key = _builder_zone_api_key()
    if not api_key:
        return {"error": "OPENWEB_NINJA_API_KEY not configured"}

    from database import init_db, get_session
    init_db()

    calls_before = bz.calls_made()
    totals = {"added": 0, "skipped": 0, "found": 0, "zips_scanned": 0, "zip_errors": 0}
    db = get_session()
    try:
        for zip_code in zips:
            try:
                new_builds, _resale, err = bz.scan_zip(zip_code, api_key)
                if err:
                    logger.warning(f"  [bz] zip={zip_code} search failed: {err}")
                    totals["zip_errors"] += 1
                    continue
                totals["zips_scanned"] += 1
                totals["found"] += len(new_builds)
                if new_builds:
                    res = bz.save_new_builds(new_builds, db=db)
                    totals["added"] += res["added"]
                    totals["skipped"] += res["skipped"]
                    logger.info(f"  [bz] zip={zip_code} {len(new_builds)} new build(s) "
                                f"— {res['added']} new, {res['skipped']} already known")
            except Exception as e:
                totals["zip_errors"] += 1
                logger.error(f"  [bz] zip={zip_code} failed: {e}", exc_info=True)
    finally:
        db.close()

    calls = bz.calls_made() - calls_before
    logger.info(f"[BUILDER_ZONE_SCAN_DONE] zips={totals['zips_scanned']}/{len(zips)} "
                f"errors={totals['zip_errors']} new_builds_seen={totals['found']} "
                f"added={totals['added']} already_known={totals['skipped']} "
                f"api_calls={calls} cost=${calls * COST_OPENWEB_NINJA:.3f}")
    return totals


def run_builder_zone_matches():
    """Daily: find for-sale listings near a new build and email the digest.

    Runs 30 minutes after run_builder_zone_scan so every zip search is served
    from cache. Matches each resale listing against the new builds stored for
    that zip (plus any seen live this run), keeps the nearest one, and emails
    only pairings that have not been alerted on before.

    DST gate: only proceeds when Pacific local hour == 9.
    """
    now_pst = datetime.now(PST)
    if now_pst.hour != 9:
        return

    import builder_zones as bz

    zips = bz.target_zips()
    radius = bz.radius_miles()
    logger.info(f"=== BUILDER ZONE MATCH started at {now_pst.strftime('%Y-%m-%d %H:%M %Z')} "
                f"— {len(zips)} zip(s), radius {radius} mi ===")

    api_key = _builder_zone_api_key()
    if not api_key:
        return {"error": "OPENWEB_NINJA_API_KEY not configured"}

    from database import init_db, get_session, NewBuild, new_build_to_dict
    init_db()

    calls_before = bz.calls_made()
    pending = []
    zip_errors = 0
    matched_total = 0
    db = get_session()
    try:
        for zip_code in zips:
            try:
                live_builds, resale, err = bz.scan_zip(zip_code, api_key)
                if err:
                    logger.warning(f"  [bz] zip={zip_code} search failed: {err}")
                    zip_errors += 1
                    continue
                if not resale:
                    continue

                # Stored builds first (they carry the DB id the match rows
                # point at), then any live build not yet stored.
                stored = [new_build_to_dict(nb) for nb in
                          db.query(NewBuild).filter_by(zip_code=zip_code).all()]
                known_zpids = {b["zpid"] for b in stored if b.get("zpid")}
                builds = stored + [b for b in live_builds
                                   if not b.get("zpid") or b["zpid"] not in known_zpids]
                builds = [b for b in builds
                          if b.get("latitude") is not None and b.get("longitude") is not None]
                if not builds:
                    continue

                matches = bz.match_listings(resale, builds, radius=radius)
                matched_total += len(matches)
                if matches:
                    logger.info(f"  [bz] zip={zip_code} {len(matches)} listing(s) within "
                                f"{radius} mi of {len(builds)} new build(s)")
                    pending.extend(bz.save_matches(matches, db=db))
            except Exception as e:
                zip_errors += 1
                logger.error(f"  [bz] zip={zip_code} match failed: {e}", exc_info=True)
    finally:
        db.close()

    calls = bz.calls_made() - calls_before
    logger.info(f"[BUILDER_ZONE_MATCH] matches={matched_total} un-alerted={len(pending)} "
                f"zip_errors={zip_errors} api_calls={calls} cost=${calls * COST_OPENWEB_NINJA:.3f}")

    if not pending:
        logger.info("  No new builder-zone matches to email.")
        return {"matches": matched_total, "emailed": 0, "zip_errors": zip_errors}

    # Closest first, capped per email. Anything over the cap keeps alert_sent
    # false and goes out on the next run rather than being dropped.
    pending.sort(key=lambda p: p["match"]["distance_miles"])
    cap = int(os.getenv("BUILDER_ZONE_MAX_EMAIL_ROWS", "50"))
    batch = pending[:cap]
    if len(pending) > cap:
        logger.info(f"  Emailing closest {cap} of {len(pending)} — the rest go out next run.")

    sent_ok, error = bz.send_match_email([p["match"] for p in batch])
    if not sent_ok:
        logger.error(f"[BUILDER_ZONE_EMAIL_FAILED] {error}")
        return {"matches": matched_total, "emailed": 0, "error": error, "zip_errors": zip_errors}

    # Only flip alert_sent once Resend accepted the message.
    from datetime import datetime as dt
    from database import BuilderZoneMatch
    db = get_session()
    try:
        ids = [p["id"] for p in batch if p["id"] is not None]
        marked = 0
        for row in db.query(BuilderZoneMatch).filter(BuilderZoneMatch.id.in_(ids)).all():
            row.alert_sent = True
            row.alert_sent_at = dt.utcnow()
            marked += 1
        db.commit()
        if marked != len(ids):
            logger.error(f"[BUILDER_ZONE_MARK_INCOMPLETE] emailed {len(ids)} but marked {marked} "
                         f"— the unmarked ones will re-send next run")
    except Exception as e:
        db.rollback()
        # An email went out that we could not mark — say so loudly, because the
        # next run will send it again.
        logger.error(f"[BUILDER_ZONE_MARK_FAILED] emailed {len(batch)} match(es) but could not "
                     f"set alert_sent — expect a duplicate digest next run: {e}", exc_info=True)
    finally:
        db.close()

    logger.info(f"[BUILDER_ZONE_EMAIL_SENT] {len(batch)} match(es) emailed")
    return {"matches": matched_total, "emailed": len(batch), "zip_errors": zip_errors}


if __name__ == "__main__":
    logger.info("DealFlow Worker starting...")
    logger.info(f"Current time PST: {datetime.now(PST).strftime('%Y-%m-%d %H:%M %Z')}")

    # All times in UTC (Railway runs UTC)
    # PST = UTC - 8 (PDT = UTC - 7 during daylight saving)
    # Register full run at BOTH PDT and PST offsets — run_full's inner gate
    # filters so only the registration matching 8 AM Pacific proceeds.
    schedule.every().day.at("15:00").do(run_full)           # 8AM PDT = 15:00 UTC (summer)
    schedule.every().day.at("16:00").do(run_full)           # 8AM PST = 16:00 UTC (winter)
    # Gmail check fires twice per hour (:00 and :30), gated to 6AM-6PM PT inside run_gmail_only — 26 runs/day total
    schedule.every().hour.at(":00").do(run_gmail_only)
    schedule.every().hour.at(":30").do(run_gmail_only)

    # Schedule DealFlow AI pipeline (Mon & Thu at 7AM PST = 14:00 UTC) — PAUSED
    # schedule.every().monday.at("14:00").do(run_dealflow_pipeline)
    # schedule.every().thursday.at("14:00").do(run_dealflow_pipeline)

    # Pre-foreclosure MLS tier scan — disabled by default, manual-only via dashboard.
    # Set MLS_AUTO_SCAN_ENABLED=true to enable daily 8 AM PT tier scan.
    # Tiers (selected each day by select_due_properties):
    #   T1 auction:       mls_status='auction'                          (daily, all)
    #   T2 live MLS:      mls_status IN ('on-market','pending')         (daily, all)
    #   T3 unscanned:     last_scanned IS NULL                          (daily, capped 50)
    #   T4 stale dormant: mls_status IN ('unknown','pre-foreclosure')
    #                     AND last_scanned > 30 days ago                (Monday only, capped 200)
    # SKIP: is_archived, mls_status='offer-submitted', scan_error_count > 3
    # Cost: ~$0.23/day Tue-Sun + $0.73 Mon = ~$2.11/wk = ~$9/month at $0.0025/scan.
    # Hard cap: MLS_TIER_HARD_CAP (default 200) — if selector returns more, abort.
    mls_auto = os.getenv("MLS_AUTO_SCAN_ENABLED", "false").lower() == "true"
    if mls_auto:
        # Register at BOTH PDT and PST offsets — run_mls_tier_scan's inner gate
        # filters so only the registration matching 8 AM Pacific proceeds (same
        # DST-aware pattern as run_full above).
        schedule.every().day.at("15:00").do(run_mls_tier_scan)  # 8AM PDT
        schedule.every().day.at("16:00").do(run_mls_tier_scan)  # 8AM PST

    # Auction notification digest — daily at 8AM Pacific = 15:00 UTC
    schedule.every().day.at("15:00").do(check_upcoming_auctions)

    # Builder Zones — new-construction scan at 9 AM Pacific, nearby-listing
    # match + email 30 minutes later (job 2 reads job 1's cached zip searches,
    # so the gap must stay inside BUILDER_ZONE_SEARCH_TTL). Registered at both
    # PDT and PST offsets; the inner hour==9 gate keeps it to one run per day.
    # OFF by default — 74 zips x 2 pages is ~$0.37/day, far past the free
    # OpenWeb Ninja tier. Set BUILDER_ZONES_ENABLED=true to turn on.
    builder_zones_on = os.getenv("BUILDER_ZONES_ENABLED", "false").lower() == "true"
    if builder_zones_on:
        schedule.every().day.at("16:00").do(run_builder_zone_scan)      # 9AM PDT
        schedule.every().day.at("17:00").do(run_builder_zone_scan)      # 9AM PST
        schedule.every().day.at("16:30").do(run_builder_zone_matches)   # 9:30AM PDT
        schedule.every().day.at("17:30").do(run_builder_zone_matches)   # 9:30AM PST

    # Agent follow-up reminders — 9 AM Pacific (registered at the PDT and PST
    # offsets; the hour==9 gate inside keeps it to one run per day).
    followups_on = os.getenv("AGENT_FOLLOWUP_ENABLED", "true").lower() == "true"
    if followups_on:
        schedule.every().day.at("16:00").do(run_agent_followups)   # 9AM PDT
        schedule.every().day.at("17:00").do(run_agent_followups)   # 9AM PST

    # Direct offers (Email Agent): sent-draft / reply / pending-sold checks and
    # day 2 / 5 / 10 follow-ups — every 15 min; sends only Mon–Fri 9–5 PT.
    schedule.every(15).minutes.do(run_direct_followups)

    # Wholesaler Deals "Watch listing" — daily 10 AM Pacific (PDT / PST offsets;
    # the hour==10 gate inside keeps it to one run a day).
    schedule.every().day.at("17:00").do(run_wholesale_watch)   # 10AM PDT
    schedule.every().day.at("18:00").do(run_wholesale_watch)   # 10AM PST

    # HUD No-Response Warning — daily 10 AM Pacific (PDT / PST offsets; the
    # hour==10 gate inside keeps it to one run a day).
    schedule.every().day.at("17:00").do(run_hud_no_response)   # 10AM PDT
    schedule.every().day.at("18:00").do(run_hud_no_response)   # 10AM PST

    # HUD Now Open to Investors — daily 8 AM Pacific (PDT / PST offsets; the
    # hour==8 gate inside keeps it to one run a day). Owner only.
    schedule.every().day.at("15:00").do(run_hud_investor_alert)   # 8AM PDT
    schedule.every().day.at("16:00").do(run_hud_investor_alert)   # 8AM PST

    # Photo folder auto-sync — every 15 min, creates/links Drive folders for new sheet rows
    schedule.every(15).minutes.do(run_photo_sync)

    # Auto-rescan disabled May 7 2026 — use manual batch scanning until OpenWeb Ninja Pro upgrade.
    # Function rescan_nod_properties() still exists and is callable via /admin/run-cron/rescan-nod-properties.
    # To re-enable: uncomment the line below.
    # schedule.every(3).days.at("13:00").do(rescan_nod_properties)

    logger.info("Scheduled (UTC times, Railway server):")
    logger.info(f"  - Pre-foreclosure MLS tier scan: {'ENABLED daily 8 AM PT (DST-aware, T1+T2+T3 daily, T4 Mondays)' if mls_auto else 'MANUAL ONLY (MLS_AUTO_SCAN_ENABLED=false)'}")
    logger.info("  - 8 AM Pacific daily (DST-aware, 15:00 or 16:00 UTC): Full updater")
    logger.info("  - 15:00 UTC daily: check_upcoming_auctions notification digest")
    logger.info("  - Every 15 min: photo folder auto-sync for new sheet rows")
    logger.info("  - Daily 8 AM PT: HUD Now Open to Investors (owner only)")
    logger.info("  - Daily 10 AM PT: HUD No-Response Warning")
    logger.info("  - Daily 10 AM PT: Wholesaler Deals watch-listing checks")
    logger.info(f"  - Every 15 min: direct-offer follow-ups ({'ON' if os.getenv('GMAIL_OAUTH_JSON') else 'OFF — Gmail not connected'})")
    logger.info(f"  - Agent follow-up reminders: {'ENABLED daily 9 AM PT' if followups_on else 'OFF (AGENT_FOLLOWUP_ENABLED=false)'}")
    if builder_zones_on:
        import builder_zones as _bz
        logger.info(f"  - Builder Zones: ENABLED — new-build scan 9 AM PT, match+email 9:30 AM PT "
                    f"({len(_bz.target_zips())} zips, {_bz.radius_miles()} mi radius)")
        # The digest reads BUILDER_ZONE_ALERT_EMAILS only — never the shared
        # ALERT_EMAILS — so an unset variable means matches are found and
        # nothing is emailed. Say so at startup instead of at 9:30 AM.
        if not _bz.alert_recipients():
            logger.error("  - [BUILDER_ZONE_NO_RECIPIENTS] BUILDER_ZONE_ALERT_EMAILS is not set — "
                         "matches will be stored but no digest will be sent")
    else:
        logger.info("  - Builder Zones: DISABLED (set BUILDER_ZONES_ENABLED=true)")
    logger.info("  - DISABLED: rescan_nod_properties (manual only via /admin/run-cron)")
    logger.info("  - Every 30 min 6AM-6PM PT (26 runs/day, :00 and :30): Gmail-only counter checks")
    logger.info("  - PAUSED: Mon & Thu DealFlow AI scraper pipeline")

    # Start a tiny health server so Railway healthcheck passes
    import threading
    from http.server import HTTPServer, BaseHTTPRequestHandler

    class HealthHandler(BaseHTTPRequestHandler):
        def do_GET(self):
            self.send_response(200)
            self.end_headers()
            self.wfile.write(b"ok")
        def log_message(self, format, *args):
            pass  # Suppress access logs

    health_port = int(os.getenv("PORT", 8080))
    health_server = HTTPServer(("0.0.0.0", health_port), HealthHandler)
    threading.Thread(target=health_server.serve_forever, daemon=True).start()
    logger.info(f"Health server on port {health_port}")

    # `kill -USR1 2` inside the container dumps every thread's stack to the logs,
    # so a hang can be located without restarting the worker.
    faulthandler.register(signal.SIGUSR1, file=sys.stderr, all_threads=True)
    threading.Thread(target=_watchdog, name="watchdog", daemon=True).start()
    logger.info(f"Watchdog on: restart if the main loop stalls > {WATCHDOG_STALL_SECONDS}s")

    logger.info("Worker ready. Schedule loop starting...")

    # Loop
    while True:
        _beat()
        try:
            schedule.run_pending()
        except Exception as e:
            logger.error(f"Schedule error: {e}")
        try:
            check_pending_scan_jobs()
        except Exception as e:
            logger.error(f"Scan job check error: {e}")
        time.sleep(5)
