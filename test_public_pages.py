"""
Public /about and /privacy (the Google sign-in's home page and privacy policy):
open without login; everything else stays behind the dashboard login.

Run: python test_public_pages.py
"""

import os
import sys
import tempfile

sys.path.insert(0, os.path.dirname(os.path.abspath(__file__)))
os.environ["DATABASE_URL"] = f"sqlite:///{os.path.join(tempfile.mkdtemp(), 'public.db')}"
os.environ["DASHBOARD_PASSWORD"] = "test-password"

FAILS = []


def check(label, cond, detail=""):
    print(f"  {'PASS' if cond else 'FAIL'}  {label}{(' — ' + str(detail)) if detail else ''}")
    if not cond:
        FAILS.append(label)


import app as webapp   # noqa: E402

client = webapp.app.test_client()

print("\n=== Public pages ===")
r = client.get("/about")
check("/about opens without login", r.status_code == 200 and b"DealFlow" in r.data and b'href="/privacy"' in r.data, r.status_code)
r = client.get("/privacy")
body = r.get_data(as_text=True)
check("/privacy opens without login", r.status_code == 200 and "Privacy Policy" in body, r.status_code)
for want in ("Gmail", "drafts", "Google Drive", "Limited Use", "myaccount.google.com/permissions", "never sells"):
    check(f"privacy policy mentions {want!r}", want in body)

print("\n=== Everything else still needs the login ===")
for path in ("/", "/distressed", "/analyze", "/followups"):
    r = client.get(path)
    check(f"{path} → login", r.status_code == 302 and "/login" in r.headers.get("Location", ""), r.status_code)
check("/api/distressed/search/latest → 401", client.get("/api/distressed/search/latest").status_code == 401)
check("/about/../ tricks don't open anything", client.get("/aboutx").status_code in (302, 404))

print(f"\n=== {'ALL PASS' if not FAILS else str(len(FAILS)) + ' FAILED: ' + ', '.join(FAILS)} ===")
sys.exit(1 if FAILS else 0)
