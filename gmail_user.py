"""
The owner's own Gmail (and Drive), through her one-time Google sign-in.

Used by Email Agent (direct_offers.py): create the offer as a Gmail DRAFT, see
when she sends it, read the thread for the agent's reply, and send the day 2 /
5 / 10 follow-ups as replies in the same thread. Railway blocks SMTP, so all of
this goes through the Gmail API over HTTPS.

Credentials: an authorized-user JSON (client id/secret + refresh token) from
`python3 direct_setup.py signin`, in the GMAIL_OAUTH_JSON variable on Railway or
gmail_token.json locally (git-ignored). Scopes:
  gmail.modify — drafts, read threads, send in her name
  drive.file   — create the "My Direct Offers" sheet in her Drive and share it
                 with the DealFlow service account (only files this app made)
"""

import base64
import json
import os
from email.message import EmailMessage
from email.utils import parseaddr

SCOPES = ["https://www.googleapis.com/auth/gmail.modify",
          "https://www.googleapis.com/auth/drive.file"]
TOKEN_FILE = os.path.join(os.path.dirname(os.path.abspath(__file__)), "gmail_token.json")


class NotConnected(RuntimeError):
    pass


def _info():
    raw = os.getenv("GMAIL_OAUTH_JSON")
    if raw:
        return json.loads(raw)
    if os.path.exists(TOKEN_FILE):
        with open(TOKEN_FILE) as f:
            return json.load(f)
    return None


def connected():
    return _info() is not None


def credentials():
    from google.oauth2.credentials import Credentials
    from google.auth.transport.requests import Request
    info = _info()
    if not info:
        raise NotConnected("Gmail isn't connected — run `python3 direct_setup.py signin`")
    creds = Credentials.from_authorized_user_info(info, SCOPES)
    if not creds.valid:
        creds.refresh(Request())
    return creds


def _gmail():
    from googleapiclient.discovery import build
    return build("gmail", "v1", credentials=credentials(), cache_discovery=False)


def owner_address():
    return _gmail().users().getProfile(userId="me").execute()["emailAddress"]


def _raw(msg):
    return base64.urlsafe_b64encode(msg.as_bytes()).decode()


def build_message(to, subject, body, attachment=None, in_reply_to=None, references=None):
    """attachment: (filename, bytes, mime type) or None."""
    msg = EmailMessage()
    msg["To"] = to
    msg["Subject"] = subject
    if in_reply_to:
        msg["In-Reply-To"] = in_reply_to
        msg["References"] = references or in_reply_to
    msg.set_content(body)
    if attachment:
        name, data, ctype = attachment
        maintype, _, subtype = (ctype or "application/pdf").partition("/")
        msg.add_attachment(data, maintype=maintype, subtype=subtype or "octet-stream", filename=name)
    return msg


def create_draft(to, subject, body, attachment=None):
    """→ {'draft_id', 'message_id', 'thread_id', 'url'} (url opens the draft in Gmail)."""
    d = _gmail().users().drafts().create(
        userId="me", body={"message": {"raw": _raw(build_message(to, subject, body, attachment))}}).execute()
    m = d["message"]
    return {"draft_id": d["id"], "message_id": m["id"], "thread_id": m["threadId"],
            "url": f"https://mail.google.com/mail/u/0/#drafts?compose={m['id']}"}


def draft_exists(draft_id):
    from googleapiclient.errors import HttpError
    try:
        _gmail().users().drafts().get(userId="me", id=draft_id, format="minimal").execute()
        return True
    except HttpError as e:
        if e.resp.status == 404:
            return False
        raise


def thread(thread_id):
    """[{id, labels, from, to, subject, message_id, references, date_ms}] oldest first; [] if gone."""
    from googleapiclient.errors import HttpError
    try:
        t = _gmail().users().threads().get(
            userId="me", id=thread_id, format="metadata",
            metadataHeaders=["From", "To", "Subject", "Message-ID", "References"]).execute()
    except HttpError as e:
        if e.resp.status == 404:
            return []
        raise
    out = []
    for m in t.get("messages", []):
        h = {x["name"].lower(): x["value"] for x in m.get("payload", {}).get("headers", [])}
        out.append({"id": m["id"], "labels": m.get("labelIds", []), "from": h.get("from", ""),
                    "to": h.get("to", ""), "subject": h.get("subject", ""),
                    "message_id": h.get("message-id", ""), "references": h.get("references", ""),
                    "date_ms": int(m.get("internalDate", 0))})
    return sorted(out, key=lambda m: m["date_ms"])


def sent_messages(messages):
    return [m for m in messages if "SENT" in m["labels"] and "DRAFT" not in m["labels"]]


def replies_from_others(messages, owner):
    """Messages in the thread that someone other than the owner sent."""
    owner = owner.lower()
    return [m for m in messages if "DRAFT" not in m["labels"]
            and parseaddr(m["from"])[1].lower() != owner]


def reply_in_thread(thread_id, to, subject, body, messages):
    """Send `body` as a reply in the thread (Re: subject, In-Reply-To the last message)."""
    last = messages[-1]
    refs = " ".join(x for x in (last.get("references"), last.get("message_id")) if x).strip()
    subj = subject if subject.lower().startswith("re:") else f"Re: {subject}"
    msg = build_message(to, subj, body, in_reply_to=last.get("message_id") or None, references=refs or None)
    return _gmail().users().messages().send(userId="me", body={"raw": _raw(msg), "threadId": thread_id}).execute()


def create_sheet_in_drive(title, tabs, share_with):
    """Create a Google Sheet in the owner's Drive with one tab per (name, header)
    — header bold and frozen — and share it with `share_with` as editor.
    → spreadsheet id."""
    from googleapiclient.discovery import build
    creds = credentials()
    sheets = build("sheets", "v4", credentials=creds, cache_discovery=False)
    ss = sheets.spreadsheets().create(body={
        "properties": {"title": title},
        "sheets": [{"properties": {"title": name, "gridProperties": {"frozenRowCount": 1,
                                                                    "columnCount": max(26, len(header))}}}
                   for name, header in tabs],
    }).execute()
    sid = ss["spreadsheetId"]
    sheets.spreadsheets().values().batchUpdate(spreadsheetId=sid, body={
        "valueInputOption": "RAW",
        "data": [{"range": f"{name}!A1", "values": [header]} for name, header in tabs]}).execute()
    sheets.spreadsheets().batchUpdate(spreadsheetId=sid, body={"requests": [{"repeatCell": {
        "range": {"sheetId": t["properties"]["sheetId"], "startRowIndex": 0, "endRowIndex": 1},
        "cell": {"userEnteredFormat": {"textFormat": {"bold": True}}},
        "fields": "userEnteredFormat.textFormat.bold"}} for t in ss["sheets"]]}).execute()
    build("drive", "v3", credentials=creds, cache_discovery=False).permissions().create(
        fileId=sid, sendNotificationEmail=False,
        body={"type": "user", "role": "writer", "emailAddress": share_with}).execute()
    return sid
