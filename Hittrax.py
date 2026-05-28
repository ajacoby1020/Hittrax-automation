"""
HitTrax Email → CSV → JSON Pipeline
"""

import imaplib
import email
import csv
import io
import json
import os
import re
import time
import logging
import requests
from datetime import datetime, timezone
from email.header import decode_header
from pathlib import Path

IMAP_HOST     = os.getenv("IMAP_HOST", "imap.gmail.com")
IMAP_PORT     = int(os.getenv("IMAP_PORT", "993"))
IMAP_USER     = os.getenv("IMAP_USER", "ajacoby1020@gmail.com")
IMAP_PASSWORD = os.getenv("IMAP_PASSWORD", "qdrwthgyjnvbhqzs")
IMAP_FOLDER   = os.getenv("IMAP_FOLDER", "INBOX")

EMAIL_SUBJECT_FILTER = os.getenv("EMAIL_SUBJECT_FILTER", "Session Review")

API_ENDPOINT  = os.getenv("API_ENDPOINT", "https://your-ams-api.com/api/hittrax/ingest")
API_KEY       = os.getenv("API_KEY", "")

OUTPUT_DIR    = Path(os.getenv("OUTPUT_DIR", "./hittrax_output"))
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL", "60"))
MARK_AS_SEEN  = True

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%d %H:%M:%S"
)
log = logging.getLogger("hittrax")


# ---------------------------
# Helpers
# ---------------------------

def decode_mime_words(s):
    parts = decode_header(s)
    decoded = []
    for part, enc in parts:
        if isinstance(part, bytes):
            decoded.append(part.decode(enc or "utf-8", errors="replace"))
        else:
            decoded.append(part)
    return "".join(decoded)


def get_email_body(msg):
    body = ""
    if msg.is_multipart():
        for part in msg.walk():
            if part.get_content_type() == "text/plain":
                try:
                    body += part.get_payload(decode=True).decode("utf-8", errors="replace")
                except Exception:
                    pass
    else:
        try:
            body = msg.get_payload(decode=True).decode("utf-8", errors="replace")
        except Exception:
            pass
    return body


def parse_number(value):
    if not value or value.strip() == "":
        return None
    cleaned = re.sub(r"[^\d.\-]", "", value.strip())
    if cleaned in {"", "-"}:
        return None
    try:
        f = float(cleaned)
        return int(f) if f.is_integer() else f
    except ValueError:
        return None


# ---------------------------
# CSV parsing
# ---------------------------

def parse_csv_attachment(csv_bytes, filename):
    text = csv_bytes.decode("utf-8-sig", errors="replace")
    reader = csv.DictReader(io.StringIO(text))

    if not reader.fieldnames:
        log.warning(f"[{filename}] CSV has no headers.")
        return []

    rows = []
    for row in reader:
        if all(not v or not v.strip() for v in row.values()):
            continue
        rows.append(dict(row))

    log.info(f"[{filename}] Parsed {len(rows)} rows.")
    return rows


# ---------------------------
# Email fetching (FIXED FILTER)
# ---------------------------

def fetch_unread_hittrax_emails(imap):
    imap.select(IMAP_FOLDER)

    _, data = imap.uid("search", None, '(UNSEEN SUBJECT "Session Review")')
    uids = data[0].split() if data[0] else []

    if not uids:
        log.info("No unread emails found.")
        return []

    messages = []
    matched = 0

    for uid in uids:
        _, msg_data = imap.uid("fetch", uid, "(RFC822)")
        msg = email.message_from_bytes(msg_data[0][1])

        subject = decode_mime_words(msg.get("Subject", "")).lower()

        # ✅ ONLY KEEP SESSION REVIEW EMAILS
        if "session review" not in subject:
            continue

        matched += 1
        messages.append((uid.decode(), msg))

    log.info(f"Unread: {len(uids)} | Session Review matched: {matched}")
    return messages


def mark_as_seen(imap, uid):
    imap.uid("store", uid, "+FLAGS", "\\Seen")


# ---------------------------
# Processing
# ---------------------------

def process_email(msg, uid):
    subject = decode_mime_words(msg.get("Subject", ""))
    from_addr = decode_mime_words(msg.get("From", ""))
    body = get_email_body(msg)

    csv_attachments = []

    for part in msg.walk():
        filename = part.get_filename()
        if filename:
            filename = decode_mime_words(filename)
        if filename and filename.lower().endswith(".csv"):
            csv_attachments.append((filename, part.get_payload(decode=True)))

    if not csv_attachments:
        log.warning(f"{uid}: No CSV found.")
        return None

    filename, csv_bytes = csv_attachments[0]
    rows = parse_csv_attachment(csv_bytes, filename)

    if not rows:
        return None

    payload = {
        "source": "hittrax",
        "session": {
            "emailSubject": subject,
            "emailFrom": from_addr,
            "attachmentFilename": filename,
        },
        "events": rows,
        "ingest": {
            "parsedAt": datetime.now(timezone.utc).isoformat(),
            "rowCount": len(rows),
        }
    }

    return payload


# ---------------------------
# Output / API
# ---------------------------

def save_payload(payload, filename_hint):
    OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    ts = datetime.now().strftime("%Y%m%d_%H%M%S")
    safe = re.sub(r"[^\w\-]", "_", filename_hint)

    path = OUTPUT_DIR / f"hittrax_{ts}_{safe}.json"

    with open(path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2, default=str)

    log.info(f"Saved → {path}")
    return path


def post_payload(payload):
    headers = {"Content-Type": "application/json"}
    if API_KEY:
        headers["Authorization"] = f"Bearer {API_KEY}"

    try:
        r = requests.post(API_ENDPOINT, json=payload, headers=headers, timeout=30)
        if r.ok:
            log.info(f"POST success: {r.status_code}")
            return True
        else:
            log.error(f"POST failed: {r.status_code} {r.text[:200]}")
            return False
    except Exception as e:
        log.error(f"POST error: {e}")
        return False


# ---------------------------
# MAIN LOOP
# ---------------------------

def run_once():
    log.info("STEP 1: Connecting to IMAP...")

    try:
        imap = imaplib.IMAP4_SSL(IMAP_HOST, IMAP_PORT)
        log.info("STEP 2: Connected socket OK")

        imap.login(IMAP_USER, IMAP_PASSWORD)
        log.info("STEP 3: Login successful")

    except Exception as e:
        log.error(f"IMAP connection/login failed: {e}", exc_info=True)
        return

    try:
        emails = fetch_unread_hittrax_emails(imap)

        for uid, msg in emails:
            payload = process_email(msg, uid)
            if not payload:
                continue

            save_payload(payload, payload["session"]["attachmentFilename"])
            post_payload(payload)

            if MARK_AS_SEEN:
                mark_as_seen(imap, uid)

    finally:
        try:
            imap.logout()
        except:
            pass

def main():
    log.info(f"HitTrax pipeline starting. Polling every {POLL_INTERVAL}s.")

    while True:
        try:
            run_once()
        except Exception as e:
            log.error(f"Error: {e}", exc_info=True)

        time.sleep(POLL_INTERVAL)


if __name__ == "__main__":
    main()
