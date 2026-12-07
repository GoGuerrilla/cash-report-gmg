#!/usr/bin/env python3
from __future__ import annotations
"""
C.A.S.H. Report — Typeform Webhook Listener
============================================
Receives Typeform form_response events, maps fields to ClientConfig,
runs the full CASH audit in a background thread, and emails the PDF report
to the client automatically.

Usage
-----
  python3 webhook_server.py

Endpoints
---------
  POST /webhook        — Typeform webhook target
  GET  /health         — health / status check
  GET  /export-emails  — CSV export of opted-in emails (key-protected)

Typeform Setup
--------------
1. In Typeform → Build, set these Field References (Field Settings → Reference)
   on each question so the server can map them reliably:

   Ref                  Question / Field type
   ─────────────────────────────────────────────────────────────────
   business_name        Business / brand name              (Short text)
   website_url          Website URL or Linktree URL        (Website / Short text)
   target_market        Who is your target market / ICP?  (Long text)
   monthly_ad_budget    Monthly advertising budget ($)     (Number)
   email_list_size      Email list / subscriber count      (Number)
   email_frequency      How often do you email your list?  (Short text / Dropdown)
   competitor_urls      Competitor websites (comma-sep)    (Long text)
   biggest_challenge    Biggest marketing challenge        (Long text)
   contact_email        Your email address                 (Email)
   phone                Phone number                       (Phone number)
   marketing_consent    I agree to receive communications  (Yes/No)

2. In Typeform → Connect → Webhooks:
     URL    : http://<your-host>:5000/webhook
     Secret : <value of TYPEFORM_WEBHOOK_SECRET in .env>  (optional but recommended)

3. Add to .env:
     TYPEFORM_WEBHOOK_SECRET=<your typeform webhook secret>
     WEBHOOK_LOG_FILE=webhook_audit.log   (optional — default: stdout only)
     EXPORT_SECRET_KEY=<random secret>    (protects GET /export-emails)
     DATABASE_URL=<postgres dsn>          (Railway Postgres — omit for local SQLite)

Security
--------
  If TYPEFORM_WEBHOOK_SECRET is set, every request is verified via
  HMAC-SHA256 (X-Typeform-Signature header).  Requests that fail
  verification are rejected with HTTP 401.

Rate limiting
-------------
  The RateLimiter from intake/rate_limiter.py is enforced before each
  audit.  Blocked submissions receive a friendly rejection email.
"""

import concurrent.futures
import hashlib
import hmac
import html
import json
import logging
import os
import re
import smtplib
import socket
import ssl
import sys
import threading
import time
import traceback
from datetime import datetime
from email.mime.text import MIMEText
from urllib.parse import urlparse

import requests  # admin notification SendGrid call (line ~1337)

# ── Bootstrap path & env ──────────────────────────────────────────
sys.path.insert(0, os.path.dirname(__file__))

try:
    from dotenv import load_dotenv
    load_dotenv(os.path.join(os.path.dirname(__file__), ".env"))
except ImportError:
    pass

# ── Playwright Chromium bootstrap ─────────────────────────────────
# Railway's build phase doesn't persist /root/.cache into the final
# image, so we install Chromium once at process startup and cache it
# under /app/ms-playwright (inside the app dir, always writable).
def _ensure_chromium():
    import subprocess
    pw_path = "/app/ms-playwright"
    os.environ["PLAYWRIGHT_BROWSERS_PATH"] = pw_path
    # Fast-path: check for any executable named *chrome* under pw_path
    found = False
    if os.path.isdir(pw_path):
        for root, _dirs, files in os.walk(pw_path):
            for fname in files:
                if "chrome" in fname and os.access(os.path.join(root, fname), os.X_OK):
                    found = True
                    break
            if found:
                break
    if found:
        print(f"[startup] Playwright Chromium already installed at {pw_path}", flush=True)
        return
    print(f"[startup] Installing Playwright Chromium to {pw_path} …", flush=True)
    env = {**os.environ, "PLAYWRIGHT_BROWSERS_PATH": pw_path}
    result = subprocess.run(
        [sys.executable, "-m", "playwright", "install", "chromium"],
        env=env, capture_output=True, text=True, timeout=300,
    )
    if result.returncode == 0:
        print("[startup] Playwright Chromium installed OK", flush=True)
    else:
        print(f"[startup] Playwright Chromium install FAILED:\n{result.stdout}\n{result.stderr}", flush=True)

_ensure_chromium()

# ── Logging ───────────────────────────────────────────────────────
_log_file = os.environ.get("WEBHOOK_LOG_FILE", "")
_handlers = [logging.StreamHandler()]
if _log_file:
    _handlers.append(logging.FileHandler(_log_file))

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s  %(levelname)-7s  %(message)s",
    handlers=_handlers,
)
log = logging.getLogger("webhook")

# ── Flask ─────────────────────────────────────────────────────────
from flask import Flask, request, jsonify, session, redirect, send_file

app = Flask(__name__)
app.secret_key = os.environ.get("FLASK_SECRET_KEY", "cash-admin-change-me-in-prod")

# ── CASH imports ──────────────────────────────────────────────────
from config import ClientConfig
from auditors.linktree_scraper import LinktreeScraper
from auditors import linkedin_scraper as _li_scraper
from auditors.website_auditor import WebsiteAuditor
from auditors.seo_auditor import SEOAuditor
from auditors.geo_auditor import GEOAuditor
from auditors.aeo_auditor import AEOAuditor
from auditors.gbp_auditor import GBPAuditor
from auditors.social_auditor import SocialMediaAuditor
from auditors.content_auditor import ContentAuditor
from auditors.brand_auditor import BrandAuditor
from auditors.funnel_auditor import FunnelAuditor
from auditors.icp_auditor import ICPAuditor
from auditors.freshness_auditor import FreshnessAuditor
from auditors.competitor_auditor import CompetitorAuditor
from auditors.analytics_auditor import AnalyticsAuditor
from auditors.meta_auditor import MetaAuditor
from auditors.hold_utils import send_hold_warning_email
from analyzers.ai_analyzer import AIAnalyzer
from reports.pdf_generator import PDFReportGenerator
from reports.docx_generator import DocxReportGenerator
from intake.client_db import (
    create_submission,
    get_opted_in_emails,
    get_submission_by_id,
    get_gbp_place_id,
    list_clients,
    list_submissions,
    save_audit_result,
    update_submission,
)
from intake.rate_limiter import RateLimiter, get_public_ip
from run_goguerrilla import _build_base_channel_data, _merge_website_data


SUBMISSION_STATUSES = [
    "New Submission",
    "Research Required",
    "Ready to Generate",
    "Generating",
    "Pending Review",
    "Completed",
    "Delivered",
]


def _now_iso() -> str:
    return datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")


def _send_smtp_message(to_addr: str, subject: str, body: str) -> bool:
    """Best-effort internal SMTP helper used for admin notifications and lightweight customer notices."""
    from_addr = (os.environ.get("REPORT_EMAIL_FROM") or os.environ.get("SENDGRID_FROM_EMAIL") or "").strip()
    password = os.environ.get("REPORT_EMAIL_PASSWORD", "").strip()
    smtp_host = os.environ.get("REPORT_EMAIL_SMTP", "smtp.gmail.com").strip()
    smtp_port = int(os.environ.get("REPORT_EMAIL_PORT", 587))
    smtp_timeout = float(os.environ.get("REPORT_EMAIL_TIMEOUT_SECONDS", "5"))
    if not (to_addr and from_addr and password):
        log.info("SMTP helper skipped — missing to/from/password")
        return False

    msg = MIMEText(body, "plain")
    msg["Subject"] = subject
    msg["From"] = from_addr
    msg["To"] = to_addr
    ctx = ssl.create_default_context()
    try:
        if smtp_port == 465:
            with smtplib.SMTP_SSL(smtp_host, smtp_port, timeout=smtp_timeout, context=ctx) as server:
                server.login(from_addr, password)
                server.sendmail(from_addr, [to_addr], msg.as_string())
        else:
            with smtplib.SMTP(smtp_host, smtp_port, timeout=smtp_timeout) as server:
                server.ehlo()
                server.starttls(context=ctx)
                server.ehlo()
                server.login(from_addr, password)
                server.sendmail(from_addr, [to_addr], msg.as_string())
        return True
    except Exception as exc:
        log.warning("SMTP helper failed for %s: %s", to_addr, exc)
        return False


def _notify_admin_new_submission(
    submission_id: int,
    client_name: str,
    contact_email: str,
    website_url: str,
    source: str,
    submission_payload: dict | None = None,
) -> None:
    admin_addr = (
        os.environ.get("ADMIN_NOTIFY_EMAIL")
        or os.environ.get("REPORT_EMAIL_TO")
        or ""
    ).strip()
    if not admin_addr:
        return

    from_addr = (os.environ.get("SENDGRID_FROM_EMAIL") or os.environ.get("REPORT_EMAIL_FROM") or "").strip()
    sg_key = os.environ.get("SENDGRID_API_KEY", "").strip()
    subject = f"New C.A.S.H. Report Submission — {client_name or contact_email or 'New Lead'}"
    body = (
        f"New C.A.S.H. Report submission received\n"
        f"{'─' * 40}\n"
        f"Submission ID: {submission_id}\n"
        f"Business     : {client_name or '—'}\n"
        f"Email        : {contact_email or '—'}\n"
        f"Website      : {website_url or '—'}\n"
        f"Source       : {source}\n\n"
        f"Submitted form data\n"
        f"{'─' * 40}\n"
        f"{json.dumps(submission_payload or {}, indent=2, ensure_ascii=False)}\n\n"
        f"You can also review this submission in /admin if needed."
    )

    def _send_async():
        if sg_key and from_addr:
            try:
                resp = requests.post(
                    "https://api.sendgrid.com/v3/mail/send",
                    headers={
                        "Authorization": f"Bearer {sg_key}",
                        "Content-Type": "application/json",
                    },
                    json={
                        "personalizations": [{"to": [{"email": admin_addr}]}],
                        "from": {"email": from_addr},
                        "subject": subject,
                        "content": [{"type": "text/plain", "value": body}],
                    },
                    timeout=10,
                )
                if 200 <= resp.status_code < 300:
                    log.info("Admin submission email sent via SendGrid → %s", admin_addr)
                    return
                log.warning("SendGrid admin notify failed for %s: %s %s", admin_addr, resp.status_code, (resp.text or "")[:300])
            except Exception as exc:
                log.warning("SendGrid admin notify failed for %s: %s", admin_addr, exc)
        _send_smtp_message(admin_addr, subject, body)

    threading.Thread(
        target=_send_async,
        daemon=True,
        name=f"admin-notify-{submission_id}",
    ).start()


def _submission_manual_defaults() -> dict:
    return {
        "social": {
            "linkedin_url": "",
            "instagram_handle": "",
            "facebook_page_url": "",
            "youtube_channel_url": "",
            "tiktok_handle": "",
            "twitter_handle": "",
            "discord_url": "",
            "linkedin_followers": "",
            "linkedin_posts_per_week": "",
            "linkedin_days_since_last_post": "",
            "instagram_followers": "",
            "instagram_posts_per_week": "",
            "instagram_days_since_last_post": "",
            "facebook_followers": "",
            "facebook_posts_per_week": "",
            "facebook_days_since_last_post": "",
            "youtube_followers": "",
            "youtube_posts_per_week": "",
            "youtube_days_since_last_post": "",
            "tiktok_followers": "",
            "tiktok_posts_per_week": "",
            "tiktok_days_since_last_post": "",
            "twitter_followers": "",
            "twitter_posts_per_week": "",
            "twitter_days_since_last_post": "",
        },
        "competitor_notes": "",
        "general_notes": "",
    }


def _manual_research_from_flat_fields(source: dict | None) -> dict:
    """Build the stored manual-research payload from flat form/JSON fields."""
    manual = _submission_manual_defaults()
    if not source:
        return manual

    social = manual["social"]
    for key in list(social.keys()):
        value = source.get(key, "")
        social[key] = "" if value is None else str(value).strip()

    manual["competitor_notes"] = str(source.get("competitor_notes", "")).strip()
    manual["general_notes"] = str(source.get("general_notes", "")).strip()
    return manual


# ══════════════════════════════════════════════════════════════════
#  TYPEFORM PAYLOAD PARSER
# ══════════════════════════════════════════════════════════════════

# Primary: match by field ref (set these in Typeform → Field Settings → Reference)
# Secondary: match by keywords found in the field title (lowercase)
_REF_MAP = {
    "business_name":    "business_name",
    "website_url":      "website_url",
    "linktree_url":     "website_url",   # treat same field
    "target_market":    "target_market",
    "monthly_ad_budget":"monthly_ad_budget",
    "email_list_size":  "email_list_size",
    "email_frequency":  "email_frequency",
    "competitor_urls":  "competitor_urls",
    "competitors":      "competitor_urls",
    "biggest_challenge":"biggest_challenge",
    "challenge":        "biggest_challenge",
    "contact_email":    "contact_email",
    "email":            "contact_email",
    "phone":            "phone",
    "phone_number":     "phone",
    "marketing_consent":"marketing_consent",
    "consent":          "marketing_consent",
}

# Keyword groups for title-based fallback
_TITLE_KEYWORDS = [
    ("business_name",     ["business name", "brand name", "company name"]),
    ("website_url",       ["website", "linktree", "web address", "url"]),
    ("target_market",     ["target market", "ideal client", "icp", "who do you serve",
                           "target audience", "niche"]),
    ("monthly_ad_budget", ["ad budget", "advertising budget", "monthly budget",
                           "marketing budget"]),
    ("email_list_size",   ["email list", "subscriber", "list size"]),
    ("email_frequency",   ["email frequency", "how often", "how frequently",
                           "email your list", "newsletter frequency"]),
    ("competitor_urls",   ["competitor", "competition"]),
    ("biggest_challenge", ["challenge", "biggest problem", "struggle",
                           "marketing challenge"]),
    ("contact_email",     ["email address", "your email", "contact email"]),
    ("phone",             ["phone", "mobile", "cell"]),
    ("marketing_consent", ["consent", "agree", "marketing communication",
                           "receive communication"]),
]


def _extract_answer_value(answer: dict) -> str:
    """Pull the human-readable value out of a Typeform answer object."""
    atype = answer.get("type", "")
    if atype == "text":
        return str(answer.get("text", ""))
    if atype == "email":
        return str(answer.get("email", ""))
    if atype == "phone_number":
        return str(answer.get("phone_number", ""))
    if atype == "number":
        return str(answer.get("number", ""))
    if atype == "boolean":
        return "yes" if answer.get("boolean") else "no"
    if atype == "choice":
        return answer.get("choice", {}).get("label", "")
    if atype == "choices":
        return ", ".join(answer.get("choices", {}).get("labels", []))
    if atype == "url":
        return str(answer.get("url", ""))
    if atype == "long_text":
        return str(answer.get("text", ""))
    if atype == "short_text":
        return str(answer.get("text", ""))
    if atype == "date":
        return str(answer.get("date", ""))
    # Fallback: try common keys
    for key in ("text", "email", "url", "number", "phone_number"):
        if key in answer:
            return str(answer[key])
    return ""


def _title_to_key(title: str) -> str:
    """Map a Typeform field title to a canonical key via keyword matching."""
    tl = title.lower()
    for key, keywords in _TITLE_KEYWORDS:
        if any(kw in tl for kw in keywords):
            return key
    return ""


def parse_typeform_payload(payload: dict) -> dict:
    """
    Parse a Typeform form_response webhook payload into a flat dict of
    canonical field keys → string values.

    Returns dict with keys from _REF_MAP values.
    """
    form_resp = payload.get("form_response", {})
    answers   = form_resp.get("answers", [])
    fields    = {f["id"]: f for f in form_resp.get("definition", {}).get("fields", [])}

    parsed: dict = {}

    for answer in answers:
        field_info = answer.get("field", {})
        field_id   = field_info.get("id", "")
        ref        = field_info.get("ref", "").strip().lower()
        title      = fields.get(field_id, {}).get("title", ref)
        value      = _extract_answer_value(answer).strip()

        if not value:
            continue

        # Primary: ref-based match
        canonical = _REF_MAP.get(ref, "")
        # Fallback: title keyword match
        if not canonical:
            canonical = _title_to_key(title)
        if not canonical:
            log.debug("  Unmatched field: ref=%r  title=%r  value=%r", ref, title, value)
            continue

        # Don't overwrite email/phone with a duplicate field
        if canonical not in parsed:
            parsed[canonical] = value

    log.info("  Parsed fields: %s", list(parsed.keys()))
    return parsed


# ══════════════════════════════════════════════════════════════════
#  BUILD ClientConfig FROM PARSED FIELDS
# ══════════════════════════════════════════════════════════════════

def _normalise_url(url: str) -> str:
    """Normalise a URL: strip whitespace, enforce https://, strip trailing slash."""
    url = url.strip()
    if not url:
        return url
    if url.lower().startswith("http://"):
        url = "https://" + url[7:]
    elif not url.lower().startswith("https://"):
        url = "https://" + url
    return url.rstrip("/")


def _parse_competitor_urls(raw: str) -> list:
    """Split comma/newline/semicolon-separated URLs into a list (max 3)."""
    parts = re.split(r"[,;\n]+", raw)
    urls  = []
    for p in parts:
        p = _normalise_url(p)
        if not p:
            continue
        raw_domain = re.sub(r"https?://", "", p).split("/")[0]
        if " " in raw_domain or "." not in raw_domain:
            log.warning("Competitor URL rejected (not a valid domain): %r", p)
            continue
        urls.append(p)
    return urls[:3]


def _parse_budget(raw: str) -> float:
    """Extract a float from strings like '$2,500/month' or '2500'."""
    digits = re.sub(r"[^\d.]", "", raw)
    try:
        return float(digits)
    except ValueError:
        return 0.0


def _parse_email_freq(raw: str):
    """Return (email_send_frequency, has_active_newsletter, has_email_marketing)."""
    r = raw.lower().strip()
    if any(x in r for x in ("never", "no", "none", "0", "don't", "dont")):
        return "never", False, False
    if any(x in r for x in ("daily",)):
        return "daily", True, True
    if any(x in r for x in ("biweekly", "bi-weekly", "twice a month",
                              "every 2 week", "2x a month")):
        return "biweekly", True, True
    if any(x in r for x in ("week",)):
        return "weekly", True, True
    if any(x in r for x in ("month",)):
        return "monthly", True, True
    if any(x in r for x in ("quarter",)):
        return "quarterly", True, False
    return raw.strip(), bool(raw.strip()), bool(raw.strip())


def _infer_industry(
    target_market: str,
    business_name: str = "",
    website_url: str = "",
    extra_signal: str = "",
) -> tuple:
    """
    Return (client_industry, industry_category) from target-market text +
    business name + website URL + optional extra signal. Falls back to
    'General' / 'Other'.

    Uses a concatenated haystack so a cleaning service named 'Orchard Cleaning
    Services' classifies correctly even if the buyer description doesn't mention
    cleaning. Checks are ordered from most-specific to most-general so that, e.g.,
    'Financial Advisory' wins over the generic 'Professional B2B Services' bucket.

    extra_signal is for audit-time re-classification: caller passes homepage
    title/meta_description/h1/page-slugs scraped during the website audit so a
    business with a generic name (e.g. 'GMG' / 'gogmg.net') still classifies
    correctly using its own SEO copy.
    """
    haystack = " ".join([
        target_market or "",
        business_name or "",
        website_url or "",
        extra_signal or "",
    ]).lower()

    # ── Professional Services (canonical sub-buckets) ─────────────
    # 'ria firm' and 'ria advisor' (not bare 'ria') because 'ria' as a substring
    # collides with words like 'pizzeria', 'nigeria', etc.
    # Horizon Advisers 2026-05-18: intake-time inference returned 'Other'
    # because the prior keyword set required US spellings ('advisor') and
    # very specific phrases ('financial advisor', 'wealth management').
    # HA's target market 'We help individuals, families and businesses
    # get their finances in order' + business name 'Horizon Advisers'
    # matched nothing, so the synthesis prompt rendered the 'Other'
    # branch with no compliance/retention/self-reference directives.
    # Adding: UK spellings ('adviser'/'advisers'), planning/investment/
    # asset-management variants, common advisory-firm self-descriptions,
    # and 'finances' as a strong domain signal.
    if any(k in haystack for k in (
        "financial advisor", "financial adviser", "financial advisors",
        "financial advisers", "financial planner", "financial planning",
        "financial services", "financial advice", "financial firm",
        "financial confidence", "finances in order", "personal finance",
        "investment advisor", "investment adviser",
        "investment management", "investment manager",
        "wealth manag", "wealth advisor", "wealth adviser",
        "asset management", "asset manag", "portfolio manag",
        "retirement planning", "retirement planner",
        "ria firm", "ria advisor", "ria adviser",
        "registered investment advisor", "registered investment adviser",
        "advisory firm", "advisory practice", "advisory services",
        "fiduciary", "fractional cfo",
        "certified financial planner", "cfp ",
        "chartered financial analyst", "cfa ",
    )):
        return "Financial Advisory", "Financial Advisory"
    if any(k in haystack for k in ("attorney", "law firm", "lawyer", "legal services",
                                     "legal practice")):
        return "Legal", "Legal"
    if any(k in haystack for k in ("cpa", "accountant", "bookkeep", "tax preparer",
                                     "tax preparation")):
        return "Accounting & CPA", "Accounting & CPA"
    if any(k in haystack for k in ("healthcare", "medical", "dental", "clinic",
                                     "doctor", "therapist", "chiropract", "physical therap")):
        return "Healthcare & Medical", "Healthcare & Medical"

    # ── Local & Consumer Business ─────────────────────────────────
    if any(k in haystack for k in ("restaurant", "cafe", " bar ", "catering",
                                     "food service", "bistro", "diner")):
        return "Restaurant & Food Service", "Restaurant & Food Service"
    if any(k in haystack for k in ("cleaning", "plumber", "plumbing", "electrician",
                                     "hvac", "contractor", "handyman", "landscap",
                                     "painter", "painting", "roofer", "roofing",
                                     "pest control", "lawn care", "junk removal",
                                     "moving service", "home service")):
        return "Home Services & Trades", "Home Services & Trades"
    if any(k in haystack for k in ("salon", "spa", "fitness", " gym ", "yoga",
                                     "barber", "hair stylist", "nail salon", "massage",
                                     "wellness", "esthetic", "beauty")):
        return "Beauty & Wellness", "Beauty & Wellness"
    if any(k in haystack for k in ("real estate", "realtor", "realty",
                                     "property management", "mortgage broker")):
        return "Real Estate", "Real Estate"
    if any(k in haystack for k in ("retail", "ecommerce", "e-commerce", "shop ",
                                     "boutique", "online store")):
        return "Retail & E-commerce", "Retail & E-commerce"

    # ── Brands, Founders & Entrepreneurs (specific self-identification) ──
    if any(k in haystack for k in ("creator", "influencer", "personal brand",
                                     "podcaster", "content creator", "youtuber")):
        return "Personal Brand & Creator", "Personal Brand & Creator"
    # 'author' alone false-positives on 'authority' (common in marketing copy);
    # require multi-word forms instead.
    if any(k in haystack for k in ("coach", "speaker", "keynote",
                                     "thought leader", "mentor",
                                     "book author", "published author",
                                     "author of", "speaker and author",
                                     "speaker & author")):
        return "Coach, Speaker & Author", "Coach, Speaker & Author"

    # ── B2B & Service Companies ───────────────────────────────────
    # Checked BEFORE the generic 'startup' fallback because consulting/SaaS
    # firms whose target market is startups (e.g. 'we serve early-stage SaaS')
    # should classify as Agency/SaaS, not Startup & Early-stage.
    if any(k in haystack for k in ("saas", "software", " tech ", "developer",
                                     "platform", " app ")):
        return "SaaS & Tech", "SaaS & Tech"
    if any(k in haystack for k in ("agency", "marketing services", "consulting",
                                     "consultant", "fractional cmo", "solutions ",
                                     "marketing group", "marketing agency",
                                     "creative studio", "branding agency",
                                     "digital agency", "growth agency",
                                     "marketing solutions", "advertising agency",
                                     "pr firm", "public relations")):
        return "Agency & Consulting", "Agency & Consulting"
    if any(k in haystack for k in ("nonprofit", "non-profit", "charity",
                                     "foundation")):
        return "Non-profit & Cause", "Non-profit & Cause"
    if any(k in haystack for k in ("b2b service", "professional services",
                                     "business services")):
        return "Professional B2B Services", "Professional B2B Services"

    # ── Startup & Early-stage fallback ────────────────────────────
    # Last so that consulting firms serving startups don't get misclassified
    # just because 'startup' appears in their target market.
    if any(k in haystack for k in ("startup", "founder", "early-stage", "early stage",
                                     "pre-seed", "pre seed", "seed stage", "seed-stage",
                                     "scaling executive", "scaling founder")):
        return "Startup & Early-stage", "Startup & Early-stage"

    return "General Business", "Other"


def _stage4_verify(audit_data: dict) -> List[Dict]:
    """
    Stage 4 — pre-delivery verification pass per Elliot Swift's brief.

    Scans the AI synthesis output for recommendations that contradict
    cannot_verify_signals. If the AI tells the operator to 'add a lead
    magnet' while lead_magnet is in cannot_verify, that's a violation
    of the prompt directive in 4931b08 — log it as [STAGE4_VIOLATION]
    so we can grep frequency and tune the directive. Non-blocking by
    design: HOLD is reserved for clear-cut breaches once we've watched
    the false-positive rate.

    Two checks:
      1. Forbidden-verb scan — "add a [signal]" / "create a [signal]" /
         "build a [signal]" patterns where signal is in cannot_verify.
      2. CRITICAL-tag scan — top_3_priorities and biggest_waste shouldn't
         tag a cannot_verify signal as CRITICAL since we don't know it's
         actually missing.

    Logs violations with the field, snippet, and the unmeasured signal
    that was contradicted.
    """
    site = audit_data.get("website", {}) or {}
    cv_set = set(site.get("cannot_verify_signals") or [])
    if not cv_set:
        return []  # Nothing unmeasured — no chance of contradiction.

    ai = audit_data.get("ai_insights", {}) or {}
    if not ai or ai.get("parse_error"):
        return []  # No synthesis output to verify.

    # Map each cannot_verify signal to the phrases the AI might use to
    # contradict it. Phrasing reflects how the AI tends to describe the
    # absence — "no testimonials", "no lead magnet", etc.
    # Per Dave 2026-05-11 (GMG GTM verification): the AI synthesis slips
    # past "add / create / build" verbs by substituting "publish / start /
    # offer / launch / establish". Widen each cannot_verify signal's
    # forbidden-phrase list to catch the substitution verbs that surfaced
    # in the 12:25 GMG audit ("PUBLISH ONE SPECIFIC CLIENT CASE STUDY",
    # "START AN EMAIL LIST FROM ZERO BY OFFERING ONE DOWNLOADABLE
    # RESOURCE"). Each signal carries both the original verb set and the
    # substitution verbs reported in production.
    forbidden_phrases = {
        "testimonials":   ["no testimonial", "add testimonial", "collect testimonial",
                           "lack of testimonial", "missing testimonial",
                           "publish testimonial", "post testimonial",
                           "gather testimonial", "request testimonial"],
        "case_studies":   ["no case stud", "add a case stud", "create a case stud",
                           "lack case stud", "missing case stud", "build case stud",
                           # substitution verbs from GMG 2026-05-11 12:25 audit
                           "publish a case stud", "publish one specific client case stud",
                           "publish one case stud", "publish one client case stud",
                           "release a case stud", "launch a case stud",
                           "produce a case stud", "write a case stud",
                           "develop a case stud", "share a case stud"],
        "certifications": ["no certif", "add certif", "missing certif", "lack certif",
                           "obtain certif", "earn certif", "display certif"],
        "client_logos":   ["no client logo", "add client logo", "missing logo",
                           "display client logo", "show client logo",
                           "feature client logo"],
        "media_mentions": ["no media mention", "add media", "no press",
                           "pitch media", "secure press", "earn press"],
        "lead_magnet":    ["no lead magnet", "add a lead magnet", "create a lead magnet",
                           "missing lead magnet", "build a lead magnet",
                           "offer a lead magnet", "launch a lead magnet",
                           "publish a lead magnet", "develop a lead magnet"],
        # Stage 2 v2 signals (Dave 2026-05-10 queue #2). Phrasing reflects
        # how the AI tends to describe absence of these on JS-heavy sites.
        "email_optin":    ["no email opt-in", "no opt-in form", "add an opt-in",
                           "missing email capture", "no email capture",
                           "create an opt-in", "build an email",
                           # substitution verbs from GMG 2026-05-11 12:25 audit
                           "start an email list", "start a list from zero",
                           "begin an email list", "launch an email list",
                           "build an email list", "grow an email list from zero",
                           "from zero by offering", "capture emails on the website",
                           "offer one downloadable", "offering one downloadable",
                           "offer a downloadable", "offering a downloadable"],
        "contact_form":   ["no contact form", "add a contact form",
                           "missing contact form", "create a contact form",
                           "no cta or contact form"],
        "pricing":        ["no visible pricing", "add visible pricing",
                           "missing pricing", "show pricing", "publish pricing"],
        "blog":           ["no blog", "add a blog", "start a blog",
                           "create a blog", "missing blog",
                           # Dave 2026-05-19 (Awake Tech / Bullish on Business
                           # HOLD): synthesis used "no blog or content hub
                           # detected" framing across biggest_opportunity +
                           # content_strategy. Catch the content-hub variant
                           # and a few other "no blog detected" framings.
                           "no blog or content hub",
                           "no content hub",
                           "no blog detected",
                           "no blog visible",
                           "blog not detected",
                           "without a blog",
                           "publish a blog",
                           "launch a blog"],
        # Stage 2 v3 (Dave 2026-05-11 — GMG GTM report). H1 and CTA
        # detection both blind-spot on Wix JS-hydrated widgets. Phrasing
        # in the GMG synthesis: "ADD A KEYWORD-MATCHED H1 HEADING —
        # CURRENTLY ABSENT" and "ADD A PLAIN-TEXT 'GET A FREE MARKETING
        # AUDIT' CTA BUTTON — NO CTA WAS FOUND DURING THE CRAWL". Both
        # phrases caught here.
        "h1":             ["no h1", "add a h1", "add an h1", "missing h1",
                           "add a keyword-matched h1", "no heading",
                           "currently absent", "h1 heading absent",
                           "add a homepage h1"],
        "cta":            ["no cta", "few cta", "add a cta", "add a button",
                           "missing cta", "no call-to-action",
                           "add a call-to-action", "few calls-to-action",
                           "no clear cta",
                           # Dave 2026-05-19 (The Folded Leaf HOLD): the
                           # bare "add a plain-text" token false-positived
                           # on a synthesis rec to "add a plain-text /about
                           # page and a plain-text /services page" — that's
                           # a legitimate page-creation rec, not a CTA
                           # violation. Replace bare match with CTA-context-
                           # specific variants so we only fire when the AI
                           # is actually recommending a CTA / button.
                           "add a plain-text cta",
                           "add a plain-text call-to-action",
                           "add a plain-text button",
                           "add a plain-text 'get",
                           "add a plain text cta",
                           "add plain-text cta",
                           "currently no cta"],
    }

    # Fields to scan — synthesis output where contradictions would show.
    scan_fields = [
        "executive_summary", "biggest_opportunity", "biggest_waste",
        "channel_recommendation", "content_strategy", "budget_recommendation",
        "competitive_positioning", "icp_alignment_verdict", "cover_topline",
    ]

    violations = []
    for sig in cv_set:
        phrases = forbidden_phrases.get(sig, [])
        if not phrases:
            continue
        for fld in scan_fields:
            txt = (ai.get(fld) or "").lower()
            if not txt:
                continue
            for phrase in phrases:
                if phrase in txt:
                    violations.append({
                        "signal":  sig,
                        "field":   fld,
                        "phrase":  phrase,
                        "snippet": txt[:200].replace("\n", " "),
                    })
                    break  # one hit per (signal, field) is enough
        # Also scan structured priority lists.
        for priorities_field in ("top_3_priorities", "90_day_action_plan"):
            for entry in (ai.get(priorities_field) or []):
                if not isinstance(entry, dict):
                    continue
                action = (entry.get("action") or "").lower()
                impact = (entry.get("impact") or entry.get("outcome") or "").lower()
                blob   = action + " || " + impact
                for phrase in phrases:
                    if phrase in blob:
                        violations.append({
                            "signal":  sig,
                            "field":   priorities_field,
                            "phrase":  phrase,
                            "snippet": blob[:200].replace("\n", " "),
                        })
                        break

    if not violations:
        log.info(
            "[STAGE4_VERIFY] OK — no contradictions vs cannot_verify=%s",
            sorted(cv_set),
        )
        return []

    # Log every violation in a greppable format.
    for v in violations:
        log.warning(
            "[STAGE4_VIOLATION] signal=%s field=%s phrase=%r snippet=%r",
            v["signal"], v["field"], v["phrase"], v["snippet"],
        )
    log.warning(
        "[STAGE4_VERIFY] %d violation(s) detected — synthesis recommended "
        "action on cannot_verify signal(s).",
        len(violations),
    )
    return violations


def _audit_signal_haystack(audit_data: dict) -> str:
    """
    Build an extra industry-classification signal from website audit data.

    Concatenates homepage title + meta_description + h1 text + first 5 page
    URLs (slugs are useful — '/wealth-management', '/cleaning-services').
    Used to re-classify clients whose intake fields gave 'Other' but whose
    website copy clearly identifies the category.
    """
    site = (audit_data or {}).get("website", {}) or {}
    homepage = site.get("homepage", {}) or {}
    pages = site.get("pages", []) or []

    parts = [
        homepage.get("title", "") or "",
        homepage.get("meta_description", "") or "",
        " ".join(homepage.get("h1_text", []) or []),
    ]
    for p in pages[:5]:
        url = p.get("url") if isinstance(p, dict) else (p if isinstance(p, str) else "")
        if url:
            parts.append(url)
    return " ".join(s for s in parts if s)


def build_config_from_parsed(parsed: dict) -> ClientConfig:
    """Convert the flat parsed-field dict into a ClientConfig."""

    client_name     = parsed.get("business_name", "Unknown Client")
    contact_email   = parsed.get("contact_email", "")
    phone           = parsed.get("phone", "")
    consent_raw     = parsed.get("marketing_consent", "no").lower()
    marketing_consent = consent_raw in ("yes", "true", "1", "on")

    # URL routing: detect Linktree vs website
    raw_url         = parsed.get("website_url", "")
    norm_url        = _normalise_url(raw_url) if raw_url else ""
    if "linktr.ee" in norm_url.lower():
        website_url  = ""
        linktree_url = norm_url
    else:
        website_url  = norm_url
        linktree_url = ""

    target_market   = parsed.get("target_market", "")
    client_industry, industry_category = _infer_industry(
        target_market, business_name=client_name, website_url=norm_url
    )

    budget          = _parse_budget(parsed.get("monthly_ad_budget", "0"))
    list_size       = int(_parse_budget(parsed.get("email_list_size", "0")))
    email_freq_raw  = parsed.get("email_frequency", "")
    email_freq, has_newsletter, has_email_mktg = _parse_email_freq(email_freq_raw)

    competitor_urls = _parse_competitor_urls(parsed.get("competitor_urls", ""))
    biggest_challenge = parsed.get("biggest_challenge", "")

    return ClientConfig(
        client_name               = client_name,
        contact_email             = contact_email,
        phone_number              = phone,
        marketing_consent         = marketing_consent,
        client_industry           = client_industry,
        industry_category         = industry_category,
        website_url               = website_url,
        linktree_url              = linktree_url,
        stated_target_market      = target_market,
        target_audience           = target_market,
        stated_icp_industry       = client_industry,
        primary_goal              = f"Generate leads from: {target_market[:80]}" if target_market else "Business growth",
        monthly_ad_budget         = budget,
        email_list_size           = list_size,
        email_send_frequency      = email_freq,
        has_active_newsletter     = has_newsletter,
        has_email_marketing       = has_email_mktg,
        competitor_urls           = competitor_urls,
        biggest_marketing_challenge = biggest_challenge,
        intake_completed          = True,
        agency_name               = "C.A.S.H. Report by GMG",
    )


# ══════════════════════════════════════════════════════════════════
#  SAFE AUDITOR WRAPPER
# ══════════════════════════════════════════════════════════════════

def _archive_report(pdf_path: str, client_name: str) -> str | None:
    """
    Copy a generated PDF to the permanent local archive:
      ~/Desktop/CASH GMG Audit/Client Reports/YYYY/MonthName/
    Returns the archive path on success, None on failure.
    """
    # Files are now saved directly to the monthly folder by _run_client_audit().
    if not pdf_path or not os.path.isfile(pdf_path):
        return None
    log.info("Report saved → %s", pdf_path)
    return pdf_path


def _safe_audit(label: str, fn, default: dict) -> dict:
    """
    Run an auditor callable, returning `default` (score=50 neutral) on
    any exception so a single auditor failure never kills the audit thread.
    """
    try:
        return fn()
    except Exception as exc:
        log.warning("Auditor [%s] failed — using neutral default. Error: %s", label, exc)
        return default


_NEUTRAL = {"score": 50, "grade": "C", "issues": [], "strengths": []}


def _safe_audit_timed(label: str, fn, default: dict) -> tuple:
    """Run an auditor, return (result, elapsed_seconds). Falls back to default on error."""
    t0 = time.time()
    try:
        result = fn()
    except Exception as exc:
        log.warning("Auditor [%s] failed — using neutral default. Error: %s", label, exc)
        result = default
    elapsed = round(time.time() - t0, 2)
    log.info("TIMING  %-20s  %.2fs", label, elapsed)
    return result, elapsed


def _data_confidence_check(
    config: ClientConfig,
    audit_data: dict,
    channel_data: dict,
) -> dict:
    """
    Post-Phase-3 data quality gate. Runs before AI synthesis and PDF generation.

    1. Cross-checks contradictions between data sources and corrects them in-place.
    2. Computes confidence scores: website, social, seo.
    3. Returns hold_report=True if minimum data threshold not met.
    4. Logs confidence summary.
    """
    li_data = channel_data.get("linkedin", {})
    yt_data = channel_data.get("youtube", {})
    fb_data = channel_data.get("facebook", {})
    ig_data = channel_data.get("instagram", {})

    seo_cs  = audit_data.get("seo", {}).get("crawl_signals", {})
    seo_vs  = seo_cs.get("validation_states", {})
    web_hp  = audit_data.get("website", {}).get("homepage", {})
    web_vs  = web_hp.get("validation_states", {}) if web_hp else {}

    corrections = []

    # ── 1a. Title/H1/meta/schema: GEO may still have stale false flags ───────
    _signal_issue_patterns = {
        "title":  ["missing title tag", "title could not be validated",
                   "no title tag found"],
        "meta":   ["missing meta description", "no meta description"],
        "h1":     ["no h1 heading found", "no h1 tag"],
        "schema": ["no structured data found", "no structured data"],
    }
    for sig, patterns in _signal_issue_patterns.items():
        if seo_vs.get(sig) == "found_rendered":
            geo_issues = audit_data.get("geo", {}).get("issues", [])
            cleaned = [i for i in geo_issues
                       if not any(p in i.lower() for p in patterns)]
            if len(cleaned) < len(geo_issues):
                audit_data["geo"]["issues"] = cleaned
                msg = f"GEO: removed false '{sig}' issue (JS renderer confirmed found_rendered)"
                corrections.append(msg)
                log.info("Data confidence correction: %s", msg)

    # ── 1b. YouTube: API confirmed videos but freshness shows Inactive ────────
    yt_recent = yt_data.get("videos_last_30_days", 0) or 0
    yt_ppw    = yt_data.get("posts_per_week")
    yt_days   = yt_data.get("days_since_last_post")
    if yt_recent > 0:
        fresh_channels = audit_data.get("freshness", {}).get("channels", {})
        for yt_key in ("YouTube", "youtube"):
            if yt_key in fresh_channels:
                fresh_yt = fresh_channels[yt_key]
                old_status = fresh_yt.get("status", "")
                if old_status in ("dead", "unknown", "unknown_inactive", "api_blocked"):
                    fresh_yt["status"] = "fresh" if yt_recent >= 4 else "recent"
                    if yt_ppw is not None:
                        fresh_yt["posts_per_week"] = yt_ppw
                    if yt_days is not None:
                        fresh_yt["days_since_last_post"] = yt_days
                    msg = (f"YouTube freshness corrected: {yt_recent} videos/30d → "
                           f"was={old_status!r} now={fresh_yt['status']!r}")
                    corrections.append(msg)
                    log.info("Data confidence correction: %s", msg)

    # ── 1c. LinkedIn >500 followers but section reports no social presence ─────
    li_followers = li_data.get("followers", 0) or 0
    if li_followers > 500:
        absence_patterns = [
            "no social presence", "no linkedin", "not active on linkedin",
            "no social media", "no social channels",
        ]
        for section in ("funnel", "icp", "brand"):
            issues  = audit_data.get(section, {}).get("issues", [])
            cleaned = [i for i in issues
                       if not any(p in i.lower() for p in absence_patterns)]
            if len(cleaned) < len(issues):
                audit_data[section]["issues"] = cleaned
                msg = (f"{section}: removed false 'no social' issue "
                       f"(LinkedIn has {li_followers:,} followers)")
                corrections.append(msg)
                log.info("Data confidence correction: %s", msg)

    # ── 2. Confidence scores ──────────────────────────────────────────────────
    # Website: weighted % of homepage signals verified by JS renderer vs static
    _signals = ("title", "meta", "h1", "schema", "og", "canonical", "viewport")
    found_rendered = sum(1 for s in _signals if web_vs.get(s) == "found_rendered")
    found_static   = sum(1 for s in _signals if web_vs.get(s) == "found")
    website_conf   = round((found_rendered * 1.0 + found_static * 0.7)
                           / len(_signals) * 100)

    # Social: % of active platforms with live API/scrape data (not neutral default)
    live = 0
    total_platforms = max(len(config.active_social_channels), 1)
    if "LinkedIn"  in config.active_social_channels and li_data.get("followers") is not None:
        live += 1
    if "YouTube"   in config.active_social_channels and yt_data.get("data_source") == "youtube_api_v3":
        live += 1
    if "Facebook"  in config.active_social_channels and fb_data.get("data_source") == "meta_graph_api":
        live += 1
    if "Instagram" in config.active_social_channels and ig_data.get("data_source") == "meta_graph_api":
        live += 1
    social_conf = round(live / total_platforms * 100)

    # SEO: PageSpeed API connected + Playwright render quality
    seo_method = audit_data.get("seo", {}).get("method", "")
    if seo_method == "pagespeed+crawl":
        seo_conf = min(100, 80 + found_rendered * 4)
    elif seo_cs.get("title"):
        seo_conf = 60
    else:
        seo_conf = 20

    log.info("Data confidence: website=%d%%  social=%d%%  seo=%d%%",
             website_conf, social_conf, seo_conf)
    if corrections:
        log.info("Data confidence corrections applied (%d): %s",
                 len(corrections), " | ".join(corrections))

    # ── 3. Minimum data threshold ─────────────────────────────────────────────
    web_failed  = audit_data.get("website", {}).get("pages_crawled", 0) == 0
    li_missing  = li_data.get("followers") is None
    yt_missing  = yt_data.get("data_source") != "youtube_api_v3"
    hold_report = web_failed and li_missing and yt_missing
    hold_reason = None
    if hold_report:
        hold_reason = (
            "Website scrape returned 0 pages, LinkedIn followers unavailable, "
            "and YouTube API unavailable. Cannot generate a reliable report."
        )
        log.error(
            "HOLD REPORT — %s (%s): %s",
            config.client_name, config.website_url, hold_reason
        )

    # ── 4 & 5. Confidence metadata + low-confidence notes ────────────────────
    notes = {}
    if website_conf < 50:
        notes["website"] = (
            "Note: Some data points could not be fully verified for this section"
        )
    if social_conf < 50:
        notes["social"] = (
            "Note: Some data points could not be fully verified for this section"
        )
    if seo_conf < 50:
        notes["seo"] = (
            "Note: Some data points could not be fully verified for this section"
        )

    return {
        "website":     website_conf,
        "social":      social_conf,
        "seo":         seo_conf,
        "corrections": corrections,
        "hold_report": hold_report,
        "hold_reason": hold_reason,
        "notes":       notes,
    }



def _to_number(value, cast=float):
    if value in (None, ""):
        return None
    try:
        return cast(float(str(value).strip())) if cast is int else cast(str(value).strip())
    except Exception:
        try:
            return cast(float(value)) if cast is int else cast(value)
        except Exception:
            return None


def _apply_manual_submission_data(config: ClientConfig, manual_research: dict) -> dict:
    """Inject manual social metrics into the channel-data skeleton used by downstream auditors."""
    channel_data = _build_base_channel_data(config.website_url or config.linktree_url or "")
    defaults = _submission_manual_defaults()
    social = (manual_research or {}).get("social") or defaults["social"]

    field_map = {
        "linkedin_url": ("linkedin", "linkedin_url", "followers"),
        "instagram_handle": ("instagram", "instagram_handle", "followers"),
        "facebook_page_url": ("facebook", "facebook_page_url", "followers"),
        "youtube_channel_url": ("youtube", "youtube_channel_url", "subscriber_count"),
        "tiktok_handle": ("tiktok", "tiktok_handle", "followers"),
        "twitter_handle": ("twitter", "twitter_handle", "followers"),
        "discord_url": ("discord", "discord_url", "members"),
    }
    for config_key, raw_value in social.items():
        if config_key in field_map and raw_value:
            setattr(config, config_key, str(raw_value).strip())

    metrics_map = {
        "linkedin": (config.linkedin_url, "linkedin_followers", "linkedin_posts_per_week", "linkedin_days_since_last_post"),
        "instagram": (config.instagram_handle, "instagram_followers", "instagram_posts_per_week", "instagram_days_since_last_post"),
        "facebook": (config.facebook_page_url, "facebook_followers", "facebook_posts_per_week", "facebook_days_since_last_post"),
        "youtube": (config.youtube_channel_url, "youtube_followers", "youtube_posts_per_week", "youtube_days_since_last_post"),
        "tiktok": (config.tiktok_handle, "tiktok_followers", "tiktok_posts_per_week", "tiktok_days_since_last_post"),
        "twitter": (config.twitter_handle, "twitter_followers", "twitter_posts_per_week", "twitter_days_since_last_post"),
    }
    for slot, (identity, followers_key, ppw_key, days_key) in metrics_map.items():
        if not identity:
            continue
        channel_data[slot]["data_source"] = "manual_research"
        channel_data[slot]["is_active"] = True
        if slot == "youtube":
            subs = _to_number(social.get(followers_key), int)
            if subs is not None:
                channel_data[slot]["subscriber_count"] = subs
        else:
            followers = _to_number(social.get(followers_key), int)
            if followers is not None:
                channel_data[slot]["followers"] = followers
        ppw = _to_number(social.get(ppw_key), float)
        if ppw is not None:
            channel_data[slot]["posts_per_week"] = ppw
        days = _to_number(social.get(days_key), int)
        if days is not None:
            channel_data[slot]["days_since_last_post"] = days

    return channel_data


# ══════════════════════════════════════════════════════════════════
#  CORE AUDIT RUNNER  (generalized — works for any client)
# ══════════════════════════════════════════════════════════════════

def _run_client_audit(config: ClientConfig, rl: RateLimiter,
                      contact_email: str, website_url: str,
                      ip_address: str | None,
                      submission_id: int | None = None):
    """
    Full CASH audit for a client config built from Typeform intake.
    Runs in a background thread — never called synchronously from Flask.

    Pipeline (with timing):
      Phase 1 : Social data collection — Linktree, LinkedIn, YouTube, Meta (sequential)
      Phase 2 : Website + SEO + GBP + Analytics in PARALLEL
      Phase 3 : GEO (needs SEO output), then Social/Brand/Funnel/ICP/Freshness/
                Content/Competitor all in PARALLEL
      Phase 4 : AI synthesis → PDF → DOCX → Report email (single email, PDF attached)
    """
    audit_wall_start = time.time()
    name = config.client_name
    audit_started_at = datetime.utcnow().isoformat(timespec="seconds") + "Z"
    log.info("=== AUDIT START: %s  [%s] ===", name, audit_started_at)

    manual_mode = getattr(config, "audit_source", "") == "manual_submission"

    # ── Channel data skeleton ─────────────────────────────────────
    if manual_mode:
        channel_data = config.preloaded_channel_data or _build_base_channel_data(config.website_url or config.linktree_url or "")
    else:
        channel_data = _build_base_channel_data(config.website_url or config.linktree_url or "")
    config.preloaded_channel_data = channel_data

    audit_data: dict = {
        # Per Dave 2026-05-07: surface the crawl timestamp on the PDF cover
        # so clients know exactly when the data was collected and can
        # interpret performance scores accordingly. Reads ISO-8601 UTC.
        "audit_started_at": audit_started_at,
    }

    # ══ Phase 1: Social data collection (sequential — each step ══
    #             feeds into channel_data used by later auditors)   ══
    phase1_start = time.time()

    # ── 1a. Linktree / website social scrape ─────────────────────
    linktree_data = {}
    if config.linktree_url and not manual_mode:
        log.info("Scraping Linktree: %s", config.linktree_url)
        _t = time.time()
        linktree_data = LinktreeScraper(config.linktree_url).scrape()
        log.info("TIMING  linktree_scrape         %.2fs", time.time() - _t)
        log.info("Linktree scrape_status=%s  platforms=%s",
                 linktree_data.get("scrape_status"),
                 linktree_data.get("platforms_found"))
        if linktree_data.get("data_verified") and \
           linktree_data.get("classified_links"):
            from intake.questionnaire import _classified_to_platforms
            plat_data = _classified_to_platforms(
                linktree_data["classified_links"])
            if plat_data.get("linkedin_url"):
                config.linkedin_url = plat_data["linkedin_url"]
            if plat_data.get("instagram_handle"):
                config.instagram_handle = plat_data["instagram_handle"]
            if plat_data.get("youtube_channel_url"):
                config.youtube_channel_url = plat_data["youtube_channel_url"]
            if plat_data.get("facebook_page_url"):
                config.facebook_page_url = plat_data["facebook_page_url"]
            if plat_data.get("tiktok_handle"):
                config.tiktok_handle = plat_data["tiktok_handle"]
            if plat_data.get("twitter_handle"):
                config.twitter_handle = plat_data["twitter_handle"]
            if plat_data.get("discord_url"):
                config.discord_url = plat_data["discord_url"]
            if not config.website_url:
                config.website_url = plat_data.get(
                    "_website_from_linktree", "") or config.website_url
    elif config.website_url and not manual_mode:
        log.info("Scraping website socials: %s", config.website_url)
        _t = time.time()
        from intake.questionnaire import _scrape_website_socials, _classified_to_platforms
        classified = _scrape_website_socials(config.website_url)
        log.info("TIMING  website_socials_scrape  %.2fs", time.time() - _t)
        if classified:
            platforms   = list(classified.keys())
            plat_data   = _classified_to_platforms(classified)
            if plat_data.get("linkedin_url"):
                config.linkedin_url = plat_data["linkedin_url"]
            if plat_data.get("instagram_handle"):
                config.instagram_handle = plat_data["instagram_handle"]
            if plat_data.get("youtube_channel_url"):
                config.youtube_channel_url = plat_data["youtube_channel_url"]
            if plat_data.get("facebook_page_url"):
                config.facebook_page_url = plat_data["facebook_page_url"]
            if plat_data.get("tiktok_handle"):
                config.tiktok_handle = plat_data["tiktok_handle"]
            if plat_data.get("twitter_handle"):
                config.twitter_handle = plat_data["twitter_handle"]
            if plat_data.get("discord_url"):
                config.discord_url = plat_data["discord_url"]

            # Per Dave 2026-05-11: when the website footer surfaces a
            # Linktree URL, chain into LinktreeScraper so we pull the
            # actual bio + any extra platforms only the Linktree page
            # lists. Without this chain, the bio stays empty and the
            # "no bio detected" finding ships even when the operator
            # has a real, content-rich Linktree their visitors see.
            _wf_linktree_url = plat_data.get("linktree_url", "")
            if _wf_linktree_url:
                log.info(
                    "Website footer surfaced Linktree URL — chaining "
                    "to LinktreeScraper: %s", _wf_linktree_url,
                )
                config.linktree_url = _wf_linktree_url
                try:
                    _t = time.time()
                    _lt_data = LinktreeScraper(_wf_linktree_url).scrape()
                    log.info("TIMING  linktree_chain_scrape %.2fs", time.time() - _t)
                    if _lt_data.get("data_verified") and _lt_data.get("classified_links"):
                        # Merge — Linktree wins for bio + adds any extra
                        # platforms it lists that the website footer
                        # didn't expose.
                        _lt_plat = _classified_to_platforms(
                            _lt_data["classified_links"]
                        )
                        for _attr, _val in _lt_plat.items():
                            if _val and not getattr(config, _attr, None):
                                setattr(config, _attr, _val)
                        linktree_data = _lt_data
                        # Preserve the website-scrape signal too —
                        # platforms_found should reflect the union.
                        linktree_data["platforms_found"] = sorted(set(
                            (linktree_data.get("platforms_found") or [])
                            + list(classified.keys())
                        ))
                        linktree_data["scrape_status"] = (
                            "ok_linktree_chained_from_website"
                        )
                except Exception as _exc:
                    log.warning(
                        "Linktree chain-scrape failed: %s — falling back "
                        "to website footer scrape only", _exc,
                    )

            if not linktree_data:
                linktree_data = {
                    "source_url":      config.website_url,
                    "profile_name":    name,
                    "bio":             "",
                    "classified_links": classified,
                    "platforms_found": platforms,
                    "data_verified":   True,
                    "scrape_status":   "ok_website_fallback",
                }
            log.info("Website socials found: %s", platforms)

    if not linktree_data:
        linktree_data = {
            "source_url":      "",
            "profile_name":    name,
            "bio":             "",
            "classified_links": {},
            "platforms_found": [],
            "data_verified":   False,
            "scrape_status":   "no_url",
        }
    audit_data["linktree"] = linktree_data

    # ── 1a-bis. Google profile fallback ──────────────────────────
    # If the site/footer misses a major social profile, do one best-effort
    # Google lookup so the rest of the audit treats it as a known channel.
    # This only helps discovery; social metrics still come from first-party
    # sources or manual dashboard entry. Fails silently and never penalises.
    if not manual_mode:
        try:
            from auditors import google_lookup
            _t = time.time()
            _populated = google_lookup.discover_missing_socials(
                config.client_name or name or "",
                config,
                platforms=["linkedin", "facebook", "instagram"],
            )
            log.info("TIMING  google_profile_lookup  %.2fs  populated=%s",
                     time.time() - _t, list(_populated.keys()))
            # If Google surfaced new socials, fold them into linktree_data so
            # downstream "Where Your Brand Lives" / Audience strengths reflect
            # the Google-discovered presence.
            for plat, url in _populated.items():
                classified = linktree_data.setdefault("classified_links", {})
                classified.setdefault(plat, []).append(url)
                if plat not in linktree_data.get("platforms_found", []):
                    linktree_data.setdefault("platforms_found", []).append(plat)
        except Exception as exc:
            log.warning("google_profile_lookup failed silently: %s", exc)

    # ── 1b. LinkedIn scrape ───────────────────────────────────────
    if config.linkedin_url and not manual_mode:
        log.info("Scraping LinkedIn: %s", config.linkedin_url)
        _t = time.time()
        li_data = _li_scraper.scrape(config.linkedin_url)
        log.info("TIMING  linkedin_scrape         %.2fs", time.time() - _t)
        src = li_data.get("data_source", "unknown")
        if src == "linkedin_html":
            for key in ("followers", "posts_per_week", "days_since_last_post",
                        "content_topics", "post_themes", "services_listed"):
                if li_data.get(key) is not None:
                    channel_data["linkedin"][key] = li_data[key]
            channel_data["linkedin"]["is_active"] = True
            channel_data["linkedin"]["data_source"] = src
            log.info("LinkedIn: followers=%s ppw=%s", li_data.get("followers"), li_data.get("posts_per_week"))
        elif src != "scrape_failed":
            # proxycurl, linkedin_reachable, linkedin_reachable_fallback —
            # page was reachable; copy whatever data is available and preserve
            # data_source so PDF/DOCX generators can render the fallback narrative.
            for key in ("followers", "company_size", "founded_year", "employee_count"):
                if li_data.get(key) is not None:
                    channel_data["linkedin"][key] = li_data[key]
            # fallback = page existed but activity unverifiable; None matches the
            # "unknown" convention and avoids a false-positive in freshness scoring.
            channel_data["linkedin"]["is_active"] = None if src == "linkedin_reachable_fallback" else True
            channel_data["linkedin"]["data_source"] = src
            log.info("LinkedIn scrape returned source=%s followers=%s", src, li_data.get("followers"))
        else:
            log.info("LinkedIn scrape returned source=%s", src)


    # ── 1c. YouTube ───────────────────────────────────────────────
    if config.youtube_channel_url and not manual_mode:
        yt_key = os.environ.get("YOUTUBE_API_KEY", "")
        if yt_key:
            log.info("Fetching YouTube data...")
            log.info("YouTube channel URL → %s  (key_len=%s)", config.youtube_channel_url, len(yt_key))
            _t = time.time()
            from auditors.youtube_api import YouTubeAuditor
            yt = YouTubeAuditor(config.youtube_channel_url, yt_key).fetch()
            log.info("TIMING  youtube_api             %.2fs", time.time() - _t)
            if yt.get("data_source") == "youtube_api_v3":
                for key in ("posts_per_week", "days_since_last_post", "is_active",
                            "subscriber_count", "total_video_count", "videos_last_30_days",
                            "avg_views_per_video", "total_view_count", "data_source"):
                    if yt.get(key) is not None:
                        channel_data["youtube"][key] = yt[key]
                # Alias for FunnelAuditor compatibility
                channel_data["youtube"]["recent_video_count"] = yt.get("videos_last_30_days", 0) or 0
                log.info("YouTube: subscribers=%s  total_videos=%s  videos_last_30=%s  ppw=%s",
                         yt.get("subscriber_count"), yt.get("total_video_count"),
                         yt.get("videos_last_30_days"), yt.get("posts_per_week"))
            else:
                log.warning("YouTube API failed: raw_url=%s  error=%r  source=%s",
                            config.youtube_channel_url, yt.get("error"), yt.get("data_source"))
        else:
            log.warning("YouTube: YOUTUBE_API_KEY not set — channel scored at 50 neutral")


    # ── 1d. Meta Graph API ────────────────────────────────────────
    meta_app_id = os.environ.get("META_APP_ID", "")
    meta_secret = os.environ.get("META_APP_SECRET", "")
    meta_pg_tok = os.environ.get("META_PAGE_ACCESS_TOKEN", "").strip()
    if meta_app_id and meta_secret and not manual_mode:
        log.info("Fetching Meta API data...")
        _t = time.time()
        fb_page = ""
        if config.facebook_page_url:
            m = re.search(r"facebook\.com/([^/?#]+)", config.facebook_page_url, re.I)
            if m:
                fb_page = m.group(1)
        meta_result = MetaAuditor(
            app_id=meta_app_id, app_secret=meta_secret,
            facebook_page_id=fb_page,
            instagram_handle=config.instagram_handle,
            page_access_token=meta_pg_tok,
        ).fetch()
        log.info("TIMING  meta_api                %.2fs", time.time() - _t)
        log.info("Meta: facebook_page_id=%r  instagram=%r  page_token=%s",
                 fb_page, config.instagram_handle, "set" if meta_pg_tok else "NOT SET")
        fb = meta_result.get("facebook", {})
        ig = meta_result.get("instagram", {})
        if fb.get("data_source") == "meta_graph_api":
            for key in ("followers", "posts_per_week", "days_since_last_post",
                        "engagement_rate", "reach_28d", "engagements_28d"):
                if fb.get(key) is not None:
                    channel_data["facebook"][key] = fb[key]
            channel_data["facebook"]["is_active"] = True
            log.info("Facebook: followers=%s  ppw=%s  engagement_rate=%s",
                     fb.get("followers"), fb.get("posts_per_week"), fb.get("engagement_rate"))
        else:
            log.warning("Facebook API failed: source=%s  error=%r  page_id=%r",
                        fb.get("data_source"), fb.get("error"), fb_page)
        if ig.get("data_source") == "meta_graph_api":
            for key in ("followers", "posts_per_week", "days_since_last_post",
                        "engagement_rate", "media_count"):
                if ig.get(key) is not None:
                    channel_data["instagram"][key] = ig[key]
            channel_data["instagram"]["is_active"] = True
            log.info("Instagram: followers=%s  ppw=%s",
                     ig.get("followers"), ig.get("posts_per_week"))
        else:
            log.warning("Instagram API failed: source=%s  error=%r  handle=%r",
                        ig.get("data_source"), ig.get("error"), config.instagram_handle)
        audit_data["meta"] = meta_result

    # ── 1e. Manual-only social workflow ────────────────────────────
    # Third-party social enrichment has been removed. For platforms without
    # first-party data sources, social metrics should be entered manually in
    # the submission dashboard before report generation.
    if not manual_mode:
        log.info("Manual social workflow active — no social fallback scrapers will run")

    # ══ Phase 2: Website + SEO + GBP + Analytics in PARALLEL ══════
    #   These all need only the URL / config — no cross-dependencies.
    #   SEO is the bottleneck (PageSpeed mobile+desktop, now parallel).
    phase2_start = time.time()

    target_url = config.website_url
    if not target_url and linktree_data.get("website_url"):
        target_url = linktree_data["website_url"]
    if not target_url:
        target_url = ""

    pagespeed_key = os.environ.get("PAGESPEED_API_KEY", "")
    places_key    = os.environ.get("GOOGLE_PLACES_API_KEY", pagespeed_key)
    ga_prop       = os.environ.get("GOOGLE_ANALYTICS_PROPERTY_ID", "")
    ga_sa         = os.environ.get("GOOGLE_SERVICE_ACCOUNT_JSON_PATH", "")
    if ga_sa and not os.path.isfile(ga_sa):
        log.warning("GA service account file not found at %r — skipping GA (score=50)", ga_sa)
        ga_sa = ""

    _ga_neutral = {
        "score": 50, "grade": "C", "data_source": "not_available",
        "note": "Google Analytics unavailable — score set to neutral.",
        "monthly_visitors": None, "traffic_trend_pct": None,
        "traffic_trend_label": "—", "bounce_rate_pct": None,
        "avg_session_duration": "—", "top_traffic_sources": [],
        "top_landing_pages": [], "issues": [], "strengths": [],
    }

    if target_url:
        log.info("Phase 2: launching Website + SEO + GBP + Analytics in parallel...")
        with concurrent.futures.ThreadPoolExecutor(max_workers=4) as ex:
            fut_web = ex.submit(_safe_audit_timed, "website",
                                lambda: WebsiteAuditor(target_url, max_pages=5).run(), _NEUTRAL)
            fut_seo = ex.submit(_safe_audit_timed, "seo",
                                lambda: SEOAuditor(target_url, api_key=pagespeed_key).run(), _NEUTRAL)
            _pinned_place_id = get_gbp_place_id(target_url)
            if _pinned_place_id:
                log.info("GBP: using pinned placeId=%r for %r", _pinned_place_id, name)
            fut_gbp = ex.submit(_safe_audit_timed, "gbp",
                                lambda: GBPAuditor(business_name=name, website_url=target_url,
                                                   api_key=places_key,
                                                   pinned_place_id=_pinned_place_id).run(), _NEUTRAL)
            fut_ga  = ex.submit(_safe_audit_timed, "analytics",
                                lambda: AnalyticsAuditor(property_id=ga_prop,
                                                         service_account_json_path=ga_sa).run(),
                                _ga_neutral)
            audit_data["website"],    _ = fut_web.result()
            audit_data["seo"],        _ = fut_seo.result()
            audit_data["gbp"],        _ = fut_gbp.result()
            audit_data["analytics"],  _ = fut_ga.result()

        # ── JS render override: SEO Playwright results → Website static results ─
        # When SEO's Playwright renderer confirms a signal as "found_rendered",
        # suppress the corresponding false-positive issues from the static scrape
        # and update validation_states so GEO + report generators see correct values.
        seo_cs   = audit_data["seo"].get("crawl_signals", {})
        seo_vs   = seo_cs.get("validation_states", {})
        upgraded = [k for k, v in seo_vs.items() if v == "found_rendered"]

        if upgraded:
            web_hp = audit_data["website"].get("homepage", {})
            web_vs = web_hp.get("validation_states", {})

            # Issue strings to remove when JS render confirms the signal is present
            _suppress = {
                "title":     ["missing title tag", "title could not be validated"],
                "meta":      ["Missing meta description", "Meta description could not be validated"],
                "h1":        ["No H1 heading found", "H1 heading could not be validated"],
                "schema":    ["No structured data found", "Structured data could not be validated"],
                "og":        [],
                "canonical": [],
            }
            for sig in upgraded:
                if sig in _suppress:
                    web_vs[sig] = "found_rendered"
                    patterns = _suppress[sig]
                    if patterns:
                        audit_data["website"]["issues"] = [
                            i for i in audit_data["website"].get("issues", [])
                            if not any(p in i for p in patterns)
                        ]
                    log.info("JS render override: signal=%r → found_rendered, false flag suppressed", sig)

            # Copy rendered field values from SEO crawl_signals into website homepage
            _field_map = {
                "title":     "title",
                "meta":      "meta_description",
                "h1":        "h1s",
                "schema":    "schema_types",
                "og":        "has_og_tags",
                "canonical": "canonical_url",
            }
            for sig, field in _field_map.items():
                if sig in upgraded and field in seo_cs:
                    web_hp[field] = seo_cs[field]

            # Viewport: not tracked by SEO render — suppress false flag on JS-platform sites
            # when renderer successfully found other signals (proving JS execution worked)
            platform = (audit_data["website"].get("platform") or
                        audit_data["seo"].get("platform") or "").lower()
            if web_vs.get("viewport") == "missing" and platform in ("wix", "squarespace", "webflow", "spa"):
                web_vs["viewport"] = "found_rendered"
                audit_data["website"]["issues"] = [
                    i for i in audit_data["website"].get("issues", [])
                    if "viewport" not in i.lower()
                ]
                log.info("JS render override: viewport suppressed for platform=%r", platform)

            log.info("JS render override complete: upgraded=%s  platform=%r", upgraded, platform)

        # ── Stage 2 v4 — Cross-auditor contradiction reconciliation ──
        # Awake Tech 2026-05-14: SEO auditor reported "🔴 No H1 tag" while
        # Website auditor reported "✓ Single H1 tag" — same audit, same
        # signal, opposite verdicts both labeled VERIFIED in the PDF.
        # Stage 4 only catches synthesis-vs-cannot_verify contradictions
        # and can't see cross-auditor disagreements where both auditors
        # were confident.
        #
        # When two auditors disagree on the same signal (one says
        # "missing", the other says "found" or "found_rendered") we don't
        # actually know which is right — promote the signal to cannot_verify
        # so the UNMEASURED-SIGNAL DIRECTIVE applies during synthesis, and
        # replace both auditors' contradicting findings with a single
        # "🔵 verify manually" entry so the report surfaces the uncertainty
        # instead of presenting both verdicts as fact.
        _cross_auditor_signals = ("h1", "title", "meta", "schema",
                                  "canonical", "og")
        _cross_auditor_unverified: set = set()
        _web_vs_now = ((audit_data.get("website") or {}).get("homepage") or {}).get(
            "validation_states"
        ) or {}
        _seo_vs_now = ((audit_data.get("seo") or {}).get("crawl_signals") or {}).get(
            "validation_states"
        ) or {}
        _FOUND   = ("found", "found_rendered")
        _MISSING = ("missing",)

        for _sig in _cross_auditor_signals:
            _wv = _web_vs_now.get(_sig)
            _sv = _seo_vs_now.get(_sig)
            if ((_wv in _FOUND   and _sv in _MISSING) or
                (_wv in _MISSING and _sv in _FOUND)):
                _cross_auditor_unverified.add(_sig)
                log.warning(
                    "[CROSS_AUDITOR_CONTRADICTION] signal=%r  website=%r  "
                    "seo=%r — promoting to cannot_verify",
                    _sig, _wv, _sv,
                )
                # Demote both validation_states to "unable" so downstream
                # readers don't see contradicting "found" / "missing".
                _web_vs_now[_sig] = "unable"
                _seo_vs_now[_sig] = "unable"

        if _cross_auditor_unverified:
            # Phrases that identify the contradicting findings inside each
            # auditor's issues/strengths lists. Lowercase-substring match.
            _sig_phrases = {
                "h1":        ("h1", "heading found", "heading absent"),
                "title":     ("title tag", "page title", "title length"),
                "meta":      ("meta description",),
                "schema":    ("structured data", "schema markup"),
                "canonical": ("canonical",),
                "og":        ("og:", "open graph"),
            }
            _sig_label = {
                "h1":        "H1 heading",
                "title":     "page title",
                "meta":      "meta description",
                "schema":    "structured data",
                "canonical": "canonical tag",
                "og":        "Open Graph tags",
            }
            for _sig in _cross_auditor_unverified:
                _patterns = _sig_phrases.get(_sig, (_sig,))
                # Strip contradicting findings from BOTH auditors so neither
                # section in the PDF asserts a verdict the other contradicts.
                for _block_key in ("website", "seo"):
                    _blk = audit_data.get(_block_key) or {}
                    for _list_key in ("issues", "strengths"):
                        _lst = _blk.get(_list_key) or []
                        _blk[_list_key] = [
                            s for s in _lst
                            if not any(p in str(s).lower() for p in _patterns)
                        ]
                    audit_data[_block_key] = _blk
                # Insert one "verify manually" entry into the SEO issues
                # list — keeps it grouped with the SEO Health section in the
                # PDF. The 🔵 prefix renders as UNVERIFIED in pdf_generator.
                audit_data.setdefault("seo", {}).setdefault("issues", []).append(
                    f"🔵 {_sig_label.get(_sig, _sig)} detection inconclusive — "
                    f"our two automated checks disagreed. Verify manually in "
                    f"page source or with a tool like Screaming Frog before "
                    f"acting on this finding."
                )
            log.info(
                "Cross-auditor contradictions resolved: %s — promoted to "
                "cannot_verify and replaced contradicting findings",
                sorted(_cross_auditor_unverified),
            )

        _merge_website_data(channel_data, audit_data["website"])

        # ── Stage 2 sync: mirror cannot_verify_signals onto audit_data ──
        # Long-standing data-flow gap: _merge_website_data writes
        # cannot_verify_signals onto channel_data["website"] (read by
        # Phase-3 auditors like funnel / aeo via config.preloaded_channel_data)
        # but the AI synthesis prompt + Stage 4 verification both read
        # audit_data["website"]["cannot_verify_signals"]. Without this
        # mirror, the UNMEASURED SIGNALS list in the synthesis prompt was
        # always empty and Stage 4 had no signals to scan against. Also
        # union in any cross-auditor unverified signals detected above.
        _cd_cv = (channel_data.get("website") or {}).get(
            "cannot_verify_signals"
        ) or set()
        if isinstance(_cd_cv, list):
            _cd_cv = set(_cd_cv)
        _merged_cv = set(_cd_cv) | _cross_auditor_unverified
        if _merged_cv:
            channel_data["website"]["cannot_verify_signals"] = _merged_cv
            audit_data["website"]["cannot_verify_signals"]   = _merged_cv
            log.info(
                "cannot_verify mirrored to audit_data + cross-auditor "
                "union: %s",
                sorted(_merged_cv),
            )

        # GBP signal upgrade — re-scan all crawled pages for review
        # CTAs, Maps links, Maps embeds, phone, address, schema. The original
        # GBPAuditor only checks the homepage and one heuristic secondary
        # path; sites with custom slugs (Swift Profit Systems' /about-elliot,
        # 2026-05-06) leave review CTAs on pages it never visits and the
        # report falsely calls them missing. This pass piggy-backs on data
        # already on disk — no new HTTP requests.
        try:
            from auditors.gbp_auditor import upgrade_with_pages as _gbp_upgrade
            _t = time.time()
            _pages = audit_data["website"].get("pages", []) or []
            audit_data["gbp"] = _gbp_upgrade(
                audit_data.get("gbp", {}) or {},
                _pages,
                business_name=config.client_name or "",
            )
            log.info(
                "GBP signal upgrade: pages_scanned=%d  score=%s  "
                "review_cta=%s  maps_link=%s  phone=%s",
                audit_data["gbp"].get("pages_rescanned", 0),
                audit_data["gbp"].get("score"),
                bool(audit_data["gbp"].get("score_breakdown", {})
                                            .get("reviews_promoted")),
                bool(audit_data["gbp"].get("place_url")),
                audit_data["gbp"].get("phone") or "—",
            )
            log.info("TIMING  gbp_upgrade            %.2fs", time.time() - _t)
        except Exception as exc:
            log.warning("GBP signal upgrade failed: %s — keeping homepage-only result", exc)

        # Push 6 Stage 1 — re-classify industry using audit-time SEO signals
        # when intake-time inference fell to 'Other'. Homepage title, meta, h1,
        # and page slugs often carry clear category cues (e.g. 'Strategic
        # Marketing Solutions | GMG' resolves to Agency & Consulting) that
        # generic business names + URLs miss.
        if (config.industry_category or "Other") == "Other":
            _extra = _audit_signal_haystack(audit_data)
            if _extra:
                _new_industry, _new_category = _infer_industry(
                    config.stated_target_market or "",
                    business_name=config.client_name or "",
                    website_url=config.website_url or "",
                    extra_signal=_extra,
                )
                if _new_category != "Other":
                    log.info(
                        "Industry reclassified post-audit via SEO signals: "
                        "'%s' / '%s' → '%s' / '%s' (extra_signal=%r)",
                        config.client_industry, config.industry_category,
                        _new_industry, _new_category, _extra[:120],
                    )
                    config.client_industry   = _new_industry
                    config.industry_category = _new_category

        # GEO depends on SEO output — runs after Phase 2 completes
        _t = time.time()
        audit_data["geo"], _ = _safe_audit_timed(
            "geo", lambda: GEOAuditor(config, audit_data.get("seo", {})).run(), _NEUTRAL)
        log.info("TIMING  geo_after_seo           %.2fs", time.time() - _t)

        # AEO — third Visibility Score pillar (Phase 2 AEO Part 1 scaffold).
        # Currently returns 50/100 neutral across all six categories until
        # Part 2 wires real detection. Cheap to call (no LLM, no I/O).
        _t = time.time()
        audit_data["aeo"], _ = _safe_audit_timed(
            "aeo", lambda: AEOAuditor(config, audit_data).run(), _NEUTRAL)
        log.info("TIMING  aeo_after_geo           %.2fs", time.time() - _t)
    else:
        log.warning("No website URL — skipping website/SEO/GEO/AEO/GBP/analytics auditors")
        for key in ("website", "seo", "geo", "aeo", "gbp", "analytics"):
            audit_data[key] = {"note": "No website URL provided", "score": 50}

    log.info("TIMING  PHASE2_web_seo_parallel   %.2fs", time.time() - phase2_start)

    # ══ Phase 3: Independent auditors in PARALLEL ═════════════════
    #   All depend only on config + linktree_data (already complete).
    #   Competitor also needs audit_data but only reads website/seo.
    phase3_start = time.time()
    log.info("Phase 3: launching Social + Brand + Funnel + ICP + Freshness + "
             "Content + Competitor in parallel...")

    _comp_default = {"skipped": True, "note": "Competitor audit failed.",
                     "competitors": [], "comparison": {}}

    with concurrent.futures.ThreadPoolExecutor(max_workers=7) as ex:
        fut_social   = ex.submit(_safe_audit_timed, "social",
                                 lambda: SocialMediaAuditor(config).run(), _NEUTRAL)
        fut_brand    = ex.submit(_safe_audit_timed, "brand",
                                 lambda: BrandAuditor(config, linktree_data).run(), _NEUTRAL)
        fut_funnel   = ex.submit(_safe_audit_timed, "funnel",
                                 lambda: FunnelAuditor(config, linktree_data).run(), _NEUTRAL)
        fut_icp      = ex.submit(_safe_audit_timed, "icp",
                                 lambda: ICPAuditor(config, linktree_data).run(), _NEUTRAL)
        fut_fresh    = ex.submit(_safe_audit_timed, "freshness",
                                 lambda: FreshnessAuditor(config, linktree_data).run(), _NEUTRAL)
        fut_content  = ex.submit(_safe_audit_timed, "content",
                                 lambda: ContentAuditor(config, audit_data).run(), _NEUTRAL)
        if config.competitor_urls:
            fut_comp = ex.submit(_safe_audit_timed, "competitor",
                                 lambda: CompetitorAuditor(config, audit_data,
                                                           pagespeed_api_key=pagespeed_key).run(),
                                 _comp_default)
        else:
            fut_comp = None

        audit_data["social"],    _ = fut_social.result()
        audit_data["brand"],     _ = fut_brand.result()
        audit_data["funnel"],    _ = fut_funnel.result()
        audit_data["icp"],       _ = fut_icp.result()
        audit_data["freshness"], _ = fut_fresh.result()
        audit_data["content"],   _ = fut_content.result()
        if fut_comp:
            audit_data["competitor"], _ = fut_comp.result()
        else:
            audit_data["competitor"] = {
                "skipped": True, "note": "No competitor URLs provided.",
                "competitors": [], "comparison": {},
            }

    log.info("TIMING  PHASE3_parallel_auditors  %.2fs", time.time() - phase3_start)

    # ══ Data confidence check (post-Phase-3, pre-AI) ══════════════
    audit_data["confidence"] = _data_confidence_check(config, audit_data, channel_data)
    if audit_data["confidence"].get("hold_report"):
        send_hold_warning_email(
            config, contact_email,
            audit_data["confidence"]["hold_reason"],
        )
        return

    # ══ Phase 4: AI synthesis → PDF → DOCX → Email ═══════════════
    phase4_start = time.time()

    log.info("Running AI synthesis...")
    _t = time.time()
    anthropic_key = os.environ.get("ANTHROPIC_API_KEY", "")
    audit_data["ai_insights"] = AIAnalyzer(anthropic_api_key=anthropic_key).analyze(
        config, audit_data
    )
    log.info("TIMING  ai_synthesis            %.2fs", time.time() - _t)

    # ── Stage 4 — pre-delivery verification pass ─────────────────
    # Per Dave 2026-05-11 (GMG GTM report): the original logging-only
    # design (5648142) let an AI directive violation ship to Dave in
    # the GMG audit — "ADD A H1 / ADD A CTA" recommendations fired
    # against signals already in cannot_verify_signals. For the live
    # GTM period escalate to HOLD: if Stage 4 detects violations, the
    # report is held and a hold-warning email goes to GMG inbox
    # instead of the report itself. Operator reviews + reruns.
    # Kill switch: STAGE4_HOLD_ENABLED=0 disables HOLD escalation
    # (back to logging-only) for incidents where the directive
    # over-fires on legitimate audits.
    _stage4_violations: List[Dict] = []
    try:
        _stage4_violations = _stage4_verify(audit_data) or []
    except Exception as exc:
        log.warning("Stage 4 verification pass failed (non-blocking): %s", exc)

    _stage4_hold_enabled = (
        os.environ.get("STAGE4_HOLD_ENABLED", "1").strip() != "0"
    )
    if _stage4_violations and _stage4_hold_enabled:
        # Emit the standard HOLD log line for greppability.
        _violation_signals = sorted({v["signal"] for v in _stage4_violations})
        log.error(
            "[CASH HOLD] reason=stage4_violation url=%s timestamp=%s "
            "violations=%d signals=%s",
            config.website_url or "",
            datetime.utcnow().isoformat(timespec="seconds") + "Z",
            len(_stage4_violations),
            _violation_signals,
        )
        # Notify GMG inbox so Dave can review + rerun. Reuse the same
        # admin-notification pattern that the apify-fail path uses.
        _hold_note = (
            f"Stage 4 verification caught {len(_stage4_violations)} "
            f"directive violation(s) on signals {_violation_signals}. "
            f"The AI synthesis recommended creating signals our crawler "
            f"couldn't verify the absence of — report held for review. "
            f"Disable holds via STAGE4_HOLD_ENABLED=0 if the directive "
            f"is over-firing on legitimate audits."
        )
        try:
            send_hold_warning_email(config, contact_email, _hold_note)
        except Exception as exc:
            log.warning("Hold-warning email failed: %s", exc)
        # Short-circuit out of the audit thread — no PDF/DOCX/email
        # generation, no rate-limit log (rerun is free for the operator).
        return

    ai            = audit_data.get("ai_insights", {})
    overall_score = ai.get("overall_score")
    from config import grade as _grade_fn
    overall_grade = _grade_fn(int(overall_score)) if overall_score is not None else ""
    log.info("CASH score: C=%s A=%s S=%s H=%s  Overall=%s (%s)",
             ai.get("cash_c_score","—"), ai.get("cash_a_score","—"),
             ai.get("cash_s_score","—"), ai.get("cash_h_score","—"),
             overall_score, overall_grade)

    # ── Determine output format ───────────────────────────────────
    beta_docx_only = os.environ.get("BETA_DOCX_ONLY", "").strip().lower() == "true"
    if beta_docx_only:
        log.info("BETA_DOCX_ONLY=true — skipping PDF generation, will email DOCX")

    _reports_base = os.environ.get("REPORTS_DIR", "reports").rstrip("/")
    _today        = datetime.utcnow()
    _month_folder = f"Client Reports {_today.strftime('%Y %B')}"
    _report_dir   = os.path.join(_reports_base, _month_folder)
    os.makedirs(_report_dir, exist_ok=True)

    slug      = re.sub(r"[^a-z0-9]+", "_", name.lower()).strip("_")
    _basename = f"{slug}_{_today.strftime('%Y-%m-%d_%H%M%S')}"

    # ── Generate PDF (skipped when BETA_DOCX_ONLY=true) ──────────
    # Add-On 2 (Smart Tease): generate BOTH outputs every audit —
    #   <basename>.pdf       full report (kept on disk for internal/strategist use)
    #   <basename>_tease.pdf 4-page Smart Tease (default email attachment)
    # Per Dave's directive 2026-05-05: 'DO NOT SEND FULL REPORT FIRST'.
    # Setting SEND_FULL_REPORT=1 in env reverts to attaching the full report.
    pdf_path = None
    tease_path = None
    if not beta_docx_only:
        pdf_path = os.path.abspath(os.path.join(_report_dir, f"{_basename}.pdf"))
        # Per Dave 2026-05-05: client-facing tease filename is *_CASH_SNAP.pdf
        tease_path = os.path.abspath(os.path.join(_report_dir, f"{_basename}_CASH_SNAP.pdf"))
        _t = time.time()
        try:
            gen = PDFReportGenerator(config, audit_data)
            gen.generate(pdf_path)
            if os.path.isfile(pdf_path):
                log.info("TIMING  pdf_generation          %.2fs  (%d bytes)",
                         time.time() - _t, os.path.getsize(pdf_path))
            else:
                log.error("PDF generation ran but file not found at: %s", pdf_path)
                pdf_path = None
        except Exception as pdf_err:
            log.error("PDF generation FAILED (%.2fs): %s\n%s",
                      time.time() - _t, pdf_err, traceback.format_exc())
            pdf_path = None

        # Smart Tease render — separate file alongside the full report
        _t = time.time()
        try:
            gen = PDFReportGenerator(config, audit_data)
            gen.generate_tease(tease_path)
            if os.path.isfile(tease_path):
                log.info("TIMING  pdf_tease_generation    %.2fs  (%d bytes)",
                         time.time() - _t, os.path.getsize(tease_path))
            else:
                log.warning("Tease PDF ran but file not found at: %s", tease_path)
                tease_path = None
        except Exception as tease_err:
            log.error("Tease PDF generation FAILED (%.2fs): %s",
                      time.time() - _t, tease_err)
            tease_path = None

    # ── Generate DOCX ─────────────────────────────────────────────
    # Primary output in BETA_DOCX_ONLY mode; backup otherwise.
    docx_path = os.path.abspath(os.path.join(_report_dir, f"{_basename}.docx"))
    _t = time.time()
    try:
        DocxReportGenerator(config, audit_data).generate(docx_path)
        if os.path.isfile(docx_path):
            log.info("TIMING  docx_generation         %.2fs  (%d bytes)",
                     time.time() - _t, os.path.getsize(docx_path))
        else:
            log.warning("DOCX generation ran but file not found at: %s", docx_path)
            docx_path = None
    except Exception as e:
        log.warning("DOCX generation failed (%.2fs): %s", time.time() - _t, e)
        docx_path = None

    # ── Upload BOTH PDFs to Google Drive (Add-On 2 follow-up) ──────
    # Non-fatal — silent skip when GOOGLE_DRIVE_* env vars aren't set.
    if pdf_path or tease_path:
        try:
            from reports import drive_uploader
            for _p, _label in ((pdf_path, "full"), (tease_path, "tease")):
                if _p and os.path.isfile(_p):
                    drive_uploader.upload_file(_p)
        except Exception as drive_err:
            log.warning("Drive upload step failed (non-fatal): %s", drive_err)

    # ── Resolve final downloadable artifacts ─────────────────────
    report_attachment = pdf_path or docx_path
    attachment_label = "PDF" if pdf_path else "DOCX"

    log.info("TIMING  PHASE4_ai_pdf_email       %.2fs", time.time() - phase4_start)

    # ── Save legacy audit history ────────────────────────────────
    _t = time.time()
    try:
        row_id = save_audit_result(
            client_name=name,
            email=contact_email,
            business_type=config.client_industry,
            website=config.website_url,
            audit_data=audit_data,
            ai_insights=audit_data.get("ai_insights", {}),
            report_path=report_attachment or "",
            gbp_place_id=audit_data.get("gbp", {}).get("place_id", ""),
        )
        log.info("TIMING  db_save                 %.2fs  row=#%s", time.time() - _t, row_id)
    except Exception as e:
        log.warning("DB save failed (%.2fs): %s", time.time() - _t, e)

    if submission_id is not None:
        try:
            update_submission(
                submission_id,
                status="Completed",
                report_path=pdf_path or "",
                docx_path=docx_path or "",
                audit_score=int(overall_score) if overall_score is not None else None,
                audit_grade=overall_grade,
                generated_at=_now_iso(),
                last_error="",
            )
        except Exception as exc:
            log.warning("Submission update failed for #%s: %s", submission_id, exc)

    # ── Log rate limit ────────────────────────────────────────────
    try:
        rl.log(email=contact_email, website_url=website_url, ip_address=ip_address)
    except Exception:
        pass

    # ── Internal admin notification (SMTP only) ──────────────────
    try:
        admin_notify = (os.environ.get("ADMIN_NOTIFY_EMAIL") or os.environ.get("REPORT_EMAIL_TO") or "").strip()
        if admin_notify:
            _elapsed = round(time.time() - audit_wall_start, 1)
            pdf_info = (f"{pdf_path} ({os.path.getsize(pdf_path):,} bytes)" if pdf_path and os.path.isfile(pdf_path) else "not generated")
            docx_info = (f"{docx_path} ({os.path.getsize(docx_path):,} bytes)" if docx_path and os.path.isfile(docx_path) else "not generated")
            body = (
                f"C.A.S.H. Audit Complete\n"
                f"{'─' * 40}\n"
                f"Business : {name}\n"
                f"Website  : {config.website_url or config.linktree_url or '—'}\n"
                f"Client   : {contact_email or '—'}\n"
                f"Source   : {getattr(config, 'audit_source', '—')}\n"
                f"Status   : {'Ready for manual review and download' if manual_mode else 'Audit completed'}\n\n"
                f"Score    : {overall_score}/100  Grade: {overall_grade}\n"
                f"Time     : {_elapsed}s\n\n"
                f"PDF      : {pdf_info}\n"
                f"DOCX     : {docx_info}\n"
            )
            _send_smtp_message(admin_notify, f"C.A.S.H. Report Generated — {name}", body)
    except Exception as e:
        log.warning("Admin notification failed (non-critical): %s", e)

    total_elapsed = round(time.time() - audit_wall_start, 1)
    log.info("=== AUDIT COMPLETE: %s  wall_time=%.1fs  [%s] ===",
             name, total_elapsed, datetime.utcnow().isoformat())


def _audit_thread(config: ClientConfig, rl: RateLimiter,
                  contact_email: str, website_url: str,
                  ip_address: str | None, submission_token: str,
                  submission_id: int | None = None):
    """Thread wrapper — catches all exceptions so the server never crashes."""
    try:
        _run_client_audit(config, rl, contact_email, website_url, ip_address, submission_id)
    except Exception:
        if submission_id is not None:
            try:
                update_submission(submission_id, status="Research Required", last_error=traceback.format_exc()[:5000])
            except Exception:
                pass
        log.error("Audit failed for token=%s:\n%s", submission_token,
                  traceback.format_exc())


# ══════════════════════════════════════════════════════════════════
#  SIGNATURE VERIFICATION
# ══════════════════════════════════════════════════════════════════

def _verify_typeform_signature(raw_body: bytes, header: str, secret: str) -> bool:
    """
    Verify X-Typeform-Signature: sha256=<hex> against the raw request body.
    Returns True if signature is valid or if no secret is configured.
    """
    if not secret:
        return True
    if not header:
        return False
    try:
        prefix, sig_hex = header.split("=", 1)
    except ValueError:
        return False
    expected = hmac.new(secret.encode(), raw_body, hashlib.sha256).hexdigest()
    return hmac.compare_digest(expected, sig_hex)


# ══════════════════════════════════════════════════════════════════
#  CORS
# ══════════════════════════════════════════════════════════════════

CORS_HEADERS = {
    "Access-Control-Allow-Origin":  "*",
    "Access-Control-Allow-Methods": "POST, OPTIONS",
    "Access-Control-Allow-Headers": "Content-Type",
}

def _add_cors(response):
    for k, v in CORS_HEADERS.items():
        response.headers[k] = v
    return response


def _visitor_ip(req) -> str:
    """
    Resolve the actual client IP behind Railway's proxy.

    Per Dave 2026-05-07 (Phase-1 anti-spam): the previous code called
    `get_public_ip()` which fetches the SERVER'S OWN public IP via
    api.ipify.org — so the rate limiter was logging the same Railway
    server IP for every audit, making the IP cooldown effectively
    useless against bots rotating fake emails.

    Resolution order:
      1. X-Forwarded-For — comma-separated list, leftmost = original client
      2. X-Real-IP        — single value, set by some proxies
      3. CF-Connecting-IP — Cloudflare-style fallback
      4. req.remote_addr  — last-resort (proxy IP, but better than nothing)
    """
    xff = (req.headers.get("X-Forwarded-For") or "").strip()
    if xff:
        # Leftmost entry is the original client; subsequent entries are the
        # proxy chain. Strip whitespace per RFC 7239 / common practice.
        first = xff.split(",")[0].strip()
        if first:
            return first
    real = (req.headers.get("X-Real-IP") or "").strip()
    if real:
        return real
    cf = (req.headers.get("CF-Connecting-IP") or "").strip()
    if cf:
        return cf
    return (req.remote_addr or "").strip() or "0.0.0.0"


def _looks_like_bot_submission(business_name: str, website_url: str) -> tuple:
    """
    Cheap pre-audit gate for obvious bot/spam form submissions.

    Signals (any one triggers reject):
      1. website_url domain has no dot (no TLD) — e.g. 'https://GdITqUQFPVomtVutDSpmY'
      2. business_name is high-entropy random alpha with no whitespace
         (>=14 chars, >=5 upper/lower case transitions) — e.g. 'EEtyFAwCWcLgzjMehk'

    Returns (is_bot, reason_tag). reason_tag is a short grep marker used
    in abuse-signal log lines (empty when is_bot is False).
    """
    domain = re.sub(r"https?://", "", website_url or "").split("/")[0]
    if domain and "." not in domain:
        return True, "url_no_tld"

    name = (business_name or "").strip()
    if name and " " not in name and len(name) >= 14 and name.isalpha():
        flips = sum(
            1 for a, b in zip(name, name[1:])
            if a.isupper() != b.isupper()
        )
        # Threshold 6: real 3-word CamelCase (e.g. "MyLittleCompany") tops
        # out at 5 flips. Random bot strings ("EEtyFAwCWcLgzjMehk") hit 9+.
        if flips >= 6:
            return True, "name_high_entropy"

    return False, ""


_RESERVED_FAKE_HOSTS = {
    "localhost",
    "localhost.localdomain",
}
_RESERVED_FAKE_SUFFIXES = (
    ".example",
    ".invalid",
    ".localhost",
    ".local",
    ".test",
)
_PRECHECK_HEADERS = {
    "User-Agent": (
        "Mozilla/5.0 (compatible; CASHReportPrecheck/1.0; +https://goguerrilla.xyz)"
    )
}


def _soft_verify_website(url: str) -> tuple:
    """
    Lightweight reality check for the submitted website.

    Goal: stop obviously fake domains before they fan out into Apify,
    Google lookups, competitor audits, and hold emails.

    Accept any fast HTTP response below 500 (2xx/3xx/4xx all prove the
    domain is real enough to audit). Many legitimate sites block HEAD or
    bot-like requests with 401/403/405, so those still count as real.

    Returns (is_real, reason_tag).
    """
    norm_url = _normalise_url(url or "")
    if not norm_url:
        return False, "missing_url"

    try:
        parsed = urlparse(norm_url)
    except Exception:
        return False, "bad_url"

    host = (parsed.hostname or "").strip().lower()
    if not host or "." not in host:
        return False, "url_no_tld"
    if host in _RESERVED_FAKE_HOSTS or any(host.endswith(sfx) for sfx in _RESERVED_FAKE_SUFFIXES):
        return False, "reserved_host"

    try:
        socket.getaddrinfo(host, parsed.port or 443, type=socket.SOCK_STREAM)
    except socket.gaierror:
        return False, "dns_unresolved"
    except Exception:
        return False, "dns_error"

    for method in ("HEAD", "GET"):
        try:
            resp = requests.request(
                method,
                norm_url,
                headers=_PRECHECK_HEADERS,
                timeout=(3.5, 5.0),
                allow_redirects=True,
                stream=True,
            )
            status = int(resp.status_code or 0)
            resp.close()
            if 200 <= status < 500:
                return True, ""
        except requests.RequestException:
            continue
        except Exception:
            continue

    return False, "site_unreachable"


def _log_abuse_signal(signal_type: str, **fields):
    """
    Structured log for abuse-pattern grep (per Dave 2026-05-07 Phase-1).
    Format: `[ABUSE_SIGNAL] type=<signal_type> key1=val1 key2=val2 ...`
    so `grep '[ABUSE_SIGNAL]' railway.log` returns one line per event.
    """
    parts = [f"type={signal_type}"]
    for k, v in fields.items():
        # Quote any value containing a space; otherwise leave bare for
        # cleaner greppability in single-line scans.
        sval = str(v)
        if " " in sval or "\t" in sval:
            sval = f'"{sval}"'
        parts.append(f"{k}={sval}")
    log.warning("[ABUSE_SIGNAL] " + " ".join(parts))


# ══════════════════════════════════════════════════════════════════
#  FLASK ROUTES
# ══════════════════════════════════════════════════════════════════

@app.route("/health", methods=["GET"])
def health():
    """Quick health check — confirms server is running."""
    from intake.rate_limiter import RateLimiter as _RL
    rl = _RL(bypass=True)
    status = rl.get_status()
    return jsonify({
        "status":        "ok",
        "server":        "C.A.S.H. Webhook Listener",
        "audits_today":  status["audits_today"],
        "daily_limit":   status["daily_limit"],
        "total_audits":  status["total_logged"],
        "timestamp":     datetime.utcnow().isoformat() + "Z",
    })


def _save_submission_from_parsed(parsed: dict, *, source: str,
                                 raw_payload: dict | None = None,
                                 manual_research: dict | None = None) -> tuple[int, ClientConfig]:
    config = build_config_from_parsed(parsed)
    submission_id = create_submission(
        source=source,
        client_name=config.client_name or parsed.get("business_name", "Unknown Client"),
        email=config.contact_email,
        phone_number=config.phone_number,
        marketing_consent=config.marketing_consent,
        business_type=config.client_industry,
        website=config.website_url or config.linktree_url,
        intake_payload=raw_payload or parsed,
        normalized_payload=parsed,
        manual_research=manual_research or _submission_manual_defaults(),
        report_notes="",
        status="New Submission",
    )
    return submission_id, config


def _submission_response(submission_id: int):
    return {
        "status": "accepted",
        "submission_id": submission_id,
        "message": "Thanks — your request was received and is now queued for manual review.",
    }


def _launch_submission_audit(submission_id: int) -> None:
    submission = get_submission_by_id(submission_id)
    if not submission:
        raise ValueError(f"Submission #{submission_id} not found")

    parsed = submission.get("normalized_payload") or {}
    config = build_config_from_parsed(parsed)
    config.audit_source = "manual_submission"
    channel_data = _apply_manual_submission_data(config, submission.get("manual_research") or {})
    config.preloaded_channel_data = channel_data

    rl = RateLimiter(bypass=True)
    update_submission(submission_id, status="Generating", last_error="")
    token = f"submission-{submission_id}-{datetime.utcnow().strftime('%Y%m%d%H%M%S')}"
    t = threading.Thread(
        target=_audit_thread,
        args=(config, rl, config.contact_email, config.website_url or config.linktree_url, None, token, submission_id),
        daemon=True,
        name=f"submission-audit-{submission_id}",
    )
    t.start()
    log.info("Submission audit launched — submission_id=%s  client=%r", submission_id, config.client_name)


@app.route("/webhook", methods=["POST"])
def webhook():
    """
    Typeform webhook endpoint.
    Validates the payload, rate-limits it, saves it immediately, and returns
    without starting automatic client delivery.
    """
    raw_body = request.get_data()
    secret = os.environ.get("TYPEFORM_WEBHOOK_SECRET", "")

    sig_header = request.headers.get("Typeform-Signature", "") or request.headers.get("X-Typeform-Signature", "")
    if not _verify_typeform_signature(raw_body, sig_header, secret):
        log.warning("Webhook rejected — invalid signature")
        return jsonify({"error": "invalid signature"}), 401

    try:
        payload = json.loads(raw_body)
    except json.JSONDecodeError as e:
        log.error("Webhook rejected — invalid JSON: %s", e)
        return jsonify({"error": "invalid json"}), 400

    event_type = payload.get("event_type", "")
    if event_type != "form_response":
        log.info("Webhook ignored — event_type=%r (not form_response)", event_type)
        return jsonify({"status": "ignored", "event_type": event_type}), 200

    form_resp = payload.get("form_response", {})
    token = form_resp.get("token", "unknown")
    submitted = form_resp.get("submitted_at", "")
    log.info("Typeform submission received — token=%s  submitted_at=%s", token, submitted)

    try:
        parsed = parse_typeform_payload(payload)
    except Exception as e:
        log.error("Field parsing failed: %s", e)
        return jsonify({"error": "field parsing failed"}), 500

    if not parsed.get("contact_email"):
        log.warning("Submission missing contact_email — cannot save")
        return jsonify({"error": "contact_email is required"}), 422

    try:
        config = build_config_from_parsed(parsed)
    except Exception as e:
        log.error("Config build failed: %s", e)
        return jsonify({"error": "config build failed"}), 500

    contact_email = config.contact_email
    website_url = config.website_url or config.linktree_url
    visitor_ip = _visitor_ip(request)

    rl = RateLimiter()
    allowed, reason = rl.check(email=contact_email, website_url=website_url, ip_address=visitor_ip)
    if not allowed:
        _log_abuse_signal(
            "rate_limit",
            endpoint="/intake",
            ip=visitor_ip,
            email=contact_email,
            domain=(website_url or "").split("//")[-1].split("/")[0],
            reason=reason.split("\n")[0],
        )
        _send_rejection_email(contact_email, config.client_name, reason)
        return jsonify({"status": "rate_limited", "message": reason}), 429

    submission_id, _ = _save_submission_from_parsed(parsed, source="typeform_webhook", raw_payload=payload)
    _notify_admin_new_submission(submission_id, config.client_name, contact_email, website_url, "typeform_webhook", parsed)
    log.info("Submission saved — token=%s  submission_id=%s", token, submission_id)
    return jsonify(_submission_response(submission_id)), 202


# ══════════════════════════════════════════════════════════════════
#  WIX FORM ENDPOINT
# ══════════════════════════════════════════════════════════════════

@app.route("/cash-report", methods=["OPTIONS"])
def cash_report_preflight():
    """Handle CORS preflight requests from browsers."""
    return _add_cors(app.response_class(status=204))


@app.route("/cash-report", methods=["POST"])
def cash_report():
    """
    Plain-JSON endpoint for the Wix CASH Report submission form.
    Saves the submission immediately for manual review instead of launching the audit.
    """
    try:
        data = request.get_json(force=True, silent=True)
    except Exception:
        data = None

    if not data:
        return _add_cors(jsonify({"success": False, "message": "Invalid or missing JSON body"})), 400

    parsed = {
        "business_name": str(data.get("business_name", "")).strip(),
        "website_url": str(data.get("website_url", "")).strip(),
        "target_market": str(data.get("target_market", "")).strip(),
        "monthly_ad_budget": str(data.get("ad_budget", "0")).strip(),
        "email_list_size": str(data.get("email_list_size", "0")).strip(),
        "email_frequency": str(data.get("email_frequency", "")).strip(),
        "competitor_urls": str(data.get("competitors", "")).strip(),
        "biggest_challenge": str(data.get("biggest_challenge", "")).strip(),
        "contact_email": str(data.get("contact_email", "")).strip(),
        "phone": str(data.get("phone", "")).strip(),
        "marketing_consent": str(data.get("marketing_consent", "no")).strip(),
        "linkedin_url": str(data.get("linkedin_url", "")).strip(),
        "instagram_handle": str(data.get("instagram_handle", "")).strip(),
        "facebook_page_url": str(data.get("facebook_page_url", "")).strip(),
        "youtube_channel_url": str(data.get("youtube_channel_url", "")).strip(),
        "tiktok_handle": str(data.get("tiktok_handle", "")).strip(),
        "twitter_handle": str(data.get("twitter_handle", "")).strip(),
        "linkedin_followers": str(data.get("linkedin_followers", "")).strip(),
        "linkedin_posts_per_week": str(data.get("linkedin_posts_per_week", "")).strip(),
        "linkedin_days_since_last_post": str(data.get("linkedin_days_since_last_post", "")).strip(),
        "instagram_followers": str(data.get("instagram_followers", "")).strip(),
        "instagram_posts_per_week": str(data.get("instagram_posts_per_week", "")).strip(),
        "instagram_days_since_last_post": str(data.get("instagram_days_since_last_post", "")).strip(),
        "facebook_followers": str(data.get("facebook_followers", "")).strip(),
        "facebook_posts_per_week": str(data.get("facebook_posts_per_week", "")).strip(),
        "facebook_days_since_last_post": str(data.get("facebook_days_since_last_post", "")).strip(),
        "youtube_followers": str(data.get("youtube_followers", "")).strip(),
        "youtube_posts_per_week": str(data.get("youtube_posts_per_week", "")).strip(),
        "youtube_days_since_last_post": str(data.get("youtube_days_since_last_post", "")).strip(),
        "tiktok_followers": str(data.get("tiktok_followers", "")).strip(),
        "tiktok_posts_per_week": str(data.get("tiktok_posts_per_week", "")).strip(),
        "tiktok_days_since_last_post": str(data.get("tiktok_days_since_last_post", "")).strip(),
        "twitter_followers": str(data.get("twitter_followers", "")).strip(),
        "twitter_posts_per_week": str(data.get("twitter_posts_per_week", "")).strip(),
        "twitter_days_since_last_post": str(data.get("twitter_days_since_last_post", "")).strip(),
        "general_notes": str(data.get("general_notes", "")).strip(),
    }

    if not parsed["contact_email"]:
        return _add_cors(jsonify({"success": False, "message": "contact_email is required"})), 422

    log.info("Wix form submission — email=%s  business=%r", parsed["contact_email"], parsed["business_name"])

    is_bot, bot_reason = _looks_like_bot_submission(parsed["business_name"], parsed["website_url"])
    if is_bot:
        _log_abuse_signal(
            "garbage_input",
            endpoint="/cash-report",
            ip=_visitor_ip(request),
            email=parsed["contact_email"],
            business=parsed["business_name"][:40],
            url=parsed["website_url"][:80],
            reason=bot_reason,
        )
        return _add_cors(jsonify({"success": True, "message": "Report request received"})), 202

    is_real_site, site_reason = _soft_verify_website(parsed["website_url"])
    if not is_real_site:
        _log_abuse_signal(
            "website_precheck_failed",
            endpoint  = "/cash-report",
            ip        = _visitor_ip(request),
            email     = parsed["contact_email"],
            business  = parsed["business_name"][:40],
            url       = parsed["website_url"][:80],
            reason    = site_reason,
        )
        return _add_cors(jsonify({"success": True, "message": "Report request received"})), 202

    try:
        config = build_config_from_parsed(parsed)
    except Exception as e:
        log.error("Config build failed for Wix submission: %s", e)
        return _add_cors(jsonify({"success": False, "message": "Submission failed"})), 500

    contact_email = config.contact_email
    website_url = config.website_url or config.linktree_url
    visitor_ip = _visitor_ip(request)

    rl = RateLimiter()
    allowed, reason = rl.check(email=contact_email, website_url=website_url, ip_address=visitor_ip)
    if not allowed:
        log.info("Rate limit blocked Wix submission: %s  ip=%s", contact_email, visitor_ip)
        _log_abuse_signal(
            "rate_limit",
            endpoint="/cash-report",
            ip=visitor_ip,
            email=contact_email,
            domain=(website_url or "").split("//")[-1].split("/")[0],
            reason=reason.split("\n")[0],
        )
        _send_rejection_email(contact_email, config.client_name, reason)
        return _add_cors(jsonify({
            "success": False,
            "rate_limited": True,
            "reason_type": "rate_limit",
            "message": reason,
        })), 429

    manual_research = _manual_research_from_flat_fields(parsed)
    submission_id, _ = _save_submission_from_parsed(
        parsed,
        source="wix_form",
        raw_payload=data,
        manual_research=manual_research,
    )
    _notify_admin_new_submission(submission_id, config.client_name, contact_email, website_url, "wix_form", parsed)
    return _add_cors(jsonify({
        "success": True,
        "submission_id": submission_id,
        "message": "Thanks — your request was received. We’ll review it and send your report after a manual quality check.",
    })), 202


# ══════════════════════════════════════════════════════════════════
#  EMAIL EXPORT ENDPOINT
# ══════════════════════════════════════════════════════════════════

@app.route("/export-emails", methods=["GET"])
def export_emails():
    """
    Export all opted-in client emails as a CSV download.

    Authentication
    --------------
    Requires the secret key to be passed via either:
      • Query param : GET /export-emails?key=<EXPORT_SECRET_KEY>
      • Header      : X-Export-Key: <EXPORT_SECRET_KEY>

    Set EXPORT_SECRET_KEY in .env (Railway → Variables) to enable this endpoint.
    If the env var is not set the endpoint returns 503 (misconfigured).

    CSV columns
    -----------
    email, client_name, business_type, website, audit_score, audit_date, created_at

    Example
    -------
      curl "https://your-app.railway.app/export-emails?key=mysecret" -o emails.csv
    """
    import csv
    import io

    secret = os.environ.get("EXPORT_SECRET_KEY", "").strip()
    if not secret:
        log.warning("/export-emails called but EXPORT_SECRET_KEY is not set")
        return jsonify({"error": "Export endpoint is not configured on this server"}), 503

    # Accept key from query param or header (constant-time compare)
    provided = (
        request.args.get("key", "")
        or request.headers.get("X-Export-Key", "")
    ).strip()

    if not hmac.compare_digest(provided.encode(), secret.encode()):
        log.warning("/export-emails rejected — invalid key from %s", request.remote_addr)
        return jsonify({"error": "Unauthorized"}), 401

    try:
        rows = get_opted_in_emails()
    except Exception as exc:
        log.error("/export-emails DB error: %s", exc)
        return jsonify({"error": "Database error", "detail": str(exc)}), 500

    # Build CSV in memory
    output = io.StringIO()
    fieldnames = ["email", "client_name", "business_type", "website",
                  "audit_score", "audit_date", "created_at"]
    writer = csv.DictWriter(output, fieldnames=fieldnames, extrasaction="ignore",
                            lineterminator="\r\n")
    writer.writeheader()
    writer.writerows(rows)
    csv_bytes = output.getvalue().encode("utf-8")

    log.info("/export-emails served %d opted-in records to %s",
             len(rows), request.remote_addr)

    from flask import Response
    return Response(
        csv_bytes,
        status=200,
        mimetype="text/csv",
        headers={
            "Content-Disposition": (
                f'attachment; filename="cash_opted_in_emails_'
                f'{datetime.utcnow().strftime("%Y%m%d")}.csv"'
            ),
            "Content-Length": str(len(csv_bytes)),
        },
    )


# ══════════════════════════════════════════════════════════════════
#  ADMIN PORTAL
# ══════════════════════════════════════════════════════════════════

_LOGIN_PAGE = """\
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>CASH Admin — Login</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;
     background:#0f172a;color:#e2e8f0;min-height:100vh;
     display:flex;align-items:center;justify-content:center}
.card{background:#1e293b;border:1px solid #334155;border-radius:12px;
      padding:40px;width:100%;max-width:380px}
h1{font-size:1.3rem;font-weight:700;margin-bottom:6px;color:#f8fafc}
p{font-size:.85rem;color:#94a3b8;margin-bottom:28px}
label{display:block;font-size:.75rem;font-weight:600;color:#94a3b8;
      text-transform:uppercase;letter-spacing:.05em;margin-bottom:6px}
input[type=password]{width:100%;padding:10px 14px;background:#0f172a;
                     border:1px solid #475569;border-radius:8px;color:#f1f5f9;
                     font-size:1rem;outline:none}
input[type=password]:focus{border-color:#6366f1}
button{width:100%;margin-top:20px;padding:11px;background:#6366f1;
       border:none;border-radius:8px;color:#fff;font-size:1rem;
       font-weight:600;cursor:pointer}
button:hover{background:#4f46e5}
.err{color:#f87171;font-size:.85rem;margin-top:12px}
</style>
</head>
<body>
<div class="card">
  <h1>C.A.S.H. Admin</h1>
  <p>Enter the admin password to access the dashboard.</p>
  <form method="POST" action="/admin/login">
    <label for="pw">Password</label>
    <input type="password" id="pw" name="password" autofocus required>
    __ERROR__
    <button type="submit">Sign In</button>
  </form>
</div>
</body>
</html>"""


_DASHBOARD_PAGE = """\
<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width,initial-scale=1">
<title>CASH Admin Portal</title>
<style>
*{box-sizing:border-box;margin:0;padding:0}
body{font-family:-apple-system,BlinkMacSystemFont,'Segoe UI',sans-serif;background:#0f172a;color:#e2e8f0}
a{color:#93c5fd;text-decoration:none} a:hover{text-decoration:underline}
header{background:#1e293b;border-bottom:1px solid #334155;padding:16px 24px;display:flex;align-items:center;justify-content:space-between;gap:16px}
header h1{font-size:1.05rem;color:#f8fafc}
main{max-width:1500px;margin:0 auto;padding:24px}
.card{background:#1e293b;border:1px solid #334155;border-radius:12px;padding:20px;margin-bottom:20px}
.section-title{font-size:.78rem;font-weight:700;color:#94a3b8;text-transform:uppercase;letter-spacing:.06em;margin-bottom:14px}
.stats{display:grid;grid-template-columns:repeat(4,minmax(0,1fr));gap:14px;margin-bottom:20px}
.stat{background:#1e293b;border:1px solid #334155;border-radius:10px;padding:18px}.stat .val{font-size:1.7rem;font-weight:700}.stat .lbl{font-size:.8rem;color:#94a3b8;margin-top:3px}
.grid{display:grid;grid-template-columns:repeat(2,minmax(0,1fr));gap:12px}.grid-3{display:grid;grid-template-columns:repeat(3,minmax(0,1fr));gap:12px}
label{display:block;font-size:.74rem;font-weight:700;color:#94a3b8;text-transform:uppercase;letter-spacing:.05em;margin-bottom:5px}
input[type=text],input[type=email],input[type=url],select,textarea{width:100%;padding:10px 12px;background:#0f172a;border:1px solid #475569;border-radius:8px;color:#f1f5f9;font-size:.92rem;outline:none}
input:focus,select:focus,textarea:focus{border-color:#6366f1}
textarea{min-height:100px;resize:vertical}
.btn-row{display:flex;gap:10px;flex-wrap:wrap;align-items:center}.btn{display:inline-block;padding:10px 16px;background:#6366f1;border:none;border-radius:8px;color:#fff;font-size:.92rem;font-weight:700;cursor:pointer}.btn.alt{background:#334155}.btn.good{background:#166534}
.table-wrap{overflow:auto} table{width:100%;border-collapse:collapse;font-size:.88rem} th,td{text-align:left;padding:10px 12px;border-bottom:1px solid #233045;vertical-align:top} th{font-size:.72rem;color:#94a3b8;text-transform:uppercase;letter-spacing:.05em}
.badge{display:inline-block;padding:4px 9px;border-radius:999px;font-size:.75rem;font-weight:700}.badge-new{background:#1d4ed833;color:#93c5fd}.badge-research{background:#78350f33;color:#fbbf24}.badge-ready{background:#064e3b55;color:#6ee7b7}.badge-generating{background:#4c1d9555;color:#c4b5fd}.badge-complete{background:#14532d55;color:#86efac}.badge-delivered{background:#0f766e55;color:#5eead4}
.flash{padding:12px 16px;border-radius:8px;margin-bottom:20px;font-size:.9rem}.flash-ok{background:#14532d;color:#bbf7d0;border:1px solid #16a34a}.flash-err{background:#450a0a;color:#fecaca;border:1px solid #b91c1c}
.muted{color:#94a3b8}.small{font-size:.84rem}.split{display:grid;grid-template-columns:1.3fr .9fr;gap:20px}.kv{display:grid;grid-template-columns:180px 1fr;gap:8px 14px}.kv div:nth-child(odd){color:#94a3b8}.code{background:#020617;border:1px solid #1e293b;border-radius:8px;padding:12px;white-space:pre-wrap;font-family:ui-monospace,SFMono-Regular,Menlo,monospace;font-size:.83rem}
@media (max-width: 980px){.stats,.grid,.grid-3,.split{grid-template-columns:1fr}.kv{grid-template-columns:1fr}}
</style>
</head>
<body>
<header>
  <h1>C.A.S.H. Admin Portal</h1>
  <div class="btn-row"><a href="/admin" class="muted">Dashboard</a><a href="/admin/logout" class="muted">Sign out</a></div>
</header>
<main>__BODY__</main>
</body>
</html>"""


def _e(value: Any) -> str:
    return html.escape("" if value is None else str(value))


def _status_badge(status: str) -> str:
    status = status or "New Submission"
    slug = {
        "New Submission": "badge-new",
        "Research Required": "badge-research",
        "Ready to Generate": "badge-ready",
        "Generating": "badge-generating",
        "Pending Review": "badge-generating",
        "Completed": "badge-complete",
        "Delivered": "badge-delivered",
    }.get(status, "badge-new")
    return f'<span class="badge {slug}">{_e(status)}</span>'


def _flash_html(flash: str, flash_type: str) -> str:
    if not flash:
        return ""
    cls = "flash-ok" if flash_type == "ok" else "flash-err"
    return f'<div class="flash {cls}">{_e(flash)}</div>'


def _safe_site_link(url: str) -> str:
    if not url:
        return "&#8212;"
    disp = url if len(url) <= 46 else url[:46] + "…"
    return f'<a href="{_e(url)}" target="_blank">{_e(disp)}</a>'


def _admin_shell(body_html: str) -> str:
    return _DASHBOARD_PAGE.replace("__BODY__", body_html)


def _render_submission_rows(rows: list[dict]) -> str:
    table_html = ""
    for row in rows:
        website = row.get("website") or ""
        report_path = row.get("report_path") or ""
        docx_path = row.get("docx_path") or ""
        downloads = []
        if report_path:
            downloads.append(f"<a href='/admin/submission/{row.get('id')}/download/pdf'>PDF</a>")
        if docx_path:
            downloads.append(f"<a href='/admin/submission/{row.get('id')}/download/docx'>DOCX</a>")
        downloads_html = " · ".join(downloads) if downloads else "<span class='muted'>Pending</span>"
        table_html += (
            f"<tr>"
            f"<td>{row.get('id')}</td>"
            f"<td><a href='/admin/submission/{row.get('id')}'>{_e(row.get('client_name') or '—')}</a></td>"
            f"<td>{_e(row.get('email') or '—')}</td>"
            f"<td>{_safe_site_link(website)}</td>"
            f"<td>{_status_badge(row.get('status') or 'New Submission')}</td>"
            f"<td>{_e(row.get('audit_score') or '—')}</td>"
            f"<td>{_e(row.get('audit_grade') or '—')}</td>"
            f"<td>{_e((row.get('created_at') or '')[:10] or '—')}</td>"
            f"<td>{downloads_html}</td>"
            f"</tr>"
        )
    if not table_html:
        table_html = "<tr><td colspan='9' class='muted' style='padding:30px;text-align:center'>No submissions yet.</td></tr>"
    return table_html


def _build_admin_html(rows: list, flash: str = "", flash_type: str = "ok") -> str:
    total = len(rows)
    ready = sum(1 for r in rows if (r.get("status") or "") in {"Ready to Generate", "Research Required", "New Submission"})
    generating = sum(1 for r in rows if (r.get("status") or "") in {"Generating", "Pending Review"})
    completed = sum(1 for r in rows if (r.get("status") or "") in {"Completed", "Delivered"})
    body = _flash_html(flash, flash_type) + f"""
<div class='stats'>
  <div class='stat'><div class='val'>{total}</div><div class='lbl'>Total submissions</div></div>
  <div class='stat'><div class='val'>{ready}</div><div class='lbl'>Need review</div></div>
  <div class='stat'><div class='val'>{generating}</div><div class='lbl'>Generating / pending review</div></div>
  <div class='stat'><div class='val'>{completed}</div><div class='lbl'>Completed</div></div>
</div>
<div class='card'>
  <div class='section-title'>Create Manual Submission</div>
  <form method='POST' action='/admin/trigger'>
    <div class='grid-3'>
      <div><label>Business Name</label><input type='text' name='business_name' placeholder='Acme Corp'></div>
      <div><label>Website URL</label><input type='text' name='website_url' placeholder='https://example.com'></div>
      <div><label>Contact Email</label><input type='email' name='contact_email' placeholder='client@example.com'></div>
    </div>
    <div class='grid-3' style='margin-top:12px'>
      <div><label>Target Market</label><textarea name='target_market' placeholder='Who is this for?'></textarea></div>
      <div><label>Competitor URLs</label><textarea name='competitor_urls' placeholder='https://competitor-a.com&#10;https://competitor-b.com'></textarea></div>
      <div><label>Biggest Challenge</label><textarea name='biggest_challenge' placeholder='What are they struggling with?'></textarea></div>
    </div>
    <div class='grid-3' style='margin-top:12px'>
      <div><label>Monthly Ad Budget</label><input type='text' name='monthly_ad_budget' placeholder='0'></div>
      <div><label>Email List Size</label><input type='text' name='email_list_size' placeholder='0'></div>
      <div><label>Email Send Frequency</label><input type='text' name='email_frequency' placeholder='weekly / monthly / never'></div>
    </div>
    <div class='btn-row' style='margin-top:14px'><button type='submit' class='btn'>Create submission</button></div>
  </form>
</div>
<div class='card'>
  <div class='section-title'>Submissions</div>
  <div class='table-wrap'>
    <table>
      <thead><tr><th>#</th><th>Business</th><th>Email</th><th>Website</th><th>Status</th><th>Score</th><th>Grade</th><th>Created</th><th>Downloads</th></tr></thead>
      <tbody>{_render_submission_rows(rows)}</tbody>
    </table>
  </div>
</div>"""
    return _admin_shell(body)


def _build_submission_detail_html(submission: dict, flash: str = "", flash_type: str = "ok") -> str:
    manual = submission.get("manual_research") or _submission_manual_defaults()
    social = manual.get("social") or {}
    normalized = submission.get("normalized_payload") or {}
    report_links = []
    if submission.get("report_path"):
        report_links.append(f"<a class='btn alt' href='/admin/submission/{submission.get('id')}/download/pdf'>Download PDF</a>")
    if submission.get("docx_path"):
        report_links.append(f"<a class='btn alt' href='/admin/submission/{submission.get('id')}/download/docx'>Download DOCX</a>")
    report_links_html = "".join(report_links) or "<span class='muted small'>No report files generated yet.</span>"
    options = ''.join(
        f"<option value='{_e(status)}' {'selected' if status == (submission.get('status') or 'New Submission') else ''}>{_e(status)}</option>"
        for status in SUBMISSION_STATUSES
    )
    body = _flash_html(flash, flash_type) + f"""
<div class='btn-row' style='margin-bottom:16px'><a class='btn alt' href='/admin'>← Back to dashboard</a>{report_links_html}</div>
<div class='split'>
  <div>
    <div class='card'>
      <div class='section-title'>Submission #{submission.get('id')}</div>
      <div class='kv small'>
        <div>Business</div><div>{_e(submission.get('client_name') or '—')}</div>
        <div>Email</div><div>{_e(submission.get('email') or '—')}</div>
        <div>Phone</div><div>{_e(submission.get('phone_number') or '—')}</div>
        <div>Website</div><div>{_safe_site_link(submission.get('website') or '')}</div>
        <div>Status</div><div>{_status_badge(submission.get('status') or 'New Submission')}</div>
        <div>Created</div><div>{_e(submission.get('created_at') or '—')}</div>
        <div>Last Updated</div><div>{_e(submission.get('updated_at') or '—')}</div>
        <div>Last Error</div><div>{_e(submission.get('last_error') or '—')}</div>
      </div>
    </div>
    <div class='card'>
      <div class='section-title'>Intake Data</div>
      <div class='kv small'>
        <div>Target Market</div><div>{_e(normalized.get('target_market') or '—')}</div>
        <div>Ad Budget</div><div>{_e(normalized.get('monthly_ad_budget') or '—')}</div>
        <div>Email List Size</div><div>{_e(normalized.get('email_list_size') or '—')}</div>
        <div>Email Frequency</div><div>{_e(normalized.get('email_frequency') or '—')}</div>
        <div>Competitors</div><div>{_e(normalized.get('competitor_urls') or '—')}</div>
        <div>Biggest Challenge</div><div>{_e(normalized.get('biggest_challenge') or '—')}</div>
      </div>
    </div>
    <div class='card'>
      <div class='section-title'>Raw Payload</div>
      <div class='code'>{_e(json.dumps(submission.get('intake_payload') or {}, indent=2))}</div>
    </div>
  </div>
  <div>
    <div class='card'>
      <div class='section-title'>Review + Manual Research</div>
      <form method='POST' action='/admin/submission/{submission.get('id')}/save'>
        <div><label>Status</label><select name='status'>{options}</select></div>
        <div style='margin-top:12px'><label>Report Notes</label><textarea name='report_notes'>{_e(submission.get('report_notes') or '')}</textarea></div>
        <div style='margin-top:12px'><label>Competitor Notes</label><textarea name='competitor_notes'>{_e(manual.get('competitor_notes') or '')}</textarea></div>
        <div style='margin-top:12px'><label>General Research Notes</label><textarea name='general_notes'>{_e(manual.get('general_notes') or '')}</textarea></div>
        <div class='section-title' style='margin-top:18px'>Manual Social Data</div>
        <div class='grid'>
          <div><label>LinkedIn URL</label><input type='text' name='linkedin_url' value='{_e(social.get('linkedin_url') or '')}'></div>
          <div><label>LinkedIn Followers</label><input type='text' name='linkedin_followers' value='{_e(social.get('linkedin_followers') or '')}'></div>
          <div><label>LinkedIn Posts/Week</label><input type='text' name='linkedin_posts_per_week' value='{_e(social.get('linkedin_posts_per_week') or '')}'></div>
          <div><label>LinkedIn Days Since Last Post</label><input type='text' name='linkedin_days_since_last_post' value='{_e(social.get('linkedin_days_since_last_post') or '')}'></div>
          <div><label>Instagram Handle</label><input type='text' name='instagram_handle' value='{_e(social.get('instagram_handle') or '')}'></div>
          <div><label>Instagram Followers</label><input type='text' name='instagram_followers' value='{_e(social.get('instagram_followers') or '')}'></div>
          <div><label>Instagram Posts/Week</label><input type='text' name='instagram_posts_per_week' value='{_e(social.get('instagram_posts_per_week') or '')}'></div>
          <div><label>Instagram Days Since Last Post</label><input type='text' name='instagram_days_since_last_post' value='{_e(social.get('instagram_days_since_last_post') or '')}'></div>
          <div><label>Facebook Page URL</label><input type='text' name='facebook_page_url' value='{_e(social.get('facebook_page_url') or '')}'></div>
          <div><label>Facebook Followers</label><input type='text' name='facebook_followers' value='{_e(social.get('facebook_followers') or '')}'></div>
          <div><label>Facebook Posts/Week</label><input type='text' name='facebook_posts_per_week' value='{_e(social.get('facebook_posts_per_week') or '')}'></div>
          <div><label>Facebook Days Since Last Post</label><input type='text' name='facebook_days_since_last_post' value='{_e(social.get('facebook_days_since_last_post') or '')}'></div>
          <div><label>YouTube Channel URL</label><input type='text' name='youtube_channel_url' value='{_e(social.get('youtube_channel_url') or '')}'></div>
          <div><label>YouTube Subscribers</label><input type='text' name='youtube_followers' value='{_e(social.get('youtube_followers') or '')}'></div>
          <div><label>YouTube Posts/Week</label><input type='text' name='youtube_posts_per_week' value='{_e(social.get('youtube_posts_per_week') or '')}'></div>
          <div><label>YouTube Days Since Last Post</label><input type='text' name='youtube_days_since_last_post' value='{_e(social.get('youtube_days_since_last_post') or '')}'></div>
          <div><label>TikTok Handle</label><input type='text' name='tiktok_handle' value='{_e(social.get('tiktok_handle') or '')}'></div>
          <div><label>TikTok Followers</label><input type='text' name='tiktok_followers' value='{_e(social.get('tiktok_followers') or '')}'></div>
          <div><label>TikTok Posts/Week</label><input type='text' name='tiktok_posts_per_week' value='{_e(social.get('tiktok_posts_per_week') or '')}'></div>
          <div><label>TikTok Days Since Last Post</label><input type='text' name='tiktok_days_since_last_post' value='{_e(social.get('tiktok_days_since_last_post') or '')}'></div>
          <div><label>X Handle</label><input type='text' name='twitter_handle' value='{_e(social.get('twitter_handle') or '')}'></div>
          <div><label>X Followers</label><input type='text' name='twitter_followers' value='{_e(social.get('twitter_followers') or '')}'></div>
          <div><label>X Posts/Week</label><input type='text' name='twitter_posts_per_week' value='{_e(social.get('twitter_posts_per_week') or '')}'></div>
          <div><label>X Days Since Last Post</label><input type='text' name='twitter_days_since_last_post' value='{_e(social.get('twitter_days_since_last_post') or '')}'></div>
          <div><label>Discord URL</label><input type='text' name='discord_url' value='{_e(social.get('discord_url') or '')}'></div>
        </div>
        <div class='btn-row' style='margin-top:14px'><button type='submit' class='btn'>Save changes</button></div>
      </form>
      <form method='POST' action='/admin/submission/{submission.get('id')}/generate' style='margin-top:12px'>
        <div class='btn-row'><button type='submit' class='btn good'>Generate report</button><span class='muted small'>This stores report files for manual review. It does not email the client automatically.</span></div>
      </form>
    </div>
  </div>
</div>"""
    return _admin_shell(body)


def _require_admin():
    if not session.get("admin_logged_in"):
        return redirect("/admin/login")
    return None


def _coerce_submission_manual_research(existing: dict | None, form) -> dict:
    manual = _submission_manual_defaults()
    if existing:
        for key, value in existing.items():
            if isinstance(value, dict) and key in manual:
                manual[key].update(value)
            else:
                manual[key] = value
    social = manual.setdefault("social", {})
    for key in list(social.keys()):
        social[key] = form.get(key, "").strip()
    manual["competitor_notes"] = form.get("competitor_notes", "").strip()
    manual["general_notes"] = form.get("general_notes", "").strip()
    return manual


@app.route("/admin/login", methods=["GET", "POST"])
def admin_login():
    pwd = os.environ.get("ADMIN_PASSWORD", "").strip()
    if not pwd:
        return jsonify({"error": "Admin portal not configured — set ADMIN_PASSWORD env var"}), 503
    error_html = ""
    if request.method == "POST":
        submitted = request.form.get("password", "")
        if hmac.compare_digest(submitted.encode(), pwd.encode()):
            session["admin_logged_in"] = True
            return redirect("/admin")
        error_html = '<p class="err">Incorrect password.</p>'
    return _LOGIN_PAGE.replace("__ERROR__", error_html), 200


@app.route("/admin/logout")
def admin_logout():
    session.pop("admin_logged_in", None)
    return redirect("/admin/login")


@app.route("/admin")
def admin_portal():
    gate = _require_admin()
    if gate:
        return gate
    try:
        rows = list_submissions(limit=200)
    except Exception as exc:
        log.error("Admin portal DB error: %s", exc)
        rows = []
    flash = request.args.get("flash", "")
    flash_type = request.args.get("ft", "ok")
    return _build_admin_html(rows, flash, flash_type), 200


@app.route("/admin/submission/<int:submission_id>")
def admin_submission_detail(submission_id: int):
    gate = _require_admin()
    if gate:
        return gate
    submission = get_submission_by_id(submission_id)
    if not submission:
        return ("Submission not found", 404)
    flash = request.args.get("flash", "")
    flash_type = request.args.get("ft", "ok")
    return _build_submission_detail_html(submission, flash, flash_type), 200


@app.route("/admin/submission/<int:submission_id>/save", methods=["POST"])
def admin_submission_save(submission_id: int):
    gate = _require_admin()
    if gate:
        return gate
    from urllib.parse import urlencode

    submission = get_submission_by_id(submission_id)
    if not submission:
        return ("Submission not found", 404)

    manual = _coerce_submission_manual_research(submission.get("manual_research"), request.form)
    status = request.form.get("status", "New Submission").strip() or "New Submission"
    if status not in SUBMISSION_STATUSES:
        status = "New Submission"

    update_submission(
        submission_id,
        status=status,
        report_notes=request.form.get("report_notes", "").strip(),
        manual_research=manual,
        last_error="",
    )
    return redirect(f"/admin/submission/{submission_id}?" + urlencode({"flash": "Submission updated.", "ft": "ok"}))


@app.route("/admin/submission/<int:submission_id>/generate", methods=["POST"])
def admin_submission_generate(submission_id: int):
    gate = _require_admin()
    if gate:
        return gate
    from urllib.parse import urlencode

    submission = get_submission_by_id(submission_id)
    if not submission:
        return ("Submission not found", 404)

    try:
        _launch_submission_audit(submission_id)
        return redirect(f"/admin/submission/{submission_id}?" + urlencode({"flash": f"Report generation started for submission #{submission_id}.", "ft": "ok"}))
    except Exception as exc:
        log.error("Manual generation failed for submission %s: %s", submission_id, exc)
        update_submission(submission_id, status="Research Required", last_error=str(exc)[:5000])
        return redirect(f"/admin/submission/{submission_id}?" + urlencode({"flash": f"Could not start report generation: {str(exc)[:120]}", "ft": "err"}))


@app.route("/admin/submission/<int:submission_id>/download/<kind>")
def admin_submission_download(submission_id: int, kind: str):
    gate = _require_admin()
    if gate:
        return gate
    submission = get_submission_by_id(submission_id)
    if not submission:
        return ("Submission not found", 404)

    path = submission.get("report_path") if kind == "pdf" else submission.get("docx_path") if kind == "docx" else None
    if kind not in {"pdf", "docx"}:
        return ("Unsupported download type", 400)
    if not path or not os.path.isfile(path):
        return ("File not found", 404)
    return send_file(path, as_attachment=True)


@app.route("/admin/trigger", methods=["POST"])
def admin_trigger():
    gate = _require_admin()
    if gate:
        return gate

    from urllib.parse import urlencode

    business_name = request.form.get("business_name", "").strip()
    website_url = _normalise_url(request.form.get("website_url", ""))
    contact_email = request.form.get("contact_email", "").strip()

    if not website_url:
        msg = "Website URL is required to create a manual submission."
        return redirect("/admin?" + urlencode({"flash": msg, "ft": "err"}))

    if not business_name and website_url:
        _u = website_url.lower()
        for _pfx in ("https://www.", "http://www.", "https://", "http://"):
            if _u.startswith(_pfx):
                _u = _u[len(_pfx):]
                break
        business_name = _u.rstrip("/").capitalize()

    parsed = {
        "business_name": business_name or "Manual Submission",
        "website_url": website_url,
        "contact_email": contact_email,
        "target_market": request.form.get("target_market", "").strip(),
        "monthly_ad_budget": request.form.get("monthly_ad_budget", "0").strip() or "0",
        "email_list_size": request.form.get("email_list_size", "0").strip() or "0",
        "email_frequency": request.form.get("email_frequency", "").strip(),
        "competitor_urls": request.form.get("competitor_urls", "").strip(),
        "biggest_challenge": request.form.get("biggest_challenge", "").strip(),
        "phone": "",
        "marketing_consent": "no",
    }

    try:
        submission_id, config = _save_submission_from_parsed(parsed, source="admin_manual", raw_payload=parsed)
        update_submission(submission_id, status="Ready to Generate")
        _notify_admin_new_submission(submission_id, config.client_name, config.contact_email, config.website_url or config.linktree_url, "admin_manual", parsed)
    except Exception as exc:
        log.error("Admin trigger failed: %s", exc)
        msg = f"Could not create manual submission: {str(exc)[:100]}"
        return redirect("/admin?" + urlencode({"flash": msg, "ft": "err"}))

    return redirect(f"/admin/submission/{submission_id}?" + urlencode({"flash": "Submission created. Review details, then generate the report when ready.", "ft": "ok"}))


@app.route("/admin/clear-rate-limit", methods=["POST"])
def admin_clear_rate_limit():
    gate = _require_admin()
    if gate:
        return gate

    body = request.get_json(force=True, silent=True) or {}
    email = (body.get("email") or "").strip().lower()
    website_url = (body.get("website_url") or "").strip().lower()

    if not email and not website_url:
        return jsonify({"error": "provide at least one of: email, website_url"}), 400

    try:
        from intake.rate_limiter import _connect
        deleted = 0
        with _connect() as conn:
            if email:
                cur = conn.execute(
                    "DELETE FROM rate_limit_log WHERE LOWER(email) = ?", (email,)
                )
                deleted += cur.rowcount
            if website_url:
                cur = conn.execute(
                    "DELETE FROM rate_limit_log WHERE LOWER(website_url) LIKE ?",
                    (f"%{website_url}%",)
                )
                deleted += cur.rowcount
        return jsonify({
            "success": True,
            "cleared": deleted,
            "email": email or None,
            "website_url": website_url or None,
        })
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


# ══════════════════════════════════════════════════════════════════
#  REJECTION EMAIL HELPER
# ══════════════════════════════════════════════════════════════════

def _send_rejection_email(to_addr: str, client_name: str, reason: str):
    """Send a friendly rate-limit rejection notice to the client."""
    if not to_addr:
        return
    subject = "Your C.A.S.H. Report Request — Action Required"
    body = (
        f"Hi {client_name},\n\n"
        f"Thank you for submitting a C.A.S.H. Report request.\n\n"
        f"Unfortunately your request could not be processed right now:\n\n"
        f"{reason}\n\n"
        f"If you have questions, reach us at: gmg@goguerrilla.xyz\n\n"
        f"— C.A.S.H. Report by GMG · goguerrilla.xyz"
    )
    if _send_smtp_message(to_addr, subject, body):
        log.info("Rejection email sent to %s", to_addr)


# ══════════════════════════════════════════════════════════════════
#  ENTRY POINT
# ══════════════════════════════════════════════════════════════════

if __name__ == "__main__":
    port = int(os.environ.get("PORT", 5000))
    log.info("Starting C.A.S.H. Webhook Listener on http://0.0.0.0:%d", port)
    log.info("  POST /webhook       — Typeform webhook target")
    log.info("  GET  /health        — health check")
    log.info("  GET  /export-emails — opted-in email CSV (key-protected)")
    log.info("  GET  /admin         — admin portal (password-protected)")
    wh_secret  = os.environ.get("TYPEFORM_WEBHOOK_SECRET", "")
    exp_secret  = os.environ.get("EXPORT_SECRET_KEY", "")
    admin_pwd   = os.environ.get("ADMIN_PASSWORD", "")
    db_url     = os.environ.get("DATABASE_URL", "")
    log.info("  Signature verification : %s", "ON" if wh_secret else "OFF (set TYPEFORM_WEBHOOK_SECRET)")
    log.info("  Email export key       : %s", "SET" if exp_secret else "NOT SET — /export-emails will return 503")
    log.info("  Admin password         : %s", "SET" if admin_pwd else "NOT SET — /admin will return 503")
    beta_mode  = os.environ.get("BETA_DOCX_ONLY", "").strip().lower() == "true"
    log.info("  Output format          : %s", "DOCX only (BETA_DOCX_ONLY=true)" if beta_mode else "PDF (default)")
    log.info("  Database backend       : %s", f"Postgres ({db_url[:30]}...)" if db_url else "SQLite (cash_clients.db)")
    app.run(host="0.0.0.0", port=port, debug=False, threaded=True)
