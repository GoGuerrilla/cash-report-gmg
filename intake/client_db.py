"""
C.A.S.H. Report by GMG — Client Database
Saves audit results to a local SQLite database (cash_clients.db).

This module now supports two data shapes:
- legacy `clients` rows for completed audit history
- `submissions` rows for the manual-review workflow
"""
import json
import os
import re
import sqlite3
from datetime import date, datetime
from typing import Any, Dict, List, Optional

DB_PATH = os.path.join(os.path.dirname(os.path.dirname(__file__)), "cash_clients.db")


# ── Connection helpers ───────────────────────────────────────────

def _connect() -> sqlite3.Connection:
    conn = sqlite3.connect(DB_PATH)
    conn.row_factory = sqlite3.Row
    return conn


# ── Schema helpers ───────────────────────────────────────────────

def ensure_schema():
    """Create the tables if they don't exist, and migrate any missing columns."""
    with _connect() as conn:
        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS clients (
                id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                client_name        TEXT NOT NULL,
                email              TEXT,
                phone_number       TEXT,
                marketing_consent  INTEGER,
                business_type      TEXT,
                website            TEXT,
                audit_score        INTEGER,
                audit_grade        TEXT,
                audit_date         TEXT,
                report_path        TEXT,
                cash_c             INTEGER,
                cash_a             INTEGER,
                cash_s             INTEGER,
                cash_h             INTEGER,
                icp_score          INTEGER,
                brand_score        INTEGER,
                seo_score          INTEGER,
                geo_score          INTEGER,
                created_at         TEXT
            )
            """
        )
        existing = {row[1] for row in conn.execute("PRAGMA table_info(clients)")}
        for col, defn in [
            ("phone_number", "TEXT"),
            ("marketing_consent", "INTEGER"),
            ("overall_score", "REAL"),
            ("gbp_place_id", "TEXT"),
        ]:
            if col not in existing:
                conn.execute(f"ALTER TABLE clients ADD COLUMN {col} {defn}")

        conn.execute(
            """
            CREATE TABLE IF NOT EXISTS submissions (
                id                 INTEGER PRIMARY KEY AUTOINCREMENT,
                source             TEXT,
                client_name        TEXT NOT NULL,
                email              TEXT,
                phone_number       TEXT,
                marketing_consent  INTEGER,
                business_type      TEXT,
                website            TEXT,
                status             TEXT,
                intake_payload     TEXT,
                normalized_payload TEXT,
                manual_research    TEXT,
                report_notes       TEXT,
                report_path        TEXT,
                docx_path          TEXT,
                audit_score        INTEGER,
                audit_grade        TEXT,
                last_error         TEXT,
                created_at         TEXT,
                updated_at         TEXT,
                generated_at       TEXT,
                delivered_at       TEXT
            )
            """
        )
        existing_submissions = {row[1] for row in conn.execute("PRAGMA table_info(submissions)")}
        for col, defn in [
            ("source", "TEXT"),
            ("status", "TEXT"),
            ("intake_payload", "TEXT"),
            ("normalized_payload", "TEXT"),
            ("manual_research", "TEXT"),
            ("report_notes", "TEXT"),
            ("report_path", "TEXT"),
            ("docx_path", "TEXT"),
            ("audit_score", "INTEGER"),
            ("audit_grade", "TEXT"),
            ("last_error", "TEXT"),
            ("updated_at", "TEXT"),
            ("generated_at", "TEXT"),
            ("delivered_at", "TEXT"),
        ]:
            if col not in existing_submissions:
                conn.execute(f"ALTER TABLE submissions ADD COLUMN {col} {defn}")
        conn.commit()


# ── JSON helpers ────────────────────────────────────────────────

def _json_dumps(value: Any) -> str:
    return json.dumps(value or {}, ensure_ascii=False)


def _json_loads(value: Any) -> Any:
    if not value:
        return {}
    if isinstance(value, (dict, list)):
        return value
    try:
        return json.loads(value)
    except Exception:
        return {}


# ── Legacy client/audit history helpers ─────────────────────────

def save_intake_record(
    client_name: str,
    email: str,
    phone_number: str = "",
    marketing_consent: bool = False,
    business_type: str = "",
    website: str = "",
) -> int:
    """
    Insert a legacy client record immediately after intake.
    Retained for backwards compatibility with CLI intake flows.
    """
    ensure_schema()
    now = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    with _connect() as conn:
        cur = conn.execute(
            """
            INSERT INTO clients
                (client_name, email, phone_number, marketing_consent,
                 business_type, website, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (
                client_name,
                email,
                phone_number,
                1 if marketing_consent else 0,
                business_type,
                website,
                now,
            ),
        )
        conn.commit()
        return cur.lastrowid


def get_gbp_place_id(website: str) -> str:
    if not website:
        return ""
    normalized = re.sub(r"^https?://", "", website.lower()).rstrip("/")
    try:
        ensure_schema()
        with _connect() as conn:
            row = conn.execute(
                """
                SELECT gbp_place_id FROM clients
                WHERE LOWER(REPLACE(REPLACE(website, 'https://', ''), 'http://', '')) = ?
                  AND gbp_place_id IS NOT NULL
                  AND gbp_place_id <> ''
                ORDER BY created_at DESC
                LIMIT 1
                """,
                (normalized,),
            ).fetchone()
        return row["gbp_place_id"] if row else ""
    except Exception:
        return ""


def save_audit_result(
    client_name: str,
    email: str,
    business_type: str,
    website: str,
    audit_data: Dict[str, Any],
    ai_insights: Dict[str, Any],
    report_path: str = "",
    audit_date: Optional[str] = None,
    gbp_place_id: str = "",
) -> int:
    ensure_schema()

    today = audit_date or date.today().isoformat()
    now = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")

    score = ai_insights.get("overall_score") or 0
    grade = ai_insights.get("overall_grade") or ""

    row = {
        "client_name": client_name,
        "email": email,
        "business_type": business_type,
        "website": website,
        "audit_score": int(score),
        "audit_grade": grade,
        "audit_date": today,
        "report_path": report_path,
        "cash_c": int(ai_insights.get("cash_c_score", 0)),
        "cash_a": int(ai_insights.get("cash_a_score", 0)),
        "cash_s": int(ai_insights.get("cash_s_score", 0)),
        "cash_h": int(ai_insights.get("cash_h_score", 0)),
        "icp_score": int(audit_data.get("icp", {}).get("score", 0)),
        "brand_score": int(audit_data.get("brand", {}).get("score", 0)),
        "seo_score": int(audit_data.get("seo", {}).get("score", 0)),
        "geo_score": int(audit_data.get("geo", {}).get("score", 0)),
        "gbp_place_id": gbp_place_id or None,
        "created_at": now,
    }

    with _connect() as conn:
        cur = conn.execute(
            """
            INSERT INTO clients (
                client_name, email, business_type, website,
                audit_score, audit_grade, audit_date, report_path,
                cash_c, cash_a, cash_s, cash_h,
                icp_score, brand_score, seo_score, geo_score,
                gbp_place_id, created_at
            ) VALUES (
                :client_name, :email, :business_type, :website,
                :audit_score, :audit_grade, :audit_date, :report_path,
                :cash_c, :cash_a, :cash_s, :cash_h,
                :icp_score, :brand_score, :seo_score, :geo_score,
                :gbp_place_id, :created_at
            )
            """,
            row,
        )
        conn.commit()
        return cur.lastrowid


def list_clients(limit: int = 50) -> List[dict]:
    ensure_schema()
    with _connect() as conn:
        rows = conn.execute(
            "SELECT * FROM clients ORDER BY created_at DESC LIMIT ?", (limit,)
        ).fetchall()
    return [dict(r) for r in rows]


def get_client_by_id(row_id: int) -> Optional[dict]:
    ensure_schema()
    with _connect() as conn:
        row = conn.execute("SELECT * FROM clients WHERE id = ?", (row_id,)).fetchone()
    return dict(row) if row else None


def get_opted_in_emails() -> List[dict]:
    ensure_schema()
    with _connect() as conn:
        rows = conn.execute(
            """
            SELECT email, client_name, business_type, website,
                   audit_score, audit_date, created_at
            FROM clients
            WHERE marketing_consent = 1
              AND email IS NOT NULL
              AND email <> ''
            ORDER BY created_at DESC
            """
        ).fetchall()
    return [dict(r) for r in rows]


# ── Manual-review workflow helpers ──────────────────────────────

def create_submission(
    *,
    source: str,
    client_name: str,
    email: str,
    phone_number: str = "",
    marketing_consent: bool = False,
    business_type: str = "",
    website: str = "",
    intake_payload: Optional[Dict[str, Any]] = None,
    normalized_payload: Optional[Dict[str, Any]] = None,
    manual_research: Optional[Dict[str, Any]] = None,
    report_notes: str = "",
    status: str = "New Submission",
) -> int:
    ensure_schema()
    now = datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ")
    with _connect() as conn:
        cur = conn.execute(
            """
            INSERT INTO submissions (
                source, client_name, email, phone_number, marketing_consent,
                business_type, website, status, intake_payload,
                normalized_payload, manual_research, report_notes,
                created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            (
                source,
                client_name,
                email,
                phone_number,
                1 if marketing_consent else 0,
                business_type,
                website,
                status,
                _json_dumps(intake_payload),
                _json_dumps(normalized_payload),
                _json_dumps(manual_research),
                report_notes,
                now,
                now,
            ),
        )
        conn.commit()
        return cur.lastrowid


def list_submissions(limit: int = 200) -> List[dict]:
    ensure_schema()
    with _connect() as conn:
        rows = conn.execute(
            "SELECT * FROM submissions ORDER BY created_at DESC LIMIT ?", (limit,)
        ).fetchall()
    results = []
    for row in rows:
        item = dict(row)
        item["intake_payload"] = _json_loads(item.get("intake_payload"))
        item["normalized_payload"] = _json_loads(item.get("normalized_payload"))
        item["manual_research"] = _json_loads(item.get("manual_research"))
        results.append(item)
    return results


def get_submission_by_id(row_id: int) -> Optional[dict]:
    ensure_schema()
    with _connect() as conn:
        row = conn.execute("SELECT * FROM submissions WHERE id = ?", (row_id,)).fetchone()
    if not row:
        return None
    item = dict(row)
    item["intake_payload"] = _json_loads(item.get("intake_payload"))
    item["normalized_payload"] = _json_loads(item.get("normalized_payload"))
    item["manual_research"] = _json_loads(item.get("manual_research"))
    return item


def update_submission(row_id: int, **fields) -> bool:
    ensure_schema()
    allowed = {
        "source", "client_name", "email", "phone_number", "marketing_consent",
        "business_type", "website", "status", "intake_payload",
        "normalized_payload", "manual_research", "report_notes", "report_path",
        "docx_path", "audit_score", "audit_grade", "last_error",
        "generated_at", "delivered_at",
    }
    updates = []
    params: List[Any] = []
    for key, value in fields.items():
        if key not in allowed:
            continue
        if key in {"intake_payload", "normalized_payload", "manual_research"}:
            value = _json_dumps(value)
        elif key == "marketing_consent":
            value = 1 if value else 0
        updates.append(f"{key} = ?")
        params.append(value)
    if not updates:
        return False
    updates.append("updated_at = ?")
    params.append(datetime.utcnow().strftime("%Y-%m-%dT%H:%M:%SZ"))
    params.append(row_id)
    with _connect() as conn:
        cur = conn.execute(
            f"UPDATE submissions SET {', '.join(updates)} WHERE id = ?",
            params,
        )
        conn.commit()
        return cur.rowcount > 0
