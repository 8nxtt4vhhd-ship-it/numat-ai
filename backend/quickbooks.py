"""Saved QuickBooks Online connection and P&L retrieval."""

from contextlib import closing
from calendar import monthrange
from datetime import date
from decimal import Decimal
import hashlib
import json
import logging
import os
from pathlib import Path
import sqlite3

import requests


CALLBACK_PATH = "/admin/integrations/quickbooks/callback"
AUTHORIZE_URL = "https://appcenter.intuit.com/connect/oauth2"
TOKEN_URL = "https://oauth.platform.intuit.com/oauth2/v1/tokens/bearer"
SANDBOX_URL = "https://sandbox-quickbooks.api.intuit.com"
PRODUCTION_URL = "https://quickbooks.api.intuit.com"
STORE = Path(__file__).resolve().parent / "data" / ".quickbooks-sandbox.sqlite3"
LOGGER = logging.getLogger("uvicorn.error").getChild("quickbooks")


def _log_intuit_response(operation, response):
    transaction_id = response.headers.get("intuit_tid")
    if transaction_id:
        level = logging.WARNING if response.status_code >= 400 else logging.INFO
        LOGGER.log(level, "QuickBooks %s HTTP %d intuit_tid=%r",
                   operation, response.status_code, transaction_id)


def production():
    return os.getenv("QBO_ENVIRONMENT", "").strip().lower() == "production"


def store_path():
    return STORE.with_name(".quickbooks-production.sqlite3") if production() else STORE


def settings():
    prefix = "QBO_PRODUCTION_" if production() else "QBO_SANDBOX_"
    return tuple(os.getenv(name, "").strip() for name in (
        prefix + "CLIENT_ID", prefix + "CLIENT_SECRET", prefix + "REDIRECT_URI",
    ))


def _tokens(data):
    client_id, secret, _ = settings()
    token_response = requests.post(
        TOKEN_URL, auth=(client_id, secret), timeout=15,
        headers={"Accept": "application/json"},
        data=data,
    )
    _log_intuit_response(data["grant_type"], token_response)
    token_response.raise_for_status()
    return token_response.json()


def _store():
    path = store_path()
    fd = os.open(path, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
    finally:
        os.close(fd)
    db = sqlite3.connect(path, timeout=20)
    try:
        db.execute("""
            CREATE TABLE IF NOT EXISTS connection (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                client_id TEXT NOT NULL, realm TEXT NOT NULL, refresh_token TEXT NOT NULL
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS monthly (
                client_id TEXT NOT NULL, realm TEXT NOT NULL, month TEXT NOT NULL,
                actual TEXT NOT NULL, estimates TEXT NOT NULL DEFAULT '{}',
                issued TEXT, final TEXT,
                PRIMARY KEY (client_id, realm, month)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS closed_month (
                client_id TEXT NOT NULL, realm TEXT NOT NULL, month TEXT NOT NULL,
                PRIMARY KEY (client_id, realm, month)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS account_mapping (
                client_id TEXT NOT NULL, realm TEXT NOT NULL, account TEXT NOT NULL, heading TEXT NOT NULL,
                PRIMARY KEY (client_id, realm, account)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS flash_snapshot (
                client_id TEXT NOT NULL, realm TEXT NOT NULL, month TEXT NOT NULL, snapshot TEXT NOT NULL,
                PRIMARY KEY (client_id, realm, month)
            )
        """)
        db.execute("""
            CREATE TABLE IF NOT EXISTS final_snapshot (
                client_id TEXT NOT NULL, realm TEXT NOT NULL, month TEXT NOT NULL,
                comments TEXT NOT NULL DEFAULT '{}', snapshot TEXT,
                PRIMARY KEY (client_id, realm, month)
            )
        """)
    except sqlite3.Error:
        db.close()
        raise
    return db


def connected():
    if not store_path().exists():
        return False
    with closing(_store()) as db:
        return db.execute(
            "SELECT 1 FROM connection WHERE client_id = ?", (settings()[0],),
        ).fetchone() is not None


def connect_and_check(code: str, realm: str, start: date, end: date):
    client_id, _, callback = settings()
    tokens = _tokens({"grant_type": "authorization_code", "code": code, "redirect_uri": callback})
    report = _profit_and_loss(tokens["access_token"], realm, start, end)
    with closing(_store()) as db, db:
        db.execute("INSERT OR REPLACE INTO connection VALUES (1, ?, ?, ?)",
                   (client_id, realm, tokens["refresh_token"]))
    return report


def refresh_profit_and_loss(start: date, end: date):
    _, realm, token = _refresh_access()
    return _profit_and_loss(token, realm, start, end)


def _refresh_access():
    # Serialize refreshes so overlapping requests cannot use stale rotated tokens.
    with closing(_store()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        connection = db.execute(
            "SELECT realm, refresh_token FROM connection WHERE client_id = ?", (settings()[0],),
        ).fetchone()
        if connection is None:
            raise ValueError("No saved QuickBooks connection")
        realm, refresh_token = connection
        tokens = _tokens({"grant_type": "refresh_token", "refresh_token": refresh_token})
        db.execute("UPDATE connection SET refresh_token = ? WHERE id = 1", (tokens["refresh_token"],))
    # Commit the rotated token before fetching the report, which can fail independently.
    return settings()[0], realm, tokens["access_token"]


def monthly_import(start: date, end: date):
    count = (end.year - start.year) * 12 + end.month - start.month + 1
    if not 1 <= count <= 12 or end.replace(day=1) > date.today().replace(day=1):
        raise ValueError("Choose up to 12 months, ending in the current month or earlier.")
    client_id, realm, access = _refresh_access()
    with closing(_store()) as db:
        closed = {row[0] for row in db.execute(
            "SELECT month FROM closed_month WHERE client_id = ? AND realm = ?", (client_id, realm),
        )}
    month = start.replace(day=1)
    reports = []
    for index in range(count):
        key = month.isoformat()[:7]
        if key not in closed:
            last = month.replace(day=monthrange(month.year, month.month)[1])
            report = _profit_and_loss(access, realm, month, last)
            report_lines(report)
            reports.append((client_id, realm, key, json.dumps(report)))
        if index + 1 < count:
            month = date(month.year + (month.month == 12), month.month % 12 + 1, 1)
    with closing(_store()) as db, db:
        db.executemany("""
            INSERT INTO monthly (client_id, realm, month, actual) VALUES (?, ?, ?, ?)
            ON CONFLICT(client_id, realm, month) DO UPDATE SET actual = excluded.actual
            WHERE NOT EXISTS (SELECT 1 FROM closed_month AS c WHERE
                c.client_id = excluded.client_id AND c.realm = excluded.realm AND c.month = excluded.month)
        """, reports)
        return db.total_changes


def cached_year(start_year):
    if not connected():
        return {}
    with closing(_store()) as db:
        return {month: (json.loads(actual), bool(closed)) for month, actual, closed in db.execute("""
            SELECT m.month, m.actual, c.month IS NOT NULL
            FROM monthly AS m JOIN connection USING(client_id, realm)
            LEFT JOIN closed_month AS c USING(client_id, realm, month)
            WHERE m.client_id = ? AND m.month BETWEEN ? AND ?
        """, (settings()[0], f"{start_year:04d}-04", f"{start_year + 1:04d}-03"))}


def account_mappings():
    if not connected():
        return {}
    with closing(_store()) as db:
        return dict(db.execute("""
            SELECT account, heading FROM account_mapping
            JOIN connection USING(client_id, realm) WHERE client_id = ?
        """, (settings()[0],)))


def save_account_mapping(month, account, heading, allowed_accounts):
    with closing(_store()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        realm = _active_realm(db)
        record = _month_record(db, month)
        if not realm or not record or account not in allowed_accounts(json.loads(record[0])):
            raise ValueError("This account is no longer available to map.")
        key = (settings()[0], realm[0], account)
        if db.execute("""
            SELECT 1 FROM closed_month AS c JOIN monthly AS m USING(client_id, realm, month)
            WHERE c.client_id = ? AND c.realm = ?
        """, key[:2]).fetchone():
            reports = db.execute("""
                SELECT actual FROM closed_month AS c JOIN monthly AS m USING(client_id, realm, month)
                WHERE c.client_id = ? AND c.realm = ?
            """, key[:2])
            if any(account in report_lines(json.loads(raw)) for (raw,) in reports):
                raise ValueError("Reopen affected closed months before mapping this account.")
        result = db.execute("INSERT OR IGNORE INTO account_mapping VALUES (?, ?, ?, ?)", (*key, heading))
        if not result.rowcount:
            raise ValueError("This account has already been mapped. Refresh the page.")


def set_month_closed(month, close):
    with closing(_store()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        realm = _active_realm(db)
        if not realm or not _month_record(db, month):
            raise ValueError("Sync this month before closing it.")
        key = (settings()[0], realm[0], month)
        if close:
            db.execute("INSERT OR IGNORE INTO closed_month VALUES (?, ?, ?)", key)
        else:
            db.execute("DELETE FROM closed_month WHERE client_id = ? AND realm = ? AND month = ?", key)


def report_lines(report, *, include_blank=True):
    """Account detail only. Headers and subtotals must not be counted as accounts."""
    lines = {}

    def visit(rows, section=""):
        for row in rows:
            if row.get("type") == "Section":
                heading = row.get("Header", {}).get("ColData", [{}])[0].get("value", "")
                visit(row.get("Rows", {}).get("Row", []), heading or section)
            elif row.get("type") == "Data":
                label, amount = row["ColData"][:2]
                account = label.get("id")
                if not account:
                    if not amount.get("value"):
                        continue
                    raise ValueError("QuickBooks returned an account line without an ID.")
                if account in lines:
                    raise ValueError("QuickBooks returned duplicate account lines.")
                if not include_blank and amount.get("value") in (None, ""):
                    continue
                value = Decimal(amount.get("value") or "0")
                if not value.is_finite():
                    raise ValueError("QuickBooks returned an invalid amount.")
                lines[account] = [section, label["value"], str(value)]

    visit(report.get("Rows", {}).get("Row", []))
    return lines


def _active_realm(db):
    return db.execute("SELECT realm FROM connection WHERE client_id = ?", (settings()[0],)).fetchone()


def months():
    if not connected():
        return []
    with closing(_store()) as db:
        return [row[0] for row in db.execute("""
            SELECT month FROM monthly WHERE client_id = ? AND realm = (
                SELECT realm FROM connection WHERE client_id = ?
            ) ORDER BY month DESC
        """, (settings()[0], settings()[0]))]


def _month_record(db, month):
    return db.execute("""
        SELECT actual, estimates, issued, final FROM monthly WHERE client_id = ? AND realm = (
            SELECT realm FROM connection WHERE client_id = ?
        ) AND month = ?
    """, (settings()[0], settings()[0], month)).fetchone()


def _flash_history(db, client_id, realm, month, currency, months=36):
    year, month_number = map(int, month.split("-"))
    first_index = year * 12 + month_number - 1 - months
    first = f"{first_index // 12:04d}-{first_index % 12 + 1:02d}"
    history = {}
    for key, raw in db.execute("""
        SELECT month, actual FROM monthly
        WHERE client_id = ? AND realm = ? AND month >= ? AND month < ?
    """, (client_id, realm, first, month)):
        report = json.loads(raw)
        if report.get("Header", {}).get("Currency", "") == currency:
            history[key] = report
    return history


def flash_snapshot(month):
    if not connected():
        return None
    with closing(_store()) as db:
        realm = _active_realm(db)
        if not realm:
            return None
        key = (settings()[0], realm[0], month)
        row = db.execute(
            "SELECT snapshot FROM flash_snapshot WHERE client_id = ? AND realm = ? AND month = ?", key,
        ).fetchone()
        if not row:
            return None
        snapshot = json.loads(row[0])
        if not snapshot["issued"]:
            snapshot["history"] = _flash_history(db, *key, snapshot["currency"])
        return snapshot


def final_snapshot(month, action="", field="", value="", revision="", validate_report=None, *,
                   live=False, include_growth_history=False, include_insight_history=False):
    from management_growth import HISTORY_MONTHS

    if not connected():
        return None
    with closing(_store()) as db, db:
        db.execute("BEGIN IMMEDIATE" if action else "BEGIN")
        realm = _active_realm(db)
        if not realm:
            return None
        key = (settings()[0], realm[0], month)
        row = db.execute("""
            SELECT comments, snapshot FROM final_snapshot WHERE client_id = ? AND realm = ? AND month = ?
        """, key).fetchone()
        if row and row[1] is not None and not live:
            if action:
                raise ValueError("The issued Final report is locked.")
            snapshot = json.loads(row[1])
            if include_insight_history:
                cached = _flash_history(db, *key, snapshot["currency"], months=12)
                snapshot["insight_history"] = {**snapshot["history"], **cached}
            if include_growth_history:
                cached = _flash_history(db, *key, snapshot["currency"], months=HISTORY_MONTHS)
                missing = {period: report for period, report in cached.items() if period not in snapshot["history"]}
                if missing:
                    snapshot["growth_history"] = {**missing, **snapshot["history"]}
            return snapshot
        source = _month_record(db, month)
        if source is None:
            return None
        report = json.loads(source[0])
        currency = report.get("Header", {}).get("Currency", "")
        mappings = dict(db.execute(
            "SELECT account, heading FROM account_mapping WHERE client_id = ? AND realm = ?", key[:2],
        ))
        flash_row = db.execute(
            "SELECT snapshot FROM flash_snapshot WHERE client_id = ? AND realm = ? AND month = ?", key,
        ).fetchone()
        flash = json.loads(flash_row[0]) if flash_row else None
        if flash and not flash["issued"]:
            flash = flash.get("previous_issue")
        if flash and flash["currency"] != currency:
            flash = None
        if flash:
            flash = {field: flash[field] for field in ("report", "estimates", "mappings")}
        comments = json.loads(row[0]) if row else {}
        snapshot = dict(month=month, report=report, mappings=mappings, estimates={}, issued=False,
                        currency=currency, history=_flash_history(db, *key, currency, months=HISTORY_MONTHS),
                        flash=flash, comments=comments, kind="Final")
        snapshot["revision"] = hashlib.sha256(json.dumps(snapshot, sort_keys=True).encode()).hexdigest()
        if action == "comment":
            if len(value) > 2000:
                raise ValueError("Keep comments to 2,000 characters.")
            if value.strip():
                comments[field] = value.strip()
            else:
                comments.pop(field, None)
            db.execute("""
                INSERT INTO final_snapshot (client_id, realm, month, comments) VALUES (?, ?, ?, ?)
                ON CONFLICT(client_id, realm, month) DO UPDATE SET comments = excluded.comments
            """, (*key, json.dumps(comments)))
        elif action == "issue":
            if revision != snapshot["revision"]:
                raise ValueError("The figures or comments changed. Reload Final and review them before issuing.")
            validate_report(report, mappings)
            snapshot["issued"] = True
            db.execute("""
                INSERT INTO final_snapshot (client_id, realm, month, comments, snapshot) VALUES (?, ?, ?, ?, ?)
                ON CONFLICT(client_id, realm, month) DO UPDATE SET
                    comments = excluded.comments, snapshot = excluded.snapshot
            """, (*key, json.dumps(comments), json.dumps(snapshot)))
        elif action:
            raise ValueError("Unknown Final action.")
        return snapshot


def change_flash(month, action, field="", value="", validate_report=None):
    with closing(_store()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        realm = _active_realm(db)
        if not realm:
            raise ValueError("Connect QuickBooks before creating a Flash.")
        key = (settings()[0], realm[0], month)
        row = db.execute(
            "SELECT snapshot FROM flash_snapshot WHERE client_id = ? AND realm = ? AND month = ?", key,
        ).fetchone()
        if action == "create":
            actual = _month_record(db, month)
            if row or not actual:
                raise ValueError("This month already has a Flash or has not been synced.")
            report = json.loads(actual[0])
            mappings = dict(db.execute(
                "SELECT account, heading FROM account_mapping WHERE client_id = ? AND realm = ?", key[:2],
            ))
            validate_report(report, mappings)
            snapshot = dict(month=month, report=report, mappings=mappings, estimates={}, notes={},
                            currency=report.get("Header", {}).get("Currency", ""), issued=False)
            db.execute("INSERT INTO flash_snapshot VALUES (?, ?, ?, ?)", (*key, json.dumps(snapshot)))
            return
        if not row:
            raise ValueError("Create this month's Flash first.")
        snapshot = json.loads(row[0])
        if action == "reopen":
            if not snapshot["issued"]:
                raise ValueError("This Flash is already open for editing.")
            snapshot["previous_issue"] = {
                field: snapshot[field] for field in ("report", "mappings", "estimates", "currency")
            }
            snapshot["issued"] = False
        elif snapshot["issued"]:
            raise ValueError("The issued Flash is locked.")
        elif action == "estimate":
            from management_pnl import estimate_code

            lines = report_lines(snapshot["report"])
            if field not in lines and not estimate_code(field, lines):
                raise ValueError("This account is outside the snapshot.")
            if value.strip():
                amount = Decimal(value)
                if not amount.is_finite() or abs(amount) >= 10**15 or amount != amount.quantize(Decimal("0.01")):
                    raise ValueError("Enter an amount with up to two decimal places.")
                snapshot["estimates"][field] = str(amount)
            else:
                snapshot["estimates"].pop(field, None)
        elif action == "note":
            if len(value) > 2000:
                raise ValueError("Keep notes to 2,000 characters.")
            snapshot["notes"][field] = value.strip()
        elif action == "issue":
            snapshot["history"] = _flash_history(db, *key, snapshot["currency"])
            snapshot["issued"] = True
        else:
            raise ValueError("Unknown Flash action.")
        db.execute("UPDATE flash_snapshot SET snapshot = ? WHERE client_id = ? AND realm = ? AND month = ?",
                   (json.dumps(snapshot), *key))


def month_view(month):
    previous = f"{int(month[:4]) - 1:04d}{month[4:]}"
    with closing(_store()) as db:
        record = _month_record(db, month)
        prior = _month_record(db, previous)
    if not record:
        raise ValueError("Import this month first.")
    actual, estimates, issued, final = map(lambda v: json.loads(v) if v is not None else None, record)
    return (report_lines(actual), estimates, issued, final,
            (report_lines(json.loads(prior[3] or prior[0])) if prior else None),
            actual.get("Header", {}).get("Currency", ""))


def update_month(month, action, account="", amount=""):
    with closing(_store()) as db, db:
        db.execute("BEGIN IMMEDIATE")
        record = _month_record(db, month)
        realm = _active_realm(db)
        if not record or not realm:
            raise ValueError("Import this month first.")
        actual, estimates, issued, final = record
        lines = report_lines(json.loads(actual))
        estimates = json.loads(estimates)
        key = (settings()[0], realm[0], month)
        where = " WHERE client_id = ? AND realm = ? AND month = ?"
        if action == "estimate" and issued is None and final is None and account:
            if amount.strip():
                if account not in lines:
                    raise ValueError("This account is no longer in the latest import.")
                value = Decimal(amount)
                if not value.is_finite() or abs(value) >= 10**15 or value != value.quantize(Decimal("0.01")):
                    raise ValueError("Enter a valid amount with up to two decimal places.")
                estimates[account] = str(value)
            else:
                estimates.pop(account, None)
            db.execute("UPDATE monthly SET estimates = ?" + where, (json.dumps(estimates), *key))
        elif action == "issue" and issued is None and final is None:
            if not estimates.keys() <= lines.keys():
                raise ValueError("Clear estimates for accounts missing from the latest import before issuing.")
            flash = {account: [section, label, estimates.get(account, value)]
                     for account, (section, label, value) in lines.items()}
            db.execute("UPDATE monthly SET issued = ?" + where, (json.dumps(flash), *key))
        elif action == "final" and final is None:
            db.execute("UPDATE monthly SET final = ?" + where, (actual, *key))
        else:
            raise ValueError("This action is unavailable for the current month status.")


def _profit_and_loss(token: str, realm: str, start: date, end: date):
    response = requests.get(
        f"{PRODUCTION_URL if production() else SANDBOX_URL}/v3/company/{realm}/reports/ProfitAndLoss",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        params={"start_date": start.isoformat(), "end_date": end.isoformat(), "accounting_method": "Accrual"},
        timeout=20,
    )
    _log_intuit_response("ProfitAndLoss", response)
    response.raise_for_status()
    report = response.json()
    if report.get("Header", {}).get("ReportName") != "ProfitAndLoss":
        raise ValueError("Expected a Profit and Loss report")
    return report
