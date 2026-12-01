"""Saved QuickBooks Online sandbox connection and P&L retrieval."""

from contextlib import closing
from datetime import date
import os
from pathlib import Path
import sqlite3

import requests


CALLBACK_PATH = "/admin/integrations/quickbooks/callback"
AUTHORIZE_URL = "https://appcenter.intuit.com/connect/oauth2"
TOKEN_URL = "https://oauth.platform.intuit.com/oauth2/v1/tokens/bearer"
SANDBOX_URL = "https://sandbox-quickbooks.api.intuit.com"
STORE = Path(__file__).resolve().parent / "data" / ".quickbooks-sandbox.sqlite3"


def settings():
    return tuple(os.getenv(name, "").strip() for name in (
        "QBO_SANDBOX_CLIENT_ID", "QBO_SANDBOX_CLIENT_SECRET", "QBO_SANDBOX_REDIRECT_URI",
    ))


def _tokens(data):
    client_id, secret, _ = settings()
    token_response = requests.post(
        TOKEN_URL, auth=(client_id, secret), timeout=15,
        headers={"Accept": "application/json"},
        data=data,
    )
    token_response.raise_for_status()
    return token_response.json()


def _store():
    fd = os.open(STORE, os.O_CREAT | os.O_RDWR | os.O_NOFOLLOW, 0o600)
    try:
        os.fchmod(fd, 0o600)
    finally:
        os.close(fd)
    db = sqlite3.connect(STORE, timeout=20)
    try:
        db.execute("""
            CREATE TABLE IF NOT EXISTS connection (
                id INTEGER PRIMARY KEY CHECK (id = 1),
                client_id TEXT NOT NULL, realm TEXT NOT NULL, refresh_token TEXT NOT NULL
            )
        """)
    except sqlite3.Error:
        db.close()
        raise
    return db


def connected():
    if not STORE.exists():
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
    return _profit_and_loss(tokens["access_token"], realm, start, end)


def _profit_and_loss(token: str, realm: str, start: date, end: date):
    response = requests.get(
        f"{SANDBOX_URL}/v3/company/{realm}/reports/ProfitAndLoss",
        headers={"Authorization": f"Bearer {token}", "Accept": "application/json"},
        params={"start_date": start.isoformat(), "end_date": end.isoformat(), "accounting_method": "Accrual"},
        timeout=20,
    )
    response.raise_for_status()
    report = response.json()
    if report.get("Header", {}).get("ReportName") != "ProfitAndLoss":
        raise ValueError("Expected a Profit and Loss report")
    return report
