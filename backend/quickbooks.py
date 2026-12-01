"""QuickBooks Online sandbox connection check."""

from datetime import date
import os

import requests


CALLBACK_PATH = "/admin/integrations/quickbooks/callback"
AUTHORIZE_URL = "https://appcenter.intuit.com/connect/oauth2"
TOKEN_URL = "https://oauth.platform.intuit.com/oauth2/v1/tokens/bearer"
SANDBOX_URL = "https://sandbox-quickbooks.api.intuit.com"


def settings():
    return tuple(os.getenv(name, "").strip() for name in (
        "QBO_SANDBOX_CLIENT_ID", "QBO_SANDBOX_CLIENT_SECRET", "QBO_SANDBOX_REDIRECT_URI",
    ))


def check_profit_and_loss(code: str, realm: str, start: date, end: date):
    client_id, secret, callback = settings()
    token_response = requests.post(
        TOKEN_URL, auth=(client_id, secret), timeout=15,
        headers={"Accept": "application/json"},
        data={"grant_type": "authorization_code", "code": code, "redirect_uri": callback},
    )
    token_response.raise_for_status()
    token = token_response.json()["access_token"]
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
