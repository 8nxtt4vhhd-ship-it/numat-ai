import json
import os
from pathlib import Path
import re
from threading import Lock, Thread
import time
from urllib.parse import quote

import requests
from dateutil import parser
from dotenv import load_dotenv
from requests.auth import HTTPBasicAuth

load_dotenv(dotenv_path=Path(__file__).with_name(".env"))

DEFAULT_FILEMAKER_MASTER_CACHE_PATH = Path(__file__).resolve().parent / "data" / "filemaker_master_cache.json"

_FILEMAKER_MASTER_DATA_CACHE = {
    "key": None,
    "expires_at": 0,
    "result": None,
}

_FILEMAKER_CUSTOMER_DATA_CACHE = {
    "key": None,
    "expires_at": 0,
    "result": None,
}
_FILEMAKER_MASTER_CACHE_LOCK = Lock()
_FILEMAKER_MASTER_DISK_WRITE_LOCK = Lock()


def get_filemaker_config():
    return {
        "url": os.getenv("FILEMAKER_URL", "").rstrip("/"),
        "database": os.getenv("FILEMAKER_DATABASE"),
        "username": os.getenv("FILEMAKER_USERNAME"),
        "password": os.getenv("FILEMAKER_PASSWORD"),
        "verify_ssl": get_bool_env("FILEMAKER_VERIFY_SSL", default=True),
        "orders_layout": os.getenv("FILEMAKER_ORDERS_LAYOUT"),
        "customer_field": os.getenv("FILEMAKER_CUSTOMER_FIELD", "customer"),
        "order_date_field": os.getenv("FILEMAKER_ORDER_DATE_FIELD", "order_date"),
        "amount_field": os.getenv("FILEMAKER_AMOUNT_FIELD", "amount"),
        "date_order": os.getenv("FILEMAKER_DATE_ORDER", "mdy").strip().lower(),
        "last_activity_content_field": os.getenv(
            "FILEMAKER_LAST_ACTIVITY_CONTENT_FIELD", ""
        ),
        "extra_fields": get_extra_fields(),
        "customers_layout": os.getenv("FILEMAKER_CUSTOMERS_LAYOUT", "").strip(),
        "customers_key_field": os.getenv("FILEMAKER_CUSTOMERS_KEY_FIELD", "PrimaryKey").strip(),
        "customers_name_field": os.getenv("FILEMAKER_CUSTOMERS_NAME_FIELD", "Company").strip(),
        "customers_parent_org_field": os.getenv("FILEMAKER_CUSTOMERS_PARENT_ORG_FIELD", "ai_parentOrg").strip(),
        "customers_city_field": os.getenv("FILEMAKER_CUSTOMERS_CITY_FIELD", "City").strip(),
        "customers_state_field": os.getenv("FILEMAKER_CUSTOMERS_STATE_FIELD", "State").strip(),
        "customers_country_field": os.getenv("FILEMAKER_CUSTOMERS_COUNTRY_FIELD", "Country").strip(),
        "customers_zip_field": os.getenv("FILEMAKER_CUSTOMERS_ZIP_FIELD", "ZIP Code").strip(),
        "customers_activity_status_field": os.getenv(
            "FILEMAKER_CUSTOMERS_ACTIVE_FIELD", "Active"
        ).strip(),
        "customers_type_field": os.getenv("FILEMAKER_CUSTOMERS_TYPE_FIELD", "Type").strip(),
        "customers_priority_field": os.getenv("FILEMAKER_CUSTOMERS_PRIORITY_FIELD", "a_Priority Rating").strip(),
        "customers_price_list_field": os.getenv("FILEMAKER_CUSTOMERS_PRICE_LIST_FIELD", "ai_PriceList").strip(),
        "contacts_layout": os.getenv("FILEMAKER_CONTACTS_LAYOUT", "").strip(),
        "contacts_key_field": os.getenv("FILEMAKER_CONTACTS_KEY_FIELD", "PrimaryKey").strip(),
        "contacts_customer_ref_field": os.getenv(
            "FILEMAKER_CONTACTS_CUSTOMER_REF_FIELD", "Co Ref"
        ).strip(),
        "contacts_name_field": os.getenv("FILEMAKER_CONTACTS_NAME_FIELD", "Name").strip(),
        "contacts_email_field": os.getenv(
            "FILEMAKER_CONTACTS_EMAIL_FIELD", "Email Address"
        ).strip(),
        "contacts_position_field": os.getenv(
            "FILEMAKER_CONTACTS_POSITION_FIELD", "Postion"
        ).strip(),
        "contacts_phone_field": os.getenv("FILEMAKER_CONTACTS_PHONE_FIELD", "Phone").strip(),
        "contacts_cell_field": os.getenv("FILEMAKER_CONTACTS_CELL_FIELD", "Cell").strip(),
        "contacts_active_field": os.getenv("FILEMAKER_CONTACTS_ACTIVE_FIELD", "Active").strip(),
        "contacts_unsubscribe_field": os.getenv(
            "FILEMAKER_CONTACTS_UNSUBSCRIBE_FIELD", "Unsubscribed"
        ).strip(),
        "contacts_scope_type_field": os.getenv(
            "FILEMAKER_CONTACTS_SCOPE_TYPE_FIELD", "ai_contactScope"
        ).strip(),
        "contacts_region_field": os.getenv("FILEMAKER_CONTACTS_REGION_FIELD", "ai_region").strip(),
        "contacts_function_field": os.getenv("FILEMAKER_CONTACTS_FUNCTION_FIELD", "ai_function").strip(),
        "contacts_influence_level_field": os.getenv(
            "FILEMAKER_CONTACTS_INFLUENCE_LEVEL_FIELD", "ai_influenceLevel"
        ).strip(),
        "contacts_seniority_field": os.getenv("FILEMAKER_CONTACTS_SENIORITY_FIELD", "ai_seniority").strip(),
        "contacts_coverage_notes_field": os.getenv(
            "FILEMAKER_CONTACTS_COVERAGE_NOTES_FIELD", "ai_coverageNotes"
        ).strip(),
        "contacts_outreach_angle_field": os.getenv(
            "FILEMAKER_CONTACTS_OUTREACH_ANGLE_FIELD", "ai_outreachAngle"
        ).strip(),
        "contacts_relationship_notes_field": os.getenv(
            "FILEMAKER_CONTACTS_RELATIONSHIP_NOTES_FIELD", "ai_notes"
        ).strip(),
        "contacts_preferred_contact_method_field": os.getenv(
            "FILEMAKER_CONTACTS_PREFERRED_CONTACT_METHOD_FIELD", ""
        ).strip(),
    }


def get_bool_env(name, default=True):
    value = os.getenv(name)

    if value is None:
        return default

    return value.strip().lower() in ["1", "true", "yes", "on"]


def get_extra_fields():
    raw_fields = os.getenv("FILEMAKER_EXTRA_FIELDS", "")
    fields = [
        field.strip()
        for field in raw_fields.split(",")
        if field.strip()
    ]
    activity_content_field = os.getenv("FILEMAKER_LAST_ACTIVITY_CONTENT_FIELD", "")

    if activity_content_field and activity_content_field not in fields:
        fields.append(activity_content_field)

    for freight_field in (
        "Orders::Status",
        "Arrival Date",
        "Despatch_date",
        "Incoming Freight",
        "Incoming Cost",
        "Outgoing Freight",
        "Outgoing Cost",
        "Act Arrival_Gross Weight",
        "Act Arrival_Nett Weight",
        "Act Arrival_Skids",
        "Act Arrival_Cages",
        "Despatch_Gross Wright",
        "Despatch_Nett Weight",
        "Despatch_No of Skids",
        "Despatch_No of Cages",
    ):
        if freight_field not in fields:
            fields.append(freight_field)

    return fields


def get_int_env(name, default):
    value = os.getenv(name)

    if value is None:
        return default

    try:
        return int(str(value).strip())
    except ValueError:
        return default


def has_filemaker_config():
    config = get_filemaker_config()
    return all([
        config["url"],
        config["database"],
        config["username"],
        config["password"],
    ])


def get_database_path(config):
    database = quote(config["database"], safe="")
    return f"{config['url']}/fmi/data/vLatest/databases/{database}"


def format_request_error(error):
    detail = str(error or "").strip()
    if detail:
        return f"{error.__class__.__name__}: {detail}"
    return error.__class__.__name__


def get_session_token():
    config = get_filemaker_config()

    if not has_filemaker_config():
        print("Missing FileMaker environment variables")
        return None

    url = f"{get_database_path(config)}/sessions"

    response = requests.post(
        url,
        auth=HTTPBasicAuth(config["username"], config["password"]),
        headers={"Content-Type": "application/json"},
        timeout=15,
        verify=config["verify_ssl"]
    )

    if response.status_code != 200:
        print(f"FileMaker login failed with status {response.status_code}")
        return None

    token = response.json()["response"]["token"]
    return token


def close_session(token):
    if not token:
        return

    config = get_filemaker_config()
    url = f"{get_database_path(config)}/sessions/{token}"

    try:
        requests.delete(
            url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=15,
            verify=config["verify_ssl"]
        )
    except requests.RequestException as error:
        print(f"FileMaker logout error: {format_request_error(error)}")


def check_filemaker_connection():
    if not has_filemaker_config():
        return {
            "configured": False,
            "connected": False,
            "status": "missing_config"
        }

    token = None

    try:
        token = get_session_token()
    except requests.RequestException as error:
        print(f"FileMaker connection error: {format_request_error(error)}")
        return {
            "configured": True,
            "connected": False,
            "status": get_request_error_status(error)
        }
    except (KeyError, ValueError):
        print("FileMaker login response was not in the expected format")
        return {
            "configured": True,
            "connected": False,
            "status": "invalid_response"
        }
    finally:
        close_session(token)

    return {
        "configured": True,
        "connected": bool(token),
        "status": "connected" if token else "login_failed"
    }


def fetch_layout_records(layout, limit=100, offset=1, sort_fields=None):
    if not layout:
        return {
            "connected": False,
            "status": "missing_layout",
            "records": []
        }

    token = None

    try:
        config = get_filemaker_config()
        token = get_session_token()

        if not token:
            return {
                "connected": False,
                "status": "login_failed",
                "records": []
            }

        layout_name = quote(layout, safe="")
        url = f"{get_database_path(config)}/layouts/{layout_name}/records"
        params = {"_limit": limit, "_offset": offset}

        if sort_fields:
            params["_sort"] = json.dumps(sort_fields)

        response = requests.get(
            url,
            headers={"Authorization": f"Bearer {token}"},
            params=params,
            timeout=30,
            verify=config["verify_ssl"]
        )

        if response.status_code != 200:
            print(
                "FileMaker records fetch failed "
                f"with status {response.status_code}"
            )
            return {
                "connected": True,
                "status": "fetch_failed",
                "records": []
            }

        data = response.json()
        records = data.get("response", {}).get("data", [])

        return {
            "connected": True,
            "status": "ok",
            "records": records
        }
    except requests.RequestException as error:
        print(f"FileMaker records connection error: {format_request_error(error)}")
        return {
            "connected": False,
            "status": get_request_error_status(error),
            "records": []
        }
    except ValueError:
        print("FileMaker records response was not valid JSON")
        return {
            "connected": True,
            "status": "invalid_response",
            "records": []
        }
    finally:
        close_session(token)


def fetch_layout_record(layout, record_id):
    record_id = str(record_id or "").strip()
    if not layout or not record_id:
        return {"connected": False, "status": "missing_layout_or_record", "record": None}

    token = None
    try:
        config = get_filemaker_config()
        token = get_session_token()
        if not token:
            return {"connected": False, "status": "login_failed", "record": None}

        layout_name = quote(layout, safe="")
        safe_record_id = quote(record_id, safe="")
        url = f"{get_database_path(config)}/layouts/{layout_name}/records/{safe_record_id}"
        response = requests.get(
            url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=30,
            verify=config["verify_ssl"],
        )
        if response.status_code != 200:
            return {
                "connected": True,
                "status": f"http_{response.status_code}",
                "record": None,
            }
        records = response.json().get("response", {}).get("data", [])
        return {
            "connected": True,
            "status": "ok" if records else "record_not_found",
            "record": records[0] if records else None,
        }
    except requests.RequestException as error:
        return {
            "connected": False,
            "status": get_request_error_status(error),
            "record": None,
        }
    except ValueError:
        return {"connected": True, "status": "invalid_response", "record": None}
    finally:
        close_session(token)


def find_layout_records(layout, query, limit=100, offset=1, sort_fields=None):
    if not layout or not query:
        return {
            "connected": False,
            "status": "missing_layout_or_query",
            "records": [],
        }

    token = None
    try:
        config = get_filemaker_config()
        token = get_session_token()
        if not token:
            return {"connected": False, "status": "login_failed", "records": []}

        layout_name = quote(layout, safe="")
        url = f"{get_database_path(config)}/layouts/{layout_name}/_find"
        payload = {
            "query": query if isinstance(query, list) else [query],
            "limit": max(1, int(limit)),
            "offset": max(1, int(offset)),
        }
        if sort_fields:
            payload["sort"] = sort_fields

        response = requests.post(
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
            json=payload,
            timeout=30,
            verify=config["verify_ssl"],
        )

        if response.status_code != 200:
            error_message = get_filemaker_response_message(response)
            if "401" in error_message or "no records" in error_message.lower():
                return {"connected": True, "status": "ok", "records": []}
            print(
                "FileMaker find records failed with status "
                f"{response.status_code}: {error_message or 'No FileMaker error detail returned'}"
            )
            return {"connected": True, "status": f"http_{response.status_code}", "records": []}

        data = response.json()
        return {
            "connected": True,
            "status": "ok",
            "records": data.get("response", {}).get("data", []),
        }
    except requests.RequestException as error:
        print(f"FileMaker find records connection error: {format_request_error(error)}")
        return {
            "connected": False,
            "status": get_request_error_status(error),
            "records": [],
        }
    except (TypeError, ValueError):
        print("FileMaker find records response was not valid")
        return {"connected": True, "status": "invalid_response", "records": []}
    finally:
        close_session(token)


def fetch_layout_field_names(layout):
    if not layout:
        return {
            "connected": False,
            "status": "missing_layout",
            "field_names": [],
        }

    token = None
    try:
        config = get_filemaker_config()
        token = get_session_token()

        if not token:
            return {
                "connected": False,
                "status": "login_failed",
                "field_names": [],
            }

        layout_name = quote(layout, safe="")
        url = f"{get_database_path(config)}/layouts/{layout_name}"
        response = requests.get(
            url,
            headers={"Authorization": f"Bearer {token}"},
            timeout=30,
            verify=config["verify_ssl"],
        )

        if response.status_code != 200:
            print(
                "FileMaker layout metadata fetch failed "
                f"with status {response.status_code}: "
                f"{get_filemaker_response_message(response) or 'No FileMaker error detail returned'}"
            )
            return {
                "connected": True,
                "status": f"http_{response.status_code}",
                "field_names": [],
            }

        data = response.json()
        response_block = data.get("response", {}) if isinstance(data, dict) else {}
        field_meta = response_block.get("fieldMetaData", {}) or {}
        field_names = list(field_meta.keys()) if isinstance(field_meta, dict) else []
        return {
            "connected": True,
            "status": "ok",
            "field_names": field_names,
        }
    except requests.RequestException as error:
        print(f"FileMaker layout metadata connection error: {format_request_error(error)}")
        return {
            "connected": False,
            "status": get_request_error_status(error),
            "field_names": [],
        }
    except ValueError:
        print("FileMaker layout metadata response was not valid JSON")
        return {
            "connected": True,
            "status": "invalid_response",
            "field_names": [],
        }
    finally:
        close_session(token)


def diagnose_missing_layout_fields(layout, requested_field_names):
    requested = [str(name or "").strip() for name in requested_field_names if str(name or "").strip()]
    if not requested:
        return ""

    metadata_result = fetch_layout_field_names(layout)
    if metadata_result.get("status") != "ok":
        return ""

    layout_fields = {
        str(name or "").strip().lower(): str(name or "").strip()
        for name in metadata_result.get("field_names") or []
        if str(name or "").strip()
    }

    missing = [
        field_name
        for field_name in requested
        if field_name.lower() not in layout_fields
    ]
    if not missing:
        return ""

    return "Missing on FileMaker layout: " + ", ".join(missing)


def create_layout_record(layout, field_data):
    if not layout:
        return {
            "connected": False,
            "status": "missing_layout",
            "record_id": "",
            "mod_id": "",
            "error_message": "",
        }

    token = None
    try:
        config = get_filemaker_config()
        token = get_session_token()

        if not token:
            return {
                "connected": False,
                "status": "login_failed",
                "record_id": "",
                "mod_id": "",
                "error_message": "",
            }

        layout_name = quote(layout, safe="")
        url = f"{get_database_path(config)}/layouts/{layout_name}/records"
        response = requests.post(
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
            json={"fieldData": field_data},
            timeout=30,
            verify=config["verify_ssl"],
        )

        if response.status_code != 200:
            error_message = get_filemaker_response_message(response)
            if "102" in error_message and "field is missing" in error_message.lower():
                field_detail = diagnose_missing_layout_fields(layout, field_data.keys())
                if field_detail:
                    error_message = f"{error_message}. {field_detail}"
            print(
                "FileMaker create record failed with status "
                f"{response.status_code}: {error_message or 'No FileMaker error detail returned'}"
            )
            return {
                "connected": True,
                "status": f"http_{response.status_code}",
                "record_id": "",
                "mod_id": "",
                "error_message": error_message,
            }

        data = response.json()
        response_data = data.get("response", {}) if isinstance(data, dict) else {}
        return {
            "connected": True,
            "status": "ok",
            "record_id": str(response_data.get("recordId") or "").strip(),
            "mod_id": str(response_data.get("modId") or "").strip(),
            "error_message": "",
        }
    except requests.RequestException as error:
        print(f"FileMaker create record connection error: {format_request_error(error)}")
        return {
            "connected": False,
            "status": get_request_error_status(error),
            "record_id": "",
            "mod_id": "",
            "error_message": "",
        }
    except ValueError:
        print("FileMaker create record response was not valid JSON")
        return {
            "connected": True,
            "status": "invalid_response",
            "record_id": "",
            "mod_id": "",
            "error_message": "",
        }
    finally:
        close_session(token)


def update_layout_record(layout, record_id, field_data):
    normalized_record_id = str(record_id or "").strip()
    if not layout or not normalized_record_id:
        return {
            "connected": False,
            "status": "missing_record_target",
            "error_message": "",
        }

    token = None
    try:
        config = get_filemaker_config()
        token = get_session_token()

        if not token:
            return {
                "connected": False,
                "status": "login_failed",
                "error_message": "",
            }

        layout_name = quote(layout, safe="")
        url = f"{get_database_path(config)}/layouts/{layout_name}/records/{quote(normalized_record_id, safe='')}"
        response = requests.patch(
            url,
            headers={
                "Authorization": f"Bearer {token}",
                "Content-Type": "application/json",
            },
            json={"fieldData": field_data},
            timeout=30,
            verify=config["verify_ssl"],
        )

        if response.status_code != 200:
            error_message = get_filemaker_response_message(response)
            if "102" in error_message and "field is missing" in error_message.lower():
                field_detail = diagnose_missing_layout_fields(layout, field_data.keys())
                if field_detail:
                    error_message = f"{error_message}. {field_detail}"
            print(
                "FileMaker update record failed with status "
                f"{response.status_code}: {error_message or 'No FileMaker error detail returned'}"
            )
            return {
                "connected": True,
                "status": f"http_{response.status_code}",
                "error_message": error_message,
            }

        return {
            "connected": True,
            "status": "ok",
            "error_message": "",
        }
    except requests.RequestException as error:
        print(f"FileMaker update record connection error: {format_request_error(error)}")
        return {
            "connected": False,
            "status": get_request_error_status(error),
            "error_message": "",
        }
    except ValueError:
        print("FileMaker update record response was not valid JSON")
        return {
            "connected": True,
            "status": "invalid_response",
            "error_message": "",
        }
    finally:
        close_session(token)


def get_filemaker_response_message(response):
    try:
        data = response.json()
    except ValueError:
        return str(response.text or "").strip()

    if not isinstance(data, dict):
        return ""

    messages = data.get("messages") or []
    cleaned_messages = []
    for item in messages:
        if not isinstance(item, dict):
            continue
        code = str(item.get("code") or "").strip()
        message = str(item.get("message") or "").strip()
        if code and message:
            cleaned_messages.append(f"{code}: {message}")
        elif message:
            cleaned_messages.append(message)
        elif code:
            cleaned_messages.append(f"Code {code}")

    if cleaned_messages:
        return " | ".join(cleaned_messages)

    response_block = data.get("response") or {}
    script_error = str(response_block.get("scriptError") or "").strip()
    if script_error:
        return f"Script error {script_error}"

    return str(response.text or "").strip()


def fetch_all_layout_records(layout, batch_size=500, sort_fields=None, max_records=None, start_offset=1):
    offset = max(1, int(start_offset or 1))
    records = []

    while True:
        current_limit = batch_size
        if max_records is not None:
            remaining = max_records - len(records)

            if remaining <= 0:
                break

            current_limit = min(current_limit, remaining)

        result = fetch_layout_records(
            layout,
            limit=current_limit,
            offset=offset,
            sort_fields=sort_fields,
        )

        if result["status"] != "ok":
            return {
                "connected": result.get("connected", False),
                "status": result["status"],
                "records": [],
            }

        batch = result.get("records", [])
        records.extend(batch)

        if len(batch) < current_limit:
            break

        offset += current_limit

    return {
        "connected": True,
        "status": "ok",
        "records": records,
    }


def map_filemaker_record_to_order(record):
    config = get_filemaker_config()
    field_data = record.get("fieldData", {})
    required_daily_dash_fields = (
        "CreatedBy",
        "Expected Arrival Date",
        "Expected Arrival Cages",
        "Expected Arrival Skids",
    )
    extra = {
        field_name: get_field_value(field_data, field_name)
        for field_name in dict.fromkeys((*config["extra_fields"], *required_daily_dash_fields))
    }
    order_field_aliases = {
        "Orders::Stage": ("Orders::Stage", "Stage"),
        "CreatedBy": ("CreatedBy", "Created By", "Orders::CreatedBy", "Orders::Created By"),
        "Expected Arrival Date": ("Expected Arrival Date", "ExpectedArrivalDate", "Orders::Expected Arrival Date"),
        "Expected Arrival Cages": ("Expected Arrival Cages", "ExpectedArrivalCages", "Expected Arrival No of Cages", "Orders::Expected Arrival Cages"),
        "Expected Arrival Skids": ("Expected Arrival Skids", "ExpectedArrivalSkids", "Expected Arrival No of Skids", "Orders::Expected Arrival Skids"),
        "Expected Arrival Weight": ("Expected Arrival Weight", "ExpectedArrivalWeight", "Orders::Expected Arrival Weight"),
    }
    for canonical_name, aliases in order_field_aliases.items():
        extra[canonical_name] = get_first_nonempty_field_value(field_data, *aliases)

    customer_primary_key = normalize_text_value(
        extra.get("Companies 4::PrimaryKey") or extra.get("Customer Ref")
    )
    return {
        "filemaker_record_id": record.get("recordId"),
        "customer": get_field_value(field_data, config["customer_field"]),
        "order_date": normalize_filemaker_date(
            get_field_value(field_data, config["order_date_field"])
        ),
        "order_created_at": get_field_value(field_data, config["order_date_field"]),
        "amount": get_field_value(field_data, config["amount_field"]),
        "customer_primary_key": customer_primary_key,
        "extra": extra,
    }


def get_field_value(field_data, field_name):
    if field_name in field_data:
        return field_data.get(field_name)

    normalized_name = field_name.lower()
    bare_field_name = field_name.split("::")[-1].lower()
    field_suffix = f"::{bare_field_name}"

    for key, value in field_data.items():
        if key.lower() == normalized_name:
            return value

    for key, value in field_data.items():
        if key.lower() == bare_field_name:
            return value

    for key, value in field_data.items():
        if key.lower().endswith(field_suffix):
            return value

    compact_bare_name = re.sub(r"[^a-z0-9]", "", bare_field_name)
    for key, value in field_data.items():
        compact_key = re.sub(r"[^a-z0-9]", "", key.split("::")[-1].lower())
        if compact_key == compact_bare_name:
            return value

    return None


def get_first_nonempty_field_value(field_data, *field_names):
    for field_name in field_names:
        if not field_name:
            continue
        value = get_field_value(field_data, field_name)
        if value not in {None, ""}:
            return value
    return None


def normalize_filemaker_date(value):
    if not value:
        return None

    config = get_filemaker_config()
    dayfirst = config["date_order"] == "dmy"

    try:
        parsed_date = parser.parse(str(value), dayfirst=dayfirst)
    except (TypeError, ValueError):
        return value

    return parsed_date.strftime("%Y-%m-%d")


def normalize_text_value(value):
    return str(value or "").strip()


def normalize_email_value(value):
    return normalize_text_value(value).lower()


def get_filemaker_master_data_cache_seconds():
    return max(0, get_int_env("FILEMAKER_MASTER_DATA_CACHE_SECONDS", 300))


def get_filemaker_master_cache_path():
    configured = str(os.getenv("FILEMAKER_MASTER_CACHE_PATH", "")).strip()
    return Path(configured) if configured else DEFAULT_FILEMAKER_MASTER_CACHE_PATH


def read_filemaker_master_data_disk_cache(cache_key):
    cache_path = get_filemaker_master_cache_path()
    if not cache_path.exists():
        return None
    try:
        payload = json.loads(cache_path.read_text(encoding="utf-8"))
    except (OSError, ValueError):
        return None
    if payload.get("cache_key") != list(cache_key):
        return None
    result = payload.get("result")
    if not isinstance(result, dict) or result.get("status") != "ok":
        return None
    return result


def write_filemaker_master_data_disk_cache(cache_key, result):
    with _FILEMAKER_MASTER_DISK_WRITE_LOCK:
        cache_path = get_filemaker_master_cache_path()
        cache_path.parent.mkdir(parents=True, exist_ok=True)
        temporary_path = cache_path.with_suffix(cache_path.suffix + ".tmp")
        temporary_path.write_text(json.dumps({
            "updated_at": time.strftime("%Y-%m-%d %H:%M:%S"),
            "cache_key": list(cache_key),
            "result": result,
        }), encoding="utf-8")
        temporary_path.replace(cache_path)


def clear_filemaker_master_data_cache(clear_persisted=False):
    _FILEMAKER_MASTER_DATA_CACHE["key"] = None
    _FILEMAKER_MASTER_DATA_CACHE["expires_at"] = 0
    _FILEMAKER_MASTER_DATA_CACHE["result"] = None
    _FILEMAKER_CUSTOMER_DATA_CACHE["key"] = None
    _FILEMAKER_CUSTOMER_DATA_CACHE["expires_at"] = 0
    _FILEMAKER_CUSTOMER_DATA_CACHE["result"] = None
    if clear_persisted:
        cache_path = get_filemaker_master_cache_path()
        try:
            cache_path.unlink()
        except FileNotFoundError:
            pass


def apply_filemaker_contact_move_to_cache(contact_record_id, target_customer_ref):
    """Update a moved contact in the warm master cache without a full refetch."""
    record_id = str(contact_record_id or "").strip()
    target_ref = str(target_customer_ref or "").strip()
    if not record_id or not target_ref:
        return False

    cache_key = build_filemaker_master_data_cache_key()
    result = None
    with _FILEMAKER_MASTER_CACHE_LOCK:
        if (
            _FILEMAKER_MASTER_DATA_CACHE.get("key") == cache_key
            and isinstance(_FILEMAKER_MASTER_DATA_CACHE.get("result"), dict)
        ):
            result = _FILEMAKER_MASTER_DATA_CACHE["result"]
        elif (
            _FILEMAKER_CUSTOMER_DATA_CACHE.get("key") == cache_key
            and isinstance(_FILEMAKER_CUSTOMER_DATA_CACHE.get("result"), dict)
            and _FILEMAKER_CUSTOMER_DATA_CACHE["result"].get("all_contacts") is not None
        ):
            result = _FILEMAKER_CUSTOMER_DATA_CACHE["result"]
        else:
            result = read_filemaker_master_data_disk_cache(cache_key)

        if not isinstance(result, dict) or result.get("status") != "ok":
            return False

        moved_contact = next(
            (
                contact for contact in result.get("all_contacts", [])
                if str(contact.get("filemaker_record_id") or "").strip() == record_id
            ),
            None,
        )
        if not moved_contact:
            return False
        moved_contact["customer_ref"] = target_ref

        customers_by_key = result.get("customers_by_key") or {}
        contacts_by_customer_key = {}
        contacts_by_email = {}
        unsubscribed_emails = set()
        for contact in result.get("all_contacts", []):
            email = str(contact.get("email") or "").strip().lower()
            customer_ref = str(contact.get("customer_ref") or "").strip()
            active = str(contact.get("active") or "").strip().lower()
            unsubscribed = is_truthy_contact_flag(contact.get("unsubscribe"))
            if email and unsubscribed:
                unsubscribed_emails.add(email)
            if customer_ref in customers_by_key and active == "active" and not unsubscribed:
                contacts_by_customer_key.setdefault(customer_ref, []).append(contact)
            if email and not unsubscribed:
                existing = contacts_by_email.get(email)
                if existing is None or (
                    str(existing.get("active") or "").strip().lower() != "active"
                    and active == "active"
                ):
                    contacts_by_email[email] = contact

        for customer_contacts in contacts_by_customer_key.values():
            customer_contacts.sort(key=lambda item: (
                str(item.get("name") or "").lower(),
                str(item.get("email") or ""),
            ))
        result["contacts_by_customer_key"] = contacts_by_customer_key
        result["contacts_by_email"] = contacts_by_email
        result["unsubscribed_emails"] = sorted(unsubscribed_emails)

        _FILEMAKER_MASTER_DATA_CACHE.update({
            "key": cache_key,
            "expires_at": float("inf"),
            "result": result,
        })
        customer_cache_result = _FILEMAKER_CUSTOMER_DATA_CACHE.get("result") or {}
        if customer_cache_result.get("all_contacts") is not None:
            _FILEMAKER_CUSTOMER_DATA_CACHE.update({
                "key": cache_key,
                "expires_at": float("inf"),
                "result": result,
            })

    Thread(
        target=write_filemaker_master_data_disk_cache,
        args=(cache_key, result),
        daemon=True,
        name="filemaker-master-cache-contact-move",
    ).start()
    return True


def build_filemaker_master_data_cache_key():
    config = get_filemaker_config()
    return (
        config["url"],
        config["database"],
        config["customers_layout"],
        config["customers_key_field"],
        config["customers_name_field"],
        config["customers_parent_org_field"],
        config["customers_city_field"],
        config["customers_state_field"],
        config["customers_country_field"],
        config["customers_zip_field"],
        config["customers_activity_status_field"],
        config["customers_type_field"],
        config["customers_priority_field"],
        config["customers_price_list_field"],
        config["contacts_layout"],
        config["contacts_key_field"],
        config["contacts_customer_ref_field"],
        config["contacts_name_field"],
        config["contacts_email_field"],
        config["contacts_position_field"],
        config["contacts_phone_field"],
        config["contacts_cell_field"],
        config["contacts_active_field"],
        config["contacts_unsubscribe_field"],
    )


def build_empty_filemaker_master_data(status):
    return {
        "connected": status == "ok",
        "status": status,
        "companies": [],
        "customers_by_key": {},
        "all_contacts": [],
        "contacts_by_customer_key": {},
        "contacts_by_email": {},
        "inactive_customer_keys": [],
        "inactive_customer_names": [],
    }


def map_filemaker_customer_master_record(record):
    config = get_filemaker_config()
    field_data = record.get("fieldData", {})
    return {
        "primary_key": normalize_text_value(
            get_field_value(field_data, config["customers_key_field"])
        ),
        "company": normalize_text_value(
            get_field_value(field_data, config["customers_name_field"])
        ),
        "parent_org": normalize_text_value(
            get_field_value(field_data, config["customers_parent_org_field"])
        ),
        **{
            f"address_{line}": normalize_text_value(get_first_nonempty_field_value(
                field_data, f"Address {line}", f"Address{line}", f"Companies 4::Address {line}"
            ))
            for line in range(1, 4)
        },
        "city": normalize_text_value(
            get_field_value(field_data, config["customers_city_field"])
        ),
        "state": normalize_text_value(
            get_field_value(field_data, config["customers_state_field"])
        ),
        "country": normalize_text_value(
            get_field_value(field_data, config["customers_country_field"])
        ),
        "zip_code": normalize_text_value(
            get_field_value(field_data, config["customers_zip_field"])
        ),
        "activity_status": normalize_text_value(
            get_field_value(field_data, config["customers_activity_status_field"])
        ),
        "type": normalize_text_value(
            get_field_value(field_data, config["customers_type_field"])
        ),
        "priority": normalize_text_value(
            get_field_value(field_data, config["customers_priority_field"])
        ),
        "price_list": normalize_text_value(get_first_nonempty_field_value(
            field_data,
            config["customers_price_list_field"],
            "ai_PriceList",
            "Price List",
            "Companies 4::Price List",
        )),
    }


def is_inactive_filemaker_customer(customer):
    return str((customer or {}).get("activity_status") or "").strip().lower() == "inactive"


def is_supported_filemaker_customer_type(customer):
    customer_type = str((customer or {}).get("type") or "").strip().casefold()
    return customer_type in {"customer", "corporate"}


def fetch_filemaker_company_directory():
    config = get_filemaker_config()
    if not config["customers_layout"]:
        return {
            "connected": False,
            "status": "missing_master_layout",
            "companies": [],
        }

    customers_result = fetch_all_layout_records(
        config["customers_layout"],
        batch_size=500,
    )

    if customers_result["status"] != "ok":
        return {
            "connected": customers_result.get("connected", False),
            "status": customers_result["status"],
            "companies": [],
        }

    companies = []
    for raw_record in customers_result.get("records", []):
        company = map_filemaker_customer_master_record(raw_record)
        company["filemaker_record_id"] = str(raw_record.get("recordId") or "").strip()
        if is_inactive_filemaker_customer(company):
            continue
        companies.append(company)

    return {
        "connected": True,
        "status": "ok",
        "companies": companies,
    }


def map_filemaker_contact_master_record(record):
    config = get_filemaker_config()
    field_data = record.get("fieldData", {})
    unsubscribe_value = get_field_value(field_data, config["contacts_unsubscribe_field"])

    if unsubscribe_value in {None, ""}:
        for fallback_field in ("Unsubscribed", "Unsubscribe"):
            if fallback_field == config["contacts_unsubscribe_field"]:
                continue
            unsubscribe_value = get_field_value(field_data, fallback_field)
            if unsubscribe_value not in {None, ""}:
                break

    return {
        "filemaker_record_id": str(record.get("recordId") or "").strip(),
        "primary_key": normalize_text_value(
            get_field_value(field_data, config["contacts_key_field"])
        ),
        "customer_ref": normalize_text_value(
            get_field_value(field_data, config["contacts_customer_ref_field"])
        ),
        "name": normalize_text_value(
            get_field_value(field_data, config["contacts_name_field"])
        ),
        "email": normalize_email_value(
            get_field_value(field_data, config["contacts_email_field"])
        ),
        "position": normalize_text_value(
            get_field_value(field_data, config["contacts_position_field"])
        ),
        "phone": normalize_text_value(
            get_field_value(field_data, config["contacts_phone_field"])
        ),
        "cell": normalize_text_value(
            get_field_value(field_data, config["contacts_cell_field"])
        ),
        "active": normalize_text_value(
            get_field_value(field_data, config["contacts_active_field"])
        ),
        "unsubscribe": normalize_text_value(unsubscribe_value),
        "relationship_notes": normalize_text_value(
            get_field_value(field_data, config["contacts_relationship_notes_field"])
        ),
    }


def is_truthy_contact_flag(value):
    text = str(value or "").strip().lower()

    if not text:
        return False

    return text not in {"0", "false", "no", "n", "off"}


def fetch_filemaker_customer_data(force_refresh=False):
    """Fetch active Customer/Corporate records without loading the contacts layout."""
    config = get_filemaker_config()
    cache_key = build_filemaker_master_data_cache_key()
    now = time.time()

    if (
        not force_refresh
        and _FILEMAKER_CUSTOMER_DATA_CACHE["key"] == cache_key
        and _FILEMAKER_CUSTOMER_DATA_CACHE["result"] is not None
    ):
        return _FILEMAKER_CUSTOMER_DATA_CACHE["result"]

    if not force_refresh and _FILEMAKER_MASTER_DATA_CACHE["key"] == cache_key:
        cached_master = _FILEMAKER_MASTER_DATA_CACHE["result"]
        if cached_master is not None and _FILEMAKER_MASTER_DATA_CACHE["expires_at"] > now:
            return cached_master

    if not force_refresh:
        disk_result = read_filemaker_master_data_disk_cache(cache_key)
        if disk_result is not None:
            _FILEMAKER_CUSTOMER_DATA_CACHE["key"] = cache_key
            _FILEMAKER_CUSTOMER_DATA_CACHE["expires_at"] = float("inf")
            _FILEMAKER_CUSTOMER_DATA_CACHE["result"] = disk_result
            return disk_result

    if not config["customers_layout"]:
        return build_empty_filemaker_master_data("missing_master_layout")

    customers_result = fetch_all_layout_records(
        config["customers_layout"],
        batch_size=500,
    )
    if customers_result["status"] != "ok":
        return build_empty_filemaker_master_data(customers_result["status"])

    companies = []
    customers_by_key = {}
    inactive_customer_keys = set()
    inactive_customer_names = set()

    for raw_record in customers_result.get("records", []):
        customer = map_filemaker_customer_master_record(raw_record)
        customer["filemaker_record_id"] = str(raw_record.get("recordId") or "").strip()
        if is_inactive_filemaker_customer(customer):
            if customer["primary_key"]:
                inactive_customer_keys.add(customer["primary_key"])
            if customer["company"]:
                inactive_customer_names.add(customer["company"].casefold())
            continue

        companies.append(customer)
        if (
            is_supported_filemaker_customer_type(customer)
            and customer["primary_key"]
        ):
            customers_by_key[customer["primary_key"]] = customer

    result = build_empty_filemaker_master_data("ok")
    result.update({
        "connected": True,
        "companies": companies,
        "customers_by_key": customers_by_key,
        "inactive_customer_keys": sorted(inactive_customer_keys),
        "inactive_customer_names": sorted(inactive_customer_names),
    })
    _FILEMAKER_CUSTOMER_DATA_CACHE["key"] = cache_key
    _FILEMAKER_CUSTOMER_DATA_CACHE["expires_at"] = float("inf")
    _FILEMAKER_CUSTOMER_DATA_CACHE["result"] = result
    return result


def fetch_filemaker_master_data(force_refresh=False):
    config = get_filemaker_config()
    cache_seconds = get_filemaker_master_data_cache_seconds()
    cache_key = build_filemaker_master_data_cache_key()
    now = time.time()

    if (
        not force_refresh
        and
        cache_seconds
        and _FILEMAKER_MASTER_DATA_CACHE["key"] == cache_key
        and _FILEMAKER_MASTER_DATA_CACHE["result"] is not None
        and _FILEMAKER_MASTER_DATA_CACHE["expires_at"] > now
    ):
        return _FILEMAKER_MASTER_DATA_CACHE["result"]

    if not force_refresh and cache_seconds:
        disk_result = read_filemaker_master_data_disk_cache(cache_key)
        if disk_result is not None:
            _FILEMAKER_MASTER_DATA_CACHE["key"] = cache_key
            _FILEMAKER_MASTER_DATA_CACHE["expires_at"] = float("inf")
            _FILEMAKER_MASTER_DATA_CACHE["result"] = disk_result
            return disk_result

    if not config["customers_layout"] or not config["contacts_layout"]:
        return build_empty_filemaker_master_data("missing_master_layout")

    customers_result = fetch_all_layout_records(
        config["customers_layout"],
        batch_size=500,
    )

    if customers_result["status"] != "ok":
        return build_empty_filemaker_master_data(customers_result["status"])

    contacts_result = fetch_all_layout_records(
        config["contacts_layout"],
        batch_size=500,
    )

    if contacts_result["status"] != "ok":
        return build_empty_filemaker_master_data(contacts_result["status"])

    companies = []
    customers_by_key = {}
    all_contacts = []
    contacts_by_customer_key = {}
    contacts_by_email = {}
    unsubscribed_emails = set()
    inactive_customer_keys = set()
    inactive_customer_names = set()

    for raw_record in customers_result.get("records", []):
        customer = map_filemaker_customer_master_record(raw_record)
        customer["filemaker_record_id"] = str(raw_record.get("recordId") or "").strip()

        if is_inactive_filemaker_customer(customer):
            if customer["primary_key"]:
                inactive_customer_keys.add(customer["primary_key"])
            if customer["company"]:
                inactive_customer_names.add(customer["company"].casefold())
            continue

        companies.append(customer)

        if not is_supported_filemaker_customer_type(customer):
            continue

        if not customer["primary_key"]:
            continue

        customers_by_key[customer["primary_key"]] = customer

    for raw_record in contacts_result.get("records", []):
        contact = map_filemaker_contact_master_record(raw_record)

        if not contact["customer_ref"]:
            continue

        if contact["customer_ref"] in inactive_customer_keys:
            continue

        all_contacts.append(contact)

        is_unsubscribed = is_truthy_contact_flag(contact.get("unsubscribe"))

        if contact["email"] and is_unsubscribed:
            unsubscribed_emails.add(contact["email"])

        if contact["active"].lower() == "active" and not is_unsubscribed:
            contacts_by_customer_key.setdefault(contact["customer_ref"], []).append(contact)

        if contact["email"] and not is_unsubscribed:
            existing_contact = contacts_by_email.get(contact["email"])

            if (
                existing_contact is None
                or (
                    str(existing_contact.get("active") or "").strip().lower() != "active"
                    and contact["active"].lower() == "active"
                )
            ):
                contacts_by_email[contact["email"]] = contact

    for customer_key, customer_contacts in contacts_by_customer_key.items():
        contacts_by_customer_key[customer_key] = sorted(
            customer_contacts,
            key=lambda item: (
                item["name"].lower(),
                item["email"],
            ),
        )

    result = {
        "connected": True,
        "status": "ok",
        "companies": companies,
        "customers_by_key": customers_by_key,
        "all_contacts": all_contacts,
        "contacts_by_customer_key": contacts_by_customer_key,
        "contacts_by_email": contacts_by_email,
        "unsubscribed_emails": sorted(unsubscribed_emails),
        "inactive_customer_keys": sorted(inactive_customer_keys),
        "inactive_customer_names": sorted(inactive_customer_names),
    }

    if cache_seconds:
        _FILEMAKER_MASTER_DATA_CACHE["key"] = cache_key
        # The directory is expensive to rebuild and is shared by CRM/customer
        # views. Data-changing actions and the explicit Sync button clear this
        # cache, so do not make ordinary page loads refresh it on a timer.
        _FILEMAKER_MASTER_DATA_CACHE["expires_at"] = float("inf")
        _FILEMAKER_MASTER_DATA_CACHE["result"] = result
        write_filemaker_master_data_disk_cache(cache_key, result)

    return result


def get_request_error_status(error):
    if isinstance(error, requests.exceptions.SSLError):
        return "ssl_error"

    if isinstance(error, requests.exceptions.Timeout):
        return "timeout"

    if isinstance(error, requests.exceptions.ConnectionError):
        return "connection_error"

    return "request_error"


def fetch_order_records(limit=100, offset=1):
    config = get_filemaker_config()
    batch_size = max(1, get_int_env("FILEMAKER_ORDER_BATCH_SIZE", 1000))
    result = fetch_all_layout_records(
        config["orders_layout"],
        batch_size=min(batch_size, max(1, int(limit))),
        max_records=max(1, int(limit)),
        start_offset=max(1, int(offset)),
    )

    if result["status"] != "ok":
        return {
            "connected": result["connected"],
            "status": result["status"],
            "orders": []
        }

    orders = [
        map_filemaker_record_to_order(record)
        for record in result["records"]
    ]

    # Order filtering only needs customer status and current names. Avoid the
    # much heavier contacts-layout fetch used by the full master directory.
    master_data = fetch_filemaker_customer_data()
    if master_data.get("status") == "ok":
        inactive_customer_keys = set(master_data.get("inactive_customer_keys") or [])
        inactive_customer_names = set(master_data.get("inactive_customer_names") or [])
        customers_by_key = master_data.get("customers_by_key") or {}
        orders = [
            order for order in orders
            if (
                str(order.get("customer_primary_key") or "").strip() not in inactive_customer_keys
                and str(order.get("customer") or "").strip().casefold() not in inactive_customer_names
            )
        ]
        for order in orders:
            customer_key = str(order.get("customer_primary_key") or "").strip()
            current_name = str((customers_by_key.get(customer_key) or {}).get("company") or "").strip()
            if current_name:
                order["customer"] = current_name

    return {
        "connected": True,
        "status": "ok",
        "orders": orders
    }


if __name__ == "__main__":
    token = get_session_token()
    print("Connected:", bool(token))
