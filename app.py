q®|iÆú×Î^Ûn½á§4q½ykW\{¾owùá·uñîüo×|yçö{·ýëMýíþ}o§}ç·Û–·Õÿimport os
import time
import secrets
import base64
import hashlib
import hmac
import logging
import csv
import json
import threading
import smtplib
from email.message import EmailMessage
from datetime import datetime, timezone, timedelta
from zoneinfo import ZoneInfo
from urllib.parse import urlencode

import requests
from flask import Flask, jsonify, redirect, request, send_file

app = Flask(__name__)

logging.basicConfig(level=os.getenv("LOG_LEVEL", "INFO"))
log = logging.getLogger("zerolag")

TS_CLIENT_ID = os.getenv("TS_CLIENT_ID", "").strip()
TS_CLIENT_SECRET = os.getenv("TS_CLIENT_SECRET", "").strip()
TS_REDIRECT_URI = os.getenv("TS_REDIRECT_URI", "").strip()
TS_API_BASE_URL = os.getenv(
    "TS_API_BASE_URL",
    "https://sim-api.tradestation.com/v3"
).rstrip("/")
TS_LIVE_API_BASE_URL = "https://api.tradestation.com/v3"
TS_SIM_ACCOUNT_ID = os.getenv("TS_SIM_ACCOUNT_ID", "").strip()
TS_LIVE_ACCOUNT_ID = os.getenv("TS_LIVE_ACCOUNT_ID", "").strip()

# Master switch used by the existing service. Keep YES only when execution is intended.
TRADING_ENABLED = os.getenv("TRADING_ENABLED", "NO").strip().upper()

# SOXL Regular can be routed independently. Default remains SIM.
SOXL_REGULAR_EXECUTION_MODE = os.getenv(
    "SOXL_REGULAR_EXECUTION_MODE",
    "SIM"
).strip().upper()

# SOXL Overnight can be routed independently. Default remains SIM.
SOXL_OVERNIGHT_EXECUTION_MODE = os.getenv(
    "SOXL_OVERNIGHT_EXECUTION_MODE",
    "SIM"
).strip().upper()

# Second, independent gate required before any LIVE order can be sent.
LIVE_TRADING_ENABLED = os.getenv(
    "LIVE_TRADING_ENABLED",
    "NO"
).strip().upper()

# Independent master gate for ODTS QQQ option execution in TradeStation SIM.
# Default NO so deployment alone can never submit an option order.
ODTS_SIM_TRADING_ENABLED = os.getenv(
    "ODTS_SIM_TRADING_ENABLED",
    "NO"
).strip().upper()

# Independent master gate for ODTS QQQ SIM exits. Default NO.
ODTS_SIM_EXIT_ENABLED = os.getenv(
    "ODTS_SIM_EXIT_ENABLED",
    "NO"
).strip().upper()

# Independent gate for the ODTS background position monitor.
# Default NO: deployment alone never starts automatic exit monitoring.
ODTS_CONTINUOUS_MONITOR_ENABLED = os.getenv(
    "ODTS_CONTINUOUS_MONITOR_ENABLED",
    "NO"
).strip().upper()

try:
    ODTS_MONITOR_INTERVAL_SECONDS = max(
        3.0,
        float(os.getenv("ODTS_MONITOR_INTERVAL_SECONDS", "5"))
    )
except (TypeError, ValueError):
    ODTS_MONITOR_INTERVAL_SECONDS = 5.0

WEBHOOK_TOKEN = os.getenv("WEBHOOK_TOKEN", "").strip()

# ==============================================================
# ODTS QQQ EMAIL APPROVAL ALERT SETTINGS
# ==============================================================
# Notification-only feature. It cannot place, modify, cancel, or close orders.
ODTS_EMAIL_SENDER = os.getenv("ODTS_EMAIL_SENDER", "").strip()
ODTS_EMAIL_RECIPIENT = os.getenv("ODTS_EMAIL_RECIPIENT", "").strip()
ODTS_EMAIL_APP_PASSWORD = "".join(os.getenv("ODTS_EMAIL_APP_PASSWORD", "").split())
ODTS_EMAIL_ALERT_ENABLED = os.getenv("ODTS_EMAIL_ALERT_ENABLED", "YES").strip().upper()

try:
    ODTS_EMAIL_ALERT_INTERVAL_SECONDS = max(
        30.0,
        float(os.getenv("ODTS_EMAIL_ALERT_INTERVAL_SECONDS", "30"))
    )
except (TypeError, ValueError):
    ODTS_EMAIL_ALERT_INTERVAL_SECONDS = 30.0

TS_AUTHORIZE_URL = "https://signin.tradestation.com/authorize"
TS_TOKEN_URL = "https://signin.tradestation.com/oauth/token"
TS_AUDIENCE = "https://api.tradestation.com"
TS_SCOPES = "openid profile offline_access MarketData ReadAccount Trade OptionSpreads"

# ==============================================================
# SIM SAFETY SETTINGS
# ==============================================================

ALLOWED_SYMBOL = "SOXL"

ALLOWED_STRATEGIES = {
    "SOXL_REGULAR",
    "SOXL_OVERNIGHT",
}

MAX_TEST_QTY = 1
MAX_LIVE_SHARE_QTY = 20
DUPLICATE_WINDOW_SECONDS = 20


# ==============================================================
# EXECUTION JOURNAL SETTINGS
# ==============================================================

JOURNAL_DIR = os.getenv(
    "JOURNAL_DIR",
    "/tmp/zerolag_journal"
).strip()

TV_TIMEFRAME = os.getenv("TV_TIMEFRAME", "5m").strip()

ET = ZoneInfo("America/New_York")

TV_CSV_PATH = os.path.join(
    JOURNAL_DIR,
    "TV_Signals.csv"
)

TS_CSV_PATH = os.path.join(
    JOURNAL_DIR,
    "TS_Executions.csv"
)

TV_HEADERS = [
    "Date",
    "TV Time",
    "Symbol",
    "Action",
    "TV Price",
    "Qty",
    "Strategy",
    "Time Frame",
    "Alert Status",
]

TS_HEADERS = [
    "Symbol",
    "Qty",
    "AvgPrice",
    "OpenPL",
    "Pos",
    "Action",
    "FillQty",
    "FillPrice",
    "OrdState",
    "TradePL",
    "DayPL",
    "Last",
    "Bid",
    "Ask",
    "Net%",
    "VTot",
    "Dollar_Vol",
    "RS_Volume_Ratio",
    "VWAP",
    "Int",
]

journal_lock = threading.Lock()


# Serializes LIVE position-check + order submission so two webhooks
# cannot pass the position gate at the same time.
live_order_lock = threading.Lock()

# Completely separate lock/state for ODTS QQQ option approvals/orders.
odts_order_lock = threading.Lock()
odts_proposals = {}
odts_last_order = {
    "proposal_id": None,
    "symbol": None,
    "order_id": None,
    "limit_price": None,
    "time": 0,
}

odts_monitor_lock = threading.Lock()
odts_monitor_state = {
    "thread_started": False,
    "running": False,
    "symbol": None,
    "last_check_at": None,
    "last_status": "NOT_STARTED",
    "last_decision": "WAIT",
    "last_bid": None,
    "stop_price": None,
    "target_price": None,
    "exit_order_sent": False,
    "exit_response": None,
    "last_error": None,
}

# Completely separate notification-only state. No order functions are called.
odts_email_lock = threading.Lock()
odts_email_state = {
    "thread_started": False,
    "running": False,
    "armed": True,
    "last_check_at": None,
    "last_status": "NOT_STARTED",
    "last_decision": "WAIT",
    "last_option_symbol": None,
    "last_email_sent_at": None,
    "last_email_subject": None,
    "last_error": None,
}

ODTS_PROPOSAL_TTL_SECONDS = 120
ODTS_DUPLICATE_WINDOW_SECONDS = 60
ODTS_MAX_ASK_INCREASE_PCT = 5.0

oauth_state = None

token_store = {
    "access_token": None,
    "refresh_token": None,
    "expires_at": 0,
}

last_webhook = {
    "received": False,
    "payload": None,
    "received_at": None,
}

last_signal = {
    "key": None,
    "time": 0,
}


# ==============================================================
# JOURNAL FUNCTIONS
# ==============================================================

def ensure_journal_files():
    os.makedirs(
        JOURNAL_DIR,
        exist_ok=True
    )

    for path, headers in [
        (TV_CSV_PATH, TV_HEADERS),
        (TS_CSV_PATH, TS_HEADERS),
    ]:
        if (
            not os.path.exists(path)
            or os.path.getsize(path) == 0
        ):
            with open(
                path,
                "w",
                newline="",
                encoding="utf-8"
            ) as f:
                csv.writer(f).writerow(headers)


def append_csv(path, headers, row):
    try:
        ensure_journal_files()

        with journal_lock:
            with open(
                path,
                "a",
                newline="",
                encoding="utf-8"
            ) as f:
                writer = csv.DictWriter(
                    f,
                    fieldnames=headers
                )

                writer.writerow(
                    {
                        h: row.get(h, "")
                        for h in headers
                    }
                )

        return True

    except Exception as exc:
        log.exception(
            "JOURNAL WRITE FAILED | path=%s | error=%s",
            path,
            exc
        )

        return False


def now_et():
    return datetime.now(ET)


def normalize_tv_time(payload):
    raw = (
        payload.get("tv_time")
        or payload.get("time")
        or payload.get("timestamp")
    )

    if raw:
        return str(raw)

    return now_et().strftime("%H:%M:%S")


def journal_tv_signal(
    payload,
    action,
    symbol,
    strategy_name
):
    dt = now_et()

    row = {
        "Date": dt.strftime("%Y-%m-%d"),
        "TV Time": normalize_tv_time(payload),
        "Symbol": symbol,
        "Action": action,
        "TV Price": payload.get("price", ""),
        "Qty": payload.get(
            "qty",
            payload.get("size", "")
        ),
        "Strategy": strategy_name,
        "Time Frame": payload.get(
            "timeframe",
            payload.get(
                "interval",
                TV_TIMEFRAME
            )
        ),
        "Alert Status": "RECEIVED",
    }

    append_csv(

        TV_CSV_PATH,
        TV_HEADERS,
        row
    )


# ==============================================================
# TRADESTATION ORDER/POSITION HELPERS
# ==============================================================

def extract_first_position(body):
    if not isinstance(body, dict):
        return None

    positions = body.get(
        "Positions",
        []
    )

    if not isinstance(
        positions,
        list
    ):
        return None

    for position in positions:
        if (
            str(
                position.get(
                    "Symbol",
                    ""
                )
            )
            .upper()
            .strip()
            == ALLOWED_SYMBOL
        ):
            return position

    return None


def extract_order_id(order_response):
    if not isinstance(
        order_response,
        dict
    ):
        return None

    orders = order_response.get(
        "Orders",
        []
    )

    if (
        isinstance(orders, list)
        and orders
        and isinstance(
            orders[0],
            dict
        )
    ):
        value = (
            orders[0].get("OrderID")
            or orders[0].get("OrderId")
        )

        if value is not None:
            return str(value)

    return None


def fetch_order_details(
    access_token,
    order_id
):
    if not order_id:
        return None

    url = (
        f"{TS_API_BASE_URL}"
        f"/brokerage/accounts/"
        f"{TS_SIM_ACCOUNT_ID}"
        f"/orders"
    )

    try:
        response = requests.get(
            url,
            headers=ts_headers(
                access_token
            ),
            timeout=20
        )

    except requests.RequestException as exc:
        log.warning(
            "ORDER JOURNAL QUERY FAILED | %s",
            exc
        )

        return None

    if not response.ok:
        log.warning(
            "ORDER JOURNAL QUERY FAILED | status=%s body=%s",
            response.status_code,
            response.text[:500]
        )

        return None

    try:
        body = response.json()

    except ValueError:
        return None

    orders = (
        body.get("Orders", [])
        if isinstance(body, dict)
        else []
    )

    if not isinstance(
        orders,
        list
    ):
        return None

    for order in orders:
        candidate = str(
            order.get("OrderID")
            or order.get("OrderId")
            or ""
        )

        if candidate == str(order_id):
            return order

    return None


def journal_ts_execution_background(
    access_token,
    action,
    order_response
):
    try:
        time.sleep(1.25)

        order_id = extract_order_id(
            order_response
        )

        order_detail = fetch_order_details(
            access_token,
            order_id
        )

        (
            pos_ok,
            position_qty,
            position_body
        ) = get_soxl_position(
            access_token
        )

        position = (
            extract_first_position(
                position_body
            )
            if pos_ok
            else None
        )

        qty = (
            position_qty
            if pos_ok

            else ""
        )

        avg_price = ""
        open_pl = ""
        pos_text = ""

        if position:
            avg_price = (
                position.get(
                    "AveragePrice"
                )
                or position.get(
                    "AvgPrice"
                )
                or ""
            )

            open_pl = (
                position.get(
                    "UnrealizedProfitLoss"
                )
                or position.get(
                    "OpenPL"
                )
                or ""
            )

        if pos_ok:
            if position_qty > 0:
                pos_text = "LONG"

            elif position_qty < 0:
                pos_text = "SHORT"

            else:
                pos_text = "FLAT"

        fill_qty = MAX_TEST_QTY
        fill_price = ""
        order_state = "SENT"

        if order_detail:
            fill_qty = (
                order_detail.get(
                    "FilledQuantity"
                )
                or order_detail.get(
                    "Quantity"
                )
                or MAX_TEST_QTY
            )

            fill_price = (
                order_detail.get(
                    "FilledPrice"
                )
                or order_detail.get(
                    "AverageFilledPrice"
                )
                or ""
            )

            order_state = (
                order_detail.get(
                    "Status"
                )
                or order_detail.get(
                    "State"
                )
                or order_detail.get(
                    "OrderStatus"
                )
                or "SENT"
            )

        if (
            not fill_price
            and action == "BUY"
            and avg_price
        ):
            fill_price = avg_price

        row = {
            "Symbol": ALLOWED_SYMBOL,
            "Qty": qty,
            "AvgPrice": avg_price,
            "OpenPL": open_pl,
            "Pos": pos_text,
            "Action": action,
            "FillQty": fill_qty,
            "FillPrice": fill_price,
            "OrdState": order_state,
            "TradePL": "",
            "DayPL": "",
            "Last": "",
            "Bid": "",
            "Ask": "",
            "Net%": "",
            "VTot": "",
            "Dollar_Vol": "",
            "RS_Volume_Ratio": "",
            "VWAP": "",
            "Int": TV_TIMEFRAME,
        }

        append_csv(
            TS_CSV_PATH,
            TS_HEADERS,
            row
        )

        log.info(
            "JOURNAL TS SAVED | action=%s order_id=%s fill_price=%s state=%s",
            action,
            order_id,
            fill_price,
            order_state
        )

    except Exception as exc:
        log.exception(
            "TS JOURNAL BACKGROUND ERROR | %s",
            exc
        )


ensure_journal_files()


# ==============================================================
# SIM SAFETY / CONFIGURATION
# ==============================================================

def sim_environment_ok():
    return (
        TS_API_BASE_URL
        .lower()
        .startswith(
            "https://sim-api.tradestation.com/v3"
        )
    )


def order_capability_ready():
    return bool(
        sim_environment_ok()
        and TS_CLIENT_ID
        and TS_CLIENT_SECRET
        and TS_REDIRECT_URI
        and TS_SIM_ACCOUNT_ID
        and WEBHOOK_TOKEN
    )


def missing_config():
    missing = []

    for name, value in [
        ("TS_CLIENT_ID", TS_CLIENT_ID),
        (
            "TS_CLIENT_SECRET",
            TS_CLIENT_SECRET
        ),
        (
            "TS_REDIRECT_URI",
            TS_REDIRECT_URI
        ),
        (
            "TS_SIM_ACCOUNT_ID",
            TS_SIM_ACCOUNT_ID
        ),
        (
            "WEBHOOK_TOKEN",
            WEBHOOK_TOKEN
        ),
    ]:
        if not value:
            missing.append(name)


    return missing


def live_regular_mode_selected():
    return SOXL_REGULAR_EXECUTION_MODE == "LIVE"


def live_overnight_mode_selected():
    return SOXL_OVERNIGHT_EXECUTION_MODE == "LIVE"


def live_strategy_mode_selected(strategy_name):
    if strategy_name == "SOXL_REGULAR":
        return live_regular_mode_selected()

    if strategy_name == "SOXL_OVERNIGHT":
        return live_overnight_mode_selected()

    return False


def live_order_capability_ready():
    return bool(
        TS_CLIENT_ID
        and TS_CLIENT_SECRET
        and TS_REDIRECT_URI
        and TS_LIVE_ACCOUNT_ID
        and WEBHOOK_TOKEN
    )


def parse_share_quantity(payload):
    """Return a safe whole-share quantity supplied by TradingView."""
    raw_value = payload.get("qty", payload.get("size"))

    try:
        numeric_value = float(raw_value)
    except (TypeError, ValueError):
        return (None, "qty must be a positive whole number")

    if (
        not numeric_value.is_integer()
        or numeric_value <= 0
    ):
        return (None, "qty must be a positive whole number")

    if numeric_value > MAX_LIVE_SHARE_QTY:
        return (
            None,
            f"qty exceeds the maximum permitted live quantity of "
            f"{MAX_LIVE_SHARE_QTY} shares"
        )

    return (int(numeric_value), None)


def live_market_session_now():
    """
    LIVE orders in this version are intentionally restricted to the
    regular U.S. equity session. The Overnight strategy may HOLD a
    position overnight, but its entry/exit orders must arrive between
    09:30 and 16:00 ET.
    """
    dt = now_et()

    # Monday=0 ... Sunday=6
    if dt.weekday() > 4:
        return False

    minutes = dt.hour * 60 + dt.minute
    return (9 * 60 + 30) <= minutes < (16 * 60)


def live_regular_session_now():
    # Backward-compatible alias used by older status/test code.
    return live_market_session_now()


def odts_sim_session_now():
    """ODTS V1 entries are restricted to the regular QQQ session."""
    return live_market_session_now()


def odts_sim_environment_ok():
    base = TS_API_BASE_URL.lower()
    return "sim-api.tradestation.com" in base


# ==============================================================
# OAUTH
# ==============================================================

def save_token_response(data):
    token_store["access_token"] = (
        data.get("access_token")
    )

    if data.get("refresh_token"):
        token_store["refresh_token"] = (
            data.get("refresh_token")
        )

    expires_in = int(
        data.get(
            "expires_in",
            1200
        )
    )

    token_store["expires_at"] = (
        time.time()
        + max(
            expires_in - 60,
            60
        )
    )


def refresh_access_token():
    refresh_token = (
        token_store.get(
            "refresh_token"
        )
    )

    if not refresh_token:
        return (
            False,
            "No refresh token is available. "
            "Please visit /login again."
        )

    payload = {
        "grant_type": "refresh_token",
        "client_id": TS_CLIENT_ID,
        "client_secret": TS_CLIENT_SECRET,
        "refresh_token": refresh_token,
    }

    try:
        response = requests.post(
            TS_TOKEN_URL,
            data=payload,
            headers={
                "Content-Type":
                "application/x-www-form-urlencoded"
            },
            timeout=20
        )

    except requests.RequestException as exc:
        return (
            False,
            f"Refresh request failed: {exc}"
        )

    if not response.ok:
        return (
            False,
            f"Refresh failed "
            f"({response.status_code}): "
            f"{response.text[:500]}"
        )

    data = response.json()

    if not data.get("access_token"):
        return (
            False,
            "TradeStation refresh response "
            "did not include an access token."
        )

    save_token_response(data)

    return (
        True,
        "Access token refreshed."
    )


def get_valid_access_token():
    access_token = (
        token_store.get(
            "access_token"
        )
    )

    if (
        access_token
        and time.time()
        < token_store.get(
            "expires_at",
            0
        )
    ):
        return (
            access_token,
            None
        )

    if token_store.get(
        "refresh_token"
    ):

        ok, message = (
            refresh_access_token()
        )

        if ok:
            return (
                token_store.get(
                    "access_token"
                ),
                None
            )

        return (
            None,
            message
        )

    return (
        None,
        "Not authenticated. "
        "Please visit /login first."
    )


def ts_headers(access_token):
    return {
        "Authorization":
            f"Bearer {access_token}",
        "Accept":
            "application/json",
        "Content-Type":
            "application/json",
    }


# ==============================================================
# ODTS QQQ UNDERLYING QUOTE TEST
# READ ONLY / NO ORDER SUBMISSION
# ==============================================================

@app.get("/odts-qqq-test")
def odts_qqq_test():
    access_token, error = get_valid_access_token()

    if not access_token:
        return jsonify({
            "ok": False,
            "error": error,
            "next_step": "Open /login"
        }), 401

    symbol = "QQQ"

    encoded_symbol = requests.utils.quote(
        symbol,
        safe=""
    )

    url = (
        f"{TS_API_BASE_URL}"
        f"/marketdata/stream/quotes/"
        f"{encoded_symbol}"
    )

    try:
        response = requests.get(
            url,
            headers=ts_headers(access_token),
            stream=True,
            timeout=20
        )

        if not response.ok:
            return jsonify({
                "ok": False,
                "read_only": True,
                "order_sent": False,
                "symbol": symbol,
                "status_code": response.status_code,
                "response": response.text[:1000]
            }), response.status_code

        for line in response.iter_lines():
            if not line:
                continue

            text = line.decode("utf-8").strip()

            try:
                quote = json.loads(text)
            except Exception:
                quote = {"raw": text}

            response.close()

            return jsonify({
                "ok": True,
                "read_only": True,
                "order_sent": False,
                "symbol": symbol,
                "bid": quote.get("Bid", ""),
                "ask": quote.get("Ask", ""),
                "last": quote.get("Last", ""),
                "volume": quote.get("Volume", ""),
                "previous_close": quote.get("PreviousClose", ""),
                "net_change": quote.get("NetChange", ""),
                "net_change_pct": quote.get("NetChangePct", "")
            })

        response.close()

        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "symbol": symbol,
            "error": "No QQQ quote data was returned."
        }), 502

    except requests.RequestException as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "symbol": symbol,
            "error": f"QQQ quote request failed: {exc}"
        }), 502


# ==============================================================
# NVDA COVERED CALL - UNDERLYING QUOTE TEST
# READ ONLY / NO ORDER SUBMISSION
# ==============================================================

@app.get("/odts-nvda-covered-call-test")
def odts_nvda_covered_call_test():
    access_token, error = get_valid_access_token()

    if not access_token:
        return jsonify({
            "ok": False,
            "error": error,
            "next_step": "Open /login"
        }), 401

    symbol = "NVDA"

    encoded_symbol = requests.utils.quote(
        symbol,
        safe=""
    )

    url = (
        f"{TS_API_BASE_URL}"
        f"/marketdata/stream/quotes/"
        f"{encoded_symbol}"
    )

    try:
        response = requests.get(
            url,
            headers=ts_headers(access_token),
            stream=True,
            timeout=20
        )

        if not response.ok:
            return jsonify({
                "ok": False,
                "read_only": True,
                "order_sent": False,
                "project": "NVDA_COVERED_CALL",
                "symbol": symbol,
                "status_code": response.status_code,
                "response": response.text[:1000]
            }), response.status_code

        for line in response.iter_lines():
            if not line:
                continue


            text = line.decode("utf-8").strip()

            try:
                quote = json.loads(text)
            except Exception:
                quote = {"raw": text}

            response.close()

            return jsonify({
                "ok": True,
                "read_only": True,
                "order_sent": False,
                "project": "NVDA_COVERED_CALL",
                "symbol": symbol,
                "bid": quote.get("Bid", ""),
                "ask": quote.get("Ask", ""),
                "last": quote.get("Last", ""),
                "volume": quote.get("Volume", ""),
                "previous_close": quote.get("PreviousClose", ""),
                "net_change": quote.get("NetChange", ""),
                "net_change_pct": quote.get("NetChangePct", "")
            })

        response.close()

        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "NVDA_COVERED_CALL",
            "symbol": symbol,
            "error": "No NVDA quote data was returned."
        }), 502

    except requests.RequestException as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "NVDA_COVERED_CALL",
            "symbol": symbol,
            "error": f"NVDA quote request failed: {exc}"
        }), 502


# ==============================================================
# NVDA COVERED CALL - EXACT OPTION CONTRACT QUOTE (READ ONLY)
# ==============================================================

@app.get("/odts-nvda-covered-call-option-test")
def odts_nvda_covered_call_option_test():
    """Return one exact NVDA call contract for Excel decision support.

    This endpoint is permanently read-only.  It cannot submit an order.
    Query parameters make it possible to change the contract later without
    another GitHub/Render code change, for example:
      ?expiration=09-25-2026&strike=250
    """
    access_token, error = get_valid_access_token()

    if not access_token:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": error,
            "next_step": "Open /login"
        }), 401

    underlying = "NVDA"
    expiration_raw = str(
        request.args.get("expiration", "09-25-2026")
    ).strip()
    strike_raw = str(request.args.get("strike", "250")).strip()

    try:
        expiration_date = datetime.strptime(
            expiration_raw, "%m-%d-%Y"
        ).date()
        strike_target = float(strike_raw)
    except (TypeError, ValueError):
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "NVDA_COVERED_CALL",
            "error": (
                "Use expiration=MM-DD-YYYY and a numeric strike."
            )
        }), 400

    chain_url = (
        f"{TS_API_BASE_URL}"
        f"/marketdata/stream/options/chains/{underlying}"
    )
    chain_params = {
        "expiration": expiration_date.strftime("%m-%d-%Y"),
        "strikeProximity": 40,
        "spreadType": "Single",
        "enableGreeks": "true",
        "optionType": "Call",
    }

    def number(value, default=None):
        try:
            if value in (None, ""):
                return default
            return float(value)
        except (TypeError, ValueError):
            return default

    def whole(value, default=0):
        try:
            if value in (None, ""):
                return default
            return int(float(value))
        except (TypeError, ValueError):
            return default

    response = None

    try:
        response = requests.get(
            chain_url,
            headers=ts_headers(access_token),
            params=chain_params,
            stream=True,
            timeout=(5, 6)
        )

        if not response.ok:
            return jsonify({
                "ok": False,
                "read_only": True,
                "order_sent": False,
                "project": "NVDA_COVERED_CALL",
                "status_code": response.status_code,
                "response": response.text[:1000]
            }), response.status_code

        message_count = 0

        for line in response.iter_lines():
            if not line:
                continue

            raw = line.decode("utf-8", errors="replace").strip()
            if not raw:
                continue

            try:
                item = json.loads(raw)
            except ValueError:
                continue

            if item.get("StreamStatus") in {"EndSnapshot", "GoAway"}:
                break
            if item.get("Error"):
                continue

            message_count += 1
            legs = item.get("Legs", [])
            leg = (
                legs[0]
                if isinstance(legs, list)
                and legs
                and isinstance(legs[0], dict)
                else {}
            )

            option_type = str(
                item.get("Side") or leg.get("OptionType") or ""
            ).strip().upper()
            strike = number(leg.get("StrikePrice"))
            if strike is None:
                strikes = item.get("Strikes", [])
                if isinstance(strikes, list) and strikes:
                    strike = number(strikes[0])


            if (
                option_type == "CALL"
                and strike is not None
                and abs(strike - strike_target) < 0.0001
            ):
                bid = number(item.get("Bid"))
                ask = number(item.get("Ask"))
                last = number(item.get("Last"))
                mid = number(item.get("Mid"))
                if mid is None and bid is not None and ask is not None:
                    mid = (bid + ask) / 2.0

                spread = (
                    ask - bid
                    if bid is not None and ask is not None
                    else None
                )
                spread_pct = (
                    spread / mid
                    if spread is not None and mid not in (None, 0)
                    else None
                )

                return jsonify({
                    "ok": True,
                    "read_only": True,
                    "order_sent": False,
                    "project": "NVDA_COVERED_CALL",
                    "underlying": underlying,
                    "symbol": str(
                        leg.get("Symbol") or item.get("Symbol") or ""
                    ).strip(),
                    "option_type": "Call",
                    "expiration": expiration_date.isoformat(),
                    "dte": (expiration_date - now_et().date()).days,
                    "strike": strike,
                    "bid": bid if bid is not None else "",
                    "ask": ask if ask is not None else "",
                    "last": last if last is not None else "",
                    "mid": mid if mid is not None else "",
                    "spread": spread if spread is not None else "",
                    "spread_pct": (
                        spread_pct if spread_pct is not None else ""
                    ),
                    "delta": number(item.get("Delta"), ""),
                    "implied_volatility": number(
                        item.get("ImpliedVolatility"), ""
                    ),
                    "volume": whole(item.get("Volume"), 0),
                    "open_interest": whole(
                        item.get("DailyOpenInterest"), 0
                    ),
                    "gamma": number(item.get("Gamma"), ""),
                    "theta": number(item.get("Theta"), ""),
                    "vega": number(item.get("Vega"), ""),
                }), 200

            if message_count >= 200:
                break

        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "NVDA_COVERED_CALL",
            "underlying": underlying,
            "expiration": expiration_date.isoformat(),
            "strike": strike_target,
            "option_type": "Call",
            "error": "The exact NVDA call contract was not found."
        }), 404

    except requests.RequestException as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "NVDA_COVERED_CALL",
            "error": f"NVDA option quote request failed: {exc}"
        }), 502
    finally:
        if response is not None:
            try:
                response.close()
            except Exception:
                pass

# ==============================================================
# ODTS QQQ 3-MIN INDICATORS TEST
# READ ONLY / NO ORDER SUBMISSION
# ==============================================================

def _odts_float(value, default=0.0):
    try:
        return float(value)
    except (TypeError, ValueError):
        return default


def _odts_ema(values, length):
    if not values:
        return None

    alpha = 2.0 / (length + 1.0)
    ema_value = float(values[0])

    for value in values[1:]:
        ema_value = (
            alpha * float(value)
            + (1.0 - alpha) * ema_value
        )

    return ema_value


def _odts_wilder(values, length):
    if len(values) < length:
        return []

    first = sum(values[:length]) / length
    result = [None] * (length - 1) + [first]
    previous = first

    for value in values[length:]:
        previous = (
            (previous * (length - 1))
            + value
        ) / length
        result.append(previous)

    return result


def _odts_adx(highs, lows, closes, length=14):
    if len(closes) < (length * 2 + 1):
        return None

    tr_values = []
    plus_dm_values = []
    minus_dm_values = []

    for i in range(1, len(closes)):
        high = highs[i]
        low = lows[i]
        prev_high = highs[i - 1]
        prev_low = lows[i - 1]
        prev_close = closes[i - 1]

        tr = max(
            high - low,
            abs(high - prev_close),
            abs(low - prev_close)
        )

        up_move = high - prev_high
        down_move = prev_low - low

        plus_dm = (
            up_move
            if up_move > down_move and up_move > 0
            else 0.0
        )

        minus_dm = (
            down_move
            if down_move > up_move and down_move > 0
            else 0.0
        )

        tr_values.append(tr)
        plus_dm_values.append(plus_dm)
        minus_dm_values.append(minus_dm)

    atr = _odts_wilder(tr_values, length)
    plus_dm_smoothed = _odts_wilder(plus_dm_values, length)
    minus_dm_smoothed = _odts_wilder(minus_dm_values, length)

    dx_values = []


    for i in range(len(tr_values)):
        if (
            i >= len(atr)
            or atr[i] is None
            or atr[i] == 0
            or plus_dm_smoothed[i] is None
            or minus_dm_smoothed[i] is None
        ):
            continue

        plus_di = (
            100.0
            * plus_dm_smoothed[i]
            / atr[i]
        )

        minus_di = (
            100.0
            * minus_dm_smoothed[i]
            / atr[i]
        )

        denominator = plus_di + minus_di

        if denominator == 0:
            dx = 0.0
        else:
            dx = (
                100.0
                * abs(plus_di - minus_di)
                / denominator
            )

        dx_values.append(dx)

    if len(dx_values) < length:
        return None

    adx_series = _odts_wilder(dx_values, length)

    valid = [
        value
        for value in adx_series
        if value is not None
    ]

    if not valid:
        return None

    return valid[-1]


@app.get("/odts-qqq-indicators-test")
def odts_qqq_indicators_test():
    access_token, error = get_valid_access_token()

    if not access_token:
        return jsonify({
            "ok": False,
            "error": error,
            "next_step": "Open /login"
        }), 401

    symbol = "QQQ"

    url = (
        f"{TS_API_BASE_URL}"
        f"/marketdata/barcharts/{symbol}"
    )

    params = {
        "interval": "3",
        "unit": "Minute",
        "barsback": "260",
        "sessiontemplate": "Default"
    }

    try:
        response = requests.get(
            url,
            headers=ts_headers(access_token),
            params=params,
            timeout=20
        )

    except requests.RequestException as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "symbol": symbol,
            "error": (
                f"QQQ bar request failed: {exc}"
            )
        }), 502

    if not response.ok:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "symbol": symbol,
            "status_code": response.status_code,
            "response": response.text[:1000]
        }), response.status_code

    try:
        body = response.json()
    except ValueError:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "symbol": symbol,
            "error": (
                "TradeStation bar response "
                "was not valid JSON."
            )
        }), 502

    bars = (
        body.get("Bars", [])
        if isinstance(body, dict)
        else []
    )

    if not isinstance(bars, list) or not bars:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "symbol": symbol,
            "error": "No QQQ bars were returned."
        }), 502

    bars = sorted(
        bars,
        key=lambda item: int(
            item.get("Epoch", 0) or 0
        )
    )

    closed_bars = []

    for bar in bars:
        status = str(
            bar.get("BarStatus", "")
        ).strip().lower()

        if status and status != "closed":
            continue

        closed_bars.append(bar)

    if len(closed_bars) < 50:
        closed_bars = bars

    highs = [
        _odts_float(bar.get("High"))
        for bar in closed_bars
    ]

    lows = [
        _odts_float(bar.get("Low"))
        for bar in closed_bars
    ]

    closes = [
        _odts_float(bar.get("Close"))
        for bar in closed_bars
    ]

    volumes = [
        _odts_float(bar.get("TotalVolume"))
        for bar in closed_bars
    ]

    if len(closes) < 25:
        return jsonify({
            "ok": False,

            "read_only": True,
            "order_sent": False,
            "symbol": symbol,
            "error": (
                "Not enough completed 3-minute "
                "bars were returned."
            )
        }), 502

    ema21 = _odts_ema(closes, 21)

    zlema_length = 5
    lag = int((zlema_length - 1) / 2)

    adjusted = []

    for i, close_value in enumerate(closes):
        if i < lag:
            adjusted.append(close_value)
        else:
            adjusted.append(
                close_value
                + (
                    close_value
                    - closes[i - lag]
                )
            )

    zlema_series = []
    alpha = 2.0 / (zlema_length + 1.0)
    running = adjusted[0]
    zlema_series.append(running)

    for value in adjusted[1:]:
        running = (
            alpha * value
            + (1.0 - alpha) * running
        )
        zlema_series.append(running)

    zlema_state = 0

    if len(zlema_series) >= 2:
        if zlema_series[-1] > zlema_series[-2]:
            zlema_state = 1
        elif zlema_series[-1] < zlema_series[-2]:
            zlema_state = -1

    confirm_bars = 0

    if zlema_state != 0:
        for i in range(
            len(zlema_series) - 1,
            0,
            -1
        ):
            current_state = 0

            if zlema_series[i] > zlema_series[i - 1]:
                current_state = 1
            elif zlema_series[i] < zlema_series[i - 1]:
                current_state = -1

            if current_state != zlema_state:
                break

            confirm_bars += 1

            if confirm_bars >= 2:
                break

    adx14 = _odts_adx(
        highs,
        lows,
        closes,
        14
    )

    latest_bar = closed_bars[-1]
    latest_timestamp = latest_bar.get(
        "TimeStamp",
        ""
    )

    latest_session_date = None

    try:
        latest_dt = datetime.fromisoformat(
            latest_timestamp.replace(
                "Z",
                "+00:00"
            )
        ).astimezone(ET)

        latest_session_date = latest_dt.date()
    except Exception:
        latest_session_date = None

    session_pv = 0.0
    session_volume = 0.0

    for bar, high, low, close_value, volume in zip(
        closed_bars,
        highs,
        lows,
        closes,
        volumes
    ):
        include_bar = True

        if latest_session_date is not None:
            try:
                bar_dt = datetime.fromisoformat(
                    str(
                        bar.get(
                            "TimeStamp",
                            ""
                        )
                    ).replace(
                        "Z",
                        "+00:00"
                    )
                ).astimezone(ET)

                include_bar = (
                    bar_dt.date()
                    == latest_session_date
                )
            except Exception:
                include_bar = False

        if not include_bar:
            continue

        typical_price = (
            high
            + low
            + close_value
        ) / 3.0

        session_pv += (
            typical_price
            * volume
        )

        session_volume += volume

    vwap = (
        session_pv / session_volume
        if session_volume > 0
        else None
    )

    return jsonify({
        "ok": True,
        "read_only": True,
        "order_sent": False,
        "symbol": symbol,
        "timeframe": "3 Minute",
        "bar_timestamp": latest_timestamp,
        "bars_used": len(closed_bars),
        "qqq_close": round(closes[-1], 6),
        "ema21": (
            round(ema21, 6)
            if ema21 is not None
            else ""
        ),
        "vwap": (
            round(vwap, 6)
            if vwap is not None
            else ""
        ),
        "zlema_state": zlema_state,
        "zlema_confirm": confirm_bars,
        "adx14": (
            round(adx14, 6)
            if adx14 is not None
            else ""
        )
    })



# ==============================================================
# ODTS QQQ OPTION CONTRACT SELECTOR V1
# READ ONLY / NO ORDER SUBMISSION
# ==============================================================

@app.get("/odts-option-test")
def odts_option_test(direction_override=None):
    access_token, error = get_valid_access_token()

    if not access_token:
        return jsonify({
            "ok": False,
            "error": error,
            "next_step": "Open /login"
        }), 401

    # ----------------------------------------------------------
    # ODTS V1 FROZEN SELECTION INPUTS
    # ----------------------------------------------------------
    underlying = "QQQ"
    allowed_dte = [1, 2]
    target_delta_min = 0.50
    target_delta_max = 0.65
    target_delta_mid = (
        target_delta_min + target_delta_max
    ) / 2.0

    # Spread rule discussed for V1:
    # <= 10% preferred, > 15% rejected.
    preferred_spread_pct = 10.0
    max_spread_pct = 15.0

    # ODTS SIM V1 frozen risk/target controls.
    # These are DISPLAY-ONLY in this revision. No option order can
    # be submitted from this route.
    quantity_contracts = 1
    max_loss_pct = 35.0
    profit_target_pct = 50.0

    # Number of strikes above and below the underlying used by
    # TradeStation's option-chain stream. 12 gives ample room
    # around ATM for the 0.50-0.65 Delta target.
    strike_proximity = 12

    # Direction is intentionally READ ONLY and may be supplied as:
    #   /odts-option-test?direction=BULLISH
    #   /odts-option-test?direction=BEARISH
    #   /odts-option-test?direction=BOTH
    # Until the signal engine is connected, BOTH is the default.
    direction = str(
        direction_override
        if direction_override is not None
        else request.args.get("direction", "BOTH")
    ).strip().upper()

    if direction in {"CALL", "LONG_CALL"}:
        direction = "BULLISH"
    elif direction in {"PUT", "LONG_PUT"}:
        direction = "BEARISH"

    if direction not in {"BULLISH", "BEARISH", "BOTH"}:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "underlying": underlying,
            "error": (
                "direction must be BULLISH, BEARISH, or BOTH"
            )
        }), 400

    def safe_float(value, default=None):
        try:
            if value in (None, ""):
                return default
            return float(value)
        except (TypeError, ValueError):
            return default

    def safe_int(value, default=0):
        try:
            if value in (None, ""):
                return default
            return int(float(value))
        except (TypeError, ValueError):
            return default

    def parse_expiration(value):
        raw = str(value or "").strip()

        if not raw:
            return None

        # TradeStation expirations normally arrive as
        # 2026-09-03T00:00:00Z. Keep a few safe fallbacks.
        candidates = [
            raw,
            raw.replace("Z", "+00:00"),
            raw[:10],
        ]

        for candidate in candidates:
            try:
                return datetime.fromisoformat(
                    candidate
                ).date()
            except Exception:
                pass

        for fmt in (
            "%m-%d-%Y",
            "%Y-%m-%d",
            "%m/%d/%Y",
        ):
            try:
                return datetime.strptime(
                    raw[:10],
                    fmt
                ).date()
            except Exception:
                pass

        return None

    def candidate_from_chain(item, dte, expiration_date):
        if not isinstance(item, dict):
            return None

        # Ignore stream-status and error messages.
        if item.get("StreamStatus") or item.get("Error"):
            return None

        legs = item.get("Legs", [])
        leg = (
            legs[0]
            if isinstance(legs, list)
            and legs
            and isinstance(legs[0], dict)
            else {}
        )

        option_type = str(
            item.get("Side")
            or leg.get("OptionType")
            or ""
        ).strip().upper()

        if option_type not in {"CALL", "PUT"}:
            return None

        delta_raw = safe_float(item.get("Delta"))

        if delta_raw is None:
            return None

        abs_delta = abs(delta_raw)

        if not (
            target_delta_min
            <= abs_delta
            <= target_delta_max
        ):
            return None

        bid = safe_float(item.get("Bid"))
        ask = safe_float(item.get("Ask"))
        last = safe_float(item.get("Last"))
        mid = safe_float(item.get("Mid"))

        if (
            bid is None
            or ask is None
            or bid <= 0
            or ask <= 0
            or ask < bid
        ):
            return None


        if mid is None or mid <= 0:
            mid = (bid + ask) / 2.0

        spread = ask - bid
        spread_pct = (
            (spread / mid) * 100.0
            if mid > 0
            else None
        )

        if (
            spread_pct is None
            or spread_pct > max_spread_pct
        ):
            return None

        symbol = str(
            leg.get("Symbol")
            or item.get("Symbol")
            or ""
        ).strip()

        strike = safe_float(
            leg.get("StrikePrice")
        )

        if strike is None:
            strikes = item.get("Strikes", [])
            if isinstance(strikes, list) and strikes:
                strike = safe_float(strikes[0])

        open_interest = safe_int(
            item.get("DailyOpenInterest"),
            0
        )
        volume = safe_int(
            item.get("Volume"),
            0
        )

        # No hard OI/volume cutoff yet. We use both as ranking
        # preferences so V1 does not invent an unapproved rule.
        # Lower score is better.
        delta_distance = abs(
            abs_delta - target_delta_mid
        )

        spread_penalty = spread_pct / 100.0
        oi_bonus = min(open_interest, 5000) / 500000.0
        volume_bonus = min(volume, 5000) / 1000000.0

        score = (
            delta_distance
            + spread_penalty
            - oi_bonus
            - volume_bonus
        )

        spread_status = (
            "PREFERRED"
            if spread_pct <= preferred_spread_pct
            else "ACCEPTABLE"
        )

        gross_cost = ask * 100.0 * quantity_contracts
        planned_exit_price = ask * (1.0 - max_loss_pct / 100.0)
        planned_target_price = ask * (1.0 + profit_target_pct / 100.0)
        planned_risk_dollars = gross_cost * (max_loss_pct / 100.0)
        planned_profit_dollars = gross_cost * (profit_target_pct / 100.0)
        reward_risk = (
            planned_profit_dollars / planned_risk_dollars
            if planned_risk_dollars > 0
            else None
        )

        return {
            "symbol": symbol,
            "option_type": option_type.title(),
            "expiration": expiration_date.isoformat(),
            "dte": dte,
            "strike": (
                round(strike, 4)
                if strike is not None
                else ""
            ),
            "delta": round(delta_raw, 6),
            "abs_delta": round(abs_delta, 6),
            "bid": round(bid, 4),
            "ask": round(ask, 4),
            "mid": round(mid, 4),
            "last": (
                round(last, 4)
                if last is not None
                else ""
            ),
            "spread": round(spread, 4),
            "spread_pct": round(spread_pct, 4),
            "spread_status": spread_status,
            "volume": volume,
            "open_interest": open_interest,
            "gamma": item.get("Gamma", ""),
            "theta": item.get("Theta", ""),
            "vega": item.get("Vega", ""),
            "implied_volatility": item.get(
                "ImpliedVolatility",
                ""
            ),
            "probability_itm": item.get(
                "ProbabilityITM",
                ""
            ),
            "probability_otm": item.get(
                "ProbabilityOTM",
                ""
            ),
            "quantity_contracts": quantity_contracts,
            "gross_premium_cost": round(gross_cost, 2),
            "absolute_worst_case_loss": round(gross_cost, 2),
            "max_loss_pct": max_loss_pct,
            "planned_exit_option_price": round(planned_exit_price, 4),
            "planned_risk_dollars": round(planned_risk_dollars, 2),
            "profit_target_pct": profit_target_pct,
            "planned_target_option_price": round(planned_target_price, 4),
            "planned_profit_dollars": round(planned_profit_dollars, 2),
            "reward_risk": (
                round(reward_risk, 4)
                if reward_risk is not None
                else ""
            ),
            "score": round(score, 8),
        }

    # ----------------------------------------------------------
    # 1) GET AVAILABLE QQQ EXPIRATIONS
    # ----------------------------------------------------------
    expiration_url = (
        f"{TS_API_BASE_URL}"
        f"/marketdata/options/expirations/{underlying}"
    )

    try:
        expiration_response = requests.get(
            expiration_url,
            headers=ts_headers(access_token),
            timeout=20
        )
    except requests.RequestException as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "underlying": underlying,
            "error": (
                f"QQQ expiration request failed: {exc}"
            )
        }), 502

    if not expiration_response.ok:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "underlying": underlying,
            "status_code": expiration_response.status_code,
            "response": expiration_response.text[:1000]
        }), expiration_response.status_code

    try:
        expiration_body = expiration_response.json()
    except ValueError:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "underlying": underlying,
            "error": (
                "TradeStation expiration response was not valid JSON."
            )
        }), 502


    expirations = (
        expiration_body.get("Expirations", [])
        if isinstance(expiration_body, dict)
        else []
    )

    today_et = now_et().date()
    eligible_expirations = []

    for expiration_item in expirations:
        if not isinstance(expiration_item, dict):
            continue

        expiration_date = parse_expiration(
            expiration_item.get("Date")
        )

        if expiration_date is None:
            continue

        dte = (
            expiration_date - today_et
        ).days

        expiration_type = str(
            expiration_item.get("Type", "")
        ).strip()

        # Accept every listed QQQ expiration at 1-2 calendar DTE.
        # This includes regular Monthly and Weekly expirations.  The
        # frozen allowed_dte list continues to exclude 0 DTE.
        if dte in allowed_dte:
            eligible_expirations.append({
                "date": expiration_date,
                "dte": dte,
                "type": expiration_type,
            })

    eligible_expirations.sort(
        key=lambda item: (
            item["dte"],
            item["date"]
        )
    )

    if not eligible_expirations:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "underlying": underlying,
            "allowed_dte": allowed_dte,
            "expiration_type": "Monthly or Weekly",
            "error": (
                "No QQQ Monthly or Weekly expiration was found at exactly "
                "1 or 2 calendar DTE."
            )
        }), 404

    # ----------------------------------------------------------
    # 2) STREAM INITIAL CHAIN SNAPSHOT FOR EACH 1-2 DTE EXPIRY
    # ----------------------------------------------------------
    all_candidates = []
    stream_notes = []

    chain_url = (
        f"{TS_API_BASE_URL}"
        f"/marketdata/stream/options/chains/{underlying}"
    )

    for expiry in eligible_expirations:
        expiration_date = expiry["date"]
        expiration_param = expiration_date.strftime(
            "%m-%d-%Y"
        )

        chain_params = {
            "expiration": expiration_param,
            "strikeProximity": strike_proximity,
            "spreadType": "Single",
            "enableGreeks": "true",
            "optionType": "All",
        }

        chain_response = None
        message_count = 0
        candidate_count = 0

        try:
            chain_response = requests.get(
                chain_url,
                headers=ts_headers(access_token),
                params=chain_params,
                stream=True,
                timeout=(5, 4)
            )

            if not chain_response.ok:
                stream_notes.append({
                    "expiration": expiration_date.isoformat(),
                    "dte": expiry["dte"],
                    "ok": False,
                    "status_code": chain_response.status_code,
                    "response": chain_response.text[:500]
                })
                chain_response.close()
                continue

            # For Single + All with strikeProximity=12, an initial
            # snapshot is normally about 50 contracts (25 strikes x
            # Call/Put). We stop after 60 messages so this HTTP route
            # never becomes a permanent streaming connection.
            for line in chain_response.iter_lines():
                if not line:
                    continue

                text = line.decode(
                    "utf-8",
                    errors="replace"
                ).strip()

                if not text:
                    continue

                try:
                    item = json.loads(text)
                except ValueError:
                    continue

                if item.get("StreamStatus") == "EndSnapshot":
                    break

                if item.get("StreamStatus") == "GoAway":
                    break

                message_count += 1

                candidate = candidate_from_chain(
                    item,
                    expiry["dte"],
                    expiration_date
                )

                if candidate is not None:
                    all_candidates.append(candidate)
                    candidate_count += 1

                if message_count >= 60:
                    break

        except requests.RequestException as exc:
            # If the stream times out after its initial burst, keep
            # any candidates already collected and report the note.
            stream_notes.append({
                "expiration": expiration_date.isoformat(),
                "dte": expiry["dte"],
                "ok": candidate_count > 0,
                "message_count": message_count,
                "candidate_count": candidate_count,
                "note": str(exc)[:300]
            })
        finally:
            if chain_response is not None:
                try:
                    chain_response.close()
                except Exception:
                    pass

        if not any(
            note.get("expiration")
            == expiration_date.isoformat()
            for note in stream_notes
        ):
            stream_notes.append({
                "expiration": expiration_date.isoformat(),
                "dte": expiry["dte"],
                "ok": True,
                "message_count": message_count,
                "candidate_count": candidate_count,

            })

    calls = [
        item
        for item in all_candidates
        if item["option_type"] == "Call"
    ]

    puts = [
        item
        for item in all_candidates
        if item["option_type"] == "Put"
    ]

    calls.sort(key=lambda item: item["score"])
    puts.sort(key=lambda item: item["score"])

    best_call = calls[0] if calls else None
    best_put = puts[0] if puts else None

    selected = None

    if direction == "BULLISH":
        selected = best_call
    elif direction == "BEARISH":
        selected = best_put

    if direction == "BULLISH" and best_call is None:
        selection_status = "NO QUALIFIED CALL"
    elif direction == "BEARISH" and best_put is None:
        selection_status = "NO QUALIFIED PUT"
    elif direction == "BOTH":
        selection_status = (
            "REFERENCE ONLY - BOTH SIDES RETURNED"
        )
    else:
        selection_status = "QUALIFIED CONTRACT FOUND"

    return jsonify({
        "ok": True,
        "read_only": True,
        "order_sent": False,
        "approval_enabled": False,
        "underlying": underlying,
        "direction": direction,
        "selection_status": selection_status,
        "rules": {
            "expiration_type": "Monthly or Weekly",
            "allowed_dte": allowed_dte,
            "target_abs_delta": [
                target_delta_min,
                target_delta_max
            ],
            "preferred_spread_pct_max": (
                preferred_spread_pct
            ),
            "reject_spread_pct_above": max_spread_pct,
            "liquidity_rule": (
                "Open interest and volume are ranking preferences; "
                "no hard cutoff is enabled in V1."
            ),
            "quantity_contracts": quantity_contracts,
            "max_loss_pct": max_loss_pct,
            "profit_target_pct": profit_target_pct,
            "exit_rule": (
                "EXIT WHEN -35% MAX LOSS OR +50% PROFIT TARGET "
                "IS REACHED, WHICHEVER OCCURS FIRST"
            ),
        },
        "eligible_expirations": [
            {
                "date": item["date"].isoformat(),
                "dte": item["dte"],
                "type": item["type"],
            }
            for item in eligible_expirations
        ],
        "qualified_candidate_count": len(all_candidates),
        "best_call": best_call,
        "best_put": best_put,
        "selected_contract": selected,
        "stream_notes": stream_notes,
        "risk_gate": {
            "quantity_contracts": quantity_contracts,
            "entry_reference": "LIVE ASK",
            "max_loss_pct": max_loss_pct,
            "profit_target_pct": profit_target_pct,
            "reward_risk": round(profit_target_pct / max_loss_pct, 4),
            "exit_rule": (
                "WHICHEVER OCCURS FIRST: -35% PREMIUM LOSS OR "
                "+50% PREMIUM GAIN"
            ),
            "approval": "DISABLED",
            "order_capability": "DISABLED - READ ONLY"
        },
        "next_step": (
            "Verify selector output against OptionStation Pro. "
            "No option order can be sent from this route."
        )
    })



# ==============================================================
# ODTS QQQ UNIFIED CONTROL STATUS V1
# READ ONLY / AUTO DIRECTION -> CALL OR PUT CANDIDATE
# ============================================================== 

def _odts_indicator_snapshot():
    """Return the verified QQQ 3-minute indicator route as a dict."""
    # Call the verified route function directly. Avoid Flask's
    # test_request_context at runtime because flask.testing can trigger
    # an import-cycle failure under the deployed Python/Flask stack.
    response = odts_qqq_indicators_test()

    status_code = 200
    if isinstance(response, tuple):
        flask_response = response[0]
        if len(response) > 1:
            status_code = int(response[1])
    else:
        flask_response = response
        status_code = int(getattr(flask_response, "status_code", 200))

    try:
        payload = flask_response.get_json()
    except Exception:
        payload = None

    if status_code >= 400 or not isinstance(payload, dict):
        return False, {
            "error": "ODTS indicator route did not return a usable response.",
            "status_code": status_code,
        }

    if not payload.get("ok"):
        return False, payload

    return True, payload


@app.get("/odts-control-status")
def odts_control_status():
    """
    One READ-ONLY Excel-friendly ODTS snapshot.

    Direction is determined automatically from the current verified
    3-minute QQQ ZLEMA state:
        +1 -> BULLISH -> CALL selector
        -1 -> BEARISH -> PUT selector
         0 -> NEUTRAL -> no option selection

    This route NEVER submits an order and does not alter SOXL logic.
    """
    indicators_ok, indicators = _odts_indicator_snapshot()

    if not indicators_ok:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "environment": "SIM",
            "error": indicators.get(
                "error",
                "Unable to read QQQ indicators."
            ),
            "next_step": indicators.get("next_step", "Open /login"),
        }), int(indicators.get("status_code", 502) or 502)

    zlema_state = int(indicators.get("zlema_state", 0) or 0)
    zlema_confirm = int(indicators.get("zlema_confirm", 0) or 0)
    qqq_close = _odts_float(indicators.get("qqq_close"))
    vwap = _odts_float(indicators.get("vwap"))
    ema21 = _odts_float(indicators.get("ema21"))
    adx14 = _odts_float(indicators.get("adx14"))

    if zlema_state > 0:
        direction = "BULLISH"
        option_side = "CALL"
    elif zlema_state < 0:

        direction = "BEARISH"
        option_side = "PUT"
    else:
        direction = "NEUTRAL"
        option_side = ""

    trend_alignment = "WAIT"
    if (
        direction == "BULLISH"
        and qqq_close is not None
        and vwap is not None
        and ema21 is not None
        and qqq_close > vwap
        and qqq_close > ema21
    ):
        trend_alignment = "YES"
    elif (
        direction == "BEARISH"
        and qqq_close is not None
        and vwap is not None
        and ema21 is not None
        and qqq_close < vwap
        and qqq_close < ema21
    ):
        trend_alignment = "YES"

    zlema_gate = "YES" if zlema_confirm >= 2 else "WAIT"

    if adx14 is not None and adx14 >= 20.0:
        adx_gate = "YES"
    elif adx14 is not None and adx14 >= 15.0:
        adx_gate = "CAUTION"
    else:
        adx_gate = "WAIT"

    selected = None
    selector_error = ""

    if direction in {"BULLISH", "BEARISH"}:
        selector_ok, selector_result = _odts_selector_snapshot(direction)
        if selector_ok:
            selected = selector_result
        else:
            selector_error = str(
                selector_result.get(
                    "error",
                    "No qualified option contract is available."
                )
            )

    contract_gate = "WAIT"
    risk_gate = "WAIT"

    if isinstance(selected, dict):
        dte = int(selected.get("dte", 0) or 0)
        abs_delta = _odts_float(selected.get("abs_delta"))
        spread_pct = _odts_float(selected.get("spread_pct"))

        contract_qualified = (
            dte in {1, 2}
            and abs_delta is not None
            and 0.50 <= abs_delta <= 0.65
            and spread_pct is not None
            and spread_pct <= 15.0
        )

        if contract_qualified:
            contract_gate = "YES"
            risk_gate = "YES"

    # This is intentionally a conservative pre-approval decision.
    # Human APPROVE/PASS remains required for entry; this route itself
    # is strictly read-only.
    setup_ready = (
        direction in {"BULLISH", "BEARISH"}
        and trend_alignment == "YES"
        and zlema_gate == "YES"
        and adx_gate in {"YES", "CAUTION"}
        and contract_gate == "YES"
        and risk_gate == "YES"
    )

    if setup_ready:
        decision = option_side
        approval_status = "READY FOR PROPOSAL"
    else:
        decision = "WAIT"
        approval_status = "WAIT"

    def sval(key, default=""):
        if not isinstance(selected, dict):
            return default
        value = selected.get(key, default)
        return default if value is None else value

    return jsonify({
        "ok": True,
        "read_only": True,
        "order_sent": False,
        "environment": "SIM",
        "symbol": "QQQ",
        "timeframe": indicators.get("timeframe", "3 Minute"),
        "bar_timestamp": indicators.get("bar_timestamp", ""),

        # Automatic direction / decision
        "direction": direction,
        "option_side": option_side,
        "decision": decision,
        "approval_status": approval_status,

        # QQQ live indicators
        "qqq_close": indicators.get("qqq_close", ""),
        "zlema_state": zlema_state,
        "zlema_confirm": zlema_confirm,
        "adx14": indicators.get("adx14", ""),
        "vwap": indicators.get("vwap", ""),
        "ema21": indicators.get("ema21", ""),

        # Gate status
        "trend_alignment_gate": trend_alignment,
        "zlema_confirmation_gate": zlema_gate,
        "adx_gate": adx_gate,
        "contract_gate": contract_gate,
        "risk_gate": risk_gate,

        # Current automatically selected contract
        "option_symbol": sval("symbol"),
        "option_type": sval("option_type"),
        "expiration": sval("expiration"),
        "dte": sval("dte"),
        "strike": sval("strike"),
        "bid": sval("bid"),
        "ask": sval("ask"),
        "mid": sval("mid"),
        "spread_pct": sval("spread_pct"),
        "abs_delta": sval("abs_delta"),
        "volume": sval("volume"),
        "open_interest": sval("open_interest"),
        "implied_volatility": sval("implied_volatility"),

        # Frozen 1-contract risk / reward fields
        "quantity_contracts": sval("quantity_contracts", 1),
        "contract_cost_dollars": sval("gross_premium_cost"),
        "max_loss_pct": sval("max_loss_pct", 35.0),
        "planned_risk_dollars": sval("planned_risk_dollars"),
        "stop_option_price": sval("planned_exit_option_price"),
        "profit_target_pct": sval("profit_target_pct", 50.0),
        "planned_profit_dollars": sval("planned_profit_dollars"),
        "target_option_price": sval("planned_target_option_price"),
        "reward_risk": sval("reward_risk", 1.4286),

        "selector_error": selector_error,
        "safety": (
            "READ ONLY. Automatic direction and contract selection only. "
            "Human APPROVE/PASS is still required. SOXL order functions "
            "are not used by this endpoint."
        ),
    })


# ==============================================================
# ODTS QQQ APPROVAL-READY EMAIL ALERT V1
# NOTIFICATION ONLY / NO ORDER SUBMISSION
# ==============================================================

def _odts_email_config_ok():
    return bool(
        ODTS_EMAIL_SENDER
        and ODTS_EMAIL_RECIPIENT
        and ODTS_EMAIL_APP_PASSWORD
    )


def _odts_email_state_update(**kwargs):
    with odts_email_lock:
        odts_email_state.update(kwargs)


def _odts_email_state_snapshot():
    with odts_email_lock:

        return dict(odts_email_state)


def _odts_control_snapshot_for_email():
    """Call the existing READ-ONLY unified control route and return a dict."""
    # Background email worker: use only an application context.
    # This avoids importing flask.testing / EnvironBuilder at runtime.
    with app.app_context():
        response = odts_control_status()

    status_code = 200
    if isinstance(response, tuple):
        flask_response = response[0]
        if len(response) > 1:
            status_code = int(response[1])
    else:
        flask_response = response
        status_code = int(getattr(flask_response, "status_code", 200))

    try:
        payload = flask_response.get_json()
    except Exception:
        payload = None

    if status_code >= 400 or not isinstance(payload, dict):
        return False, {
            "error": "ODTS control-status route did not return a usable response.",
            "status_code": status_code,
        }

    if not payload.get("ok"):
        return False, payload

    return True, payload


def _odts_setup_is_approval_ready(snapshot):
    if not isinstance(snapshot, dict):
        return False

    decision = str(snapshot.get("decision") or "").strip().upper()
    risk_gate = str(snapshot.get("risk_gate") or "").strip().upper()
    contract_gate = str(snapshot.get("contract_gate") or "").strip().upper()
    option_symbol = str(snapshot.get("option_symbol") or "").strip()

    return bool(
        decision in {"CALL", "PUT"}
        and risk_gate == "YES"
        and contract_gate == "YES"
        and option_symbol.upper().startswith("QQQ")
    )


def _odts_send_email(subject, body):
    """Send one Gmail SMTP message. Notification only; no trading side effects."""
    if not _odts_email_config_ok():
        return False, "Email configuration is incomplete in Render."

    message = EmailMessage()
    message["From"] = ODTS_EMAIL_SENDER
    message["To"] = ODTS_EMAIL_RECIPIENT
    message["Subject"] = subject
    message.set_content(body)

    try:
        with smtplib.SMTP_SSL(
            "smtp.gmail.com",
            465,
            timeout=20
        ) as smtp:
            smtp.login(
                ODTS_EMAIL_SENDER,
                ODTS_EMAIL_APP_PASSWORD
            )
            smtp.send_message(message)
    except Exception as exc:
        log.exception("ODTS EMAIL SEND FAILED | %s", exc)
        return False, str(exc)

    return True, "Email sent."


def _odts_build_approval_email(snapshot):
    direction = str(snapshot.get("direction") or "").upper()
    decision = str(snapshot.get("decision") or "").upper()
    option_symbol = str(snapshot.get("option_symbol") or "")
    qqq_close = snapshot.get("qqq_close", "")
    dte = snapshot.get("dte", "")
    strike = snapshot.get("strike", "")
    bid = snapshot.get("bid", "")
    ask = snapshot.get("ask", "")
    delta = snapshot.get("abs_delta", "")
    cost = snapshot.get("contract_cost_dollars", "")
    risk = snapshot.get("planned_risk_dollars", "")
    stop = snapshot.get("stop_option_price", "")
    target = snapshot.get("target_option_price", "")
    rr = snapshot.get("reward_risk", "")

    subject = f"ODTS QQQ APPROVAL REQUIRED - {decision}"
    proposal_url = (
        "https://zerolag-autotrader-v.onrender.com/"
        f"odts-approval-test?direction={direction}"
    )

    body = f"""ODTS QQQ setup is READY FOR YOUR APPROVAL.

Decision: {decision}
Direction: {direction}
QQQ Price: {qqq_close}
Option: {option_symbol}
DTE: {dte}
Strike: {strike}
Bid / Ask: {bid} / {ask}
Absolute Delta: {delta}
Contract Cost: ${cost}
Planned Max Risk: ${risk}
Stop Option Price: {stop}
Target Option Price: {target}
Reward/Risk: {rr}

Risk Gate: YES
Contract Gate: YES
Quantity: 1 contract
Environment: SIM

Create/refresh proposal:
{proposal_url}

Human APPROVE/PASS is still required. This email itself does not place an order.
"""
    return subject, body


def _odts_email_alert_worker():
    _odts_email_state_update(running=True, last_status="STARTED")

    while True:
.|ó~­¢G§²ÚîÆ­yßl-iv-percentile-test")
def odts_nvda_eulerpool_iv_percentile_test():
    """
    Diagnostic-only test of the Eulerpool IV Rank / IV Percentile endpoint.

    Safety:
    - Reads EULERPOOL_API_KEY only from Render environment variables.
    - Never returns the API key.
    - Does not call TradeStation order functions.
    - Does not alter the existing covered-call approval endpoint.
    - Does not alter SOXL or QQQ logic.
    """
    api_key = os.getenv("EULERPOOL_API_KEY", "").strip()
    symbol = "NVDA"
    url = f"https://api.eulerpool.com/v1/volatility/{symbol}/iv-rank"

    if not api_key:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "NVDA_COVERED_CALL",
            "test": "EULERPOOL_IV_PERCENTILE_CONNECTION",
            "symbol": symbol,
            "api_key_configured": False,
            "error": "EULERPOOL_API_KEY is not configured in Render.",
            "safety": "READ ONLY diagnostic. No TradeStation or other order function is called."
        }), 500

    try:
        response = requests.get(
            url,
            headers={
                "Authorization": f"Bearer {api_key}",
                "Accept": "application/json",
                "User-Agent": "ZeroLag-AutoTrader-V/ODTS-NVDA-IV-Test"
            },
            timeout=(5, 10)
        )
    except requests.RequestException as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "NVDA_COVERED_CALL",
            "test": "EULERPOOL_IV_PERCENTILE_CONNECTION",
            "symbol": symbol,
            "api_key_configured": True,
            "error": f"Eulerpool request failed: {exc}",
            "safety": "READ ONLY diagnostic. No TradeStation or other order function is called."
        }), 502

    try:
        body = response.json()
    except ValueError:
        body = None

    if not response.ok:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "NVDA_COVERED_CALL",
            "test": "EULERPOOL_IV_PERCENTILE_CONNECTION",
            "symbol": symbol,
            "api_key_configured": True,
            "status_code": response.status_code,
            "provider_response": (
                body if body is not None else response.text[:1000]
            ),
            "safety": "READ ONLY diagnostic. No TradeStation or other order function is called."
        }), response.status_code

    def find_iv_fields(value, path=""):
        found = {}
        if isinstance(value, dict):
            for key, child in value.items():
                child_path = f"{path}.{key}" if path else str(key)
                normalized = "".join(
                    ch for ch in str(key).lower() if ch.isalnum()
                )
                if (
                    "ivpercentile" in normalized
                    or "impliedvolatilitypercentile" in normalized
                    or "ivrank" in normalized
                    or "impliedvolatilityrank" in normalized
                ):
                    found[child_path] = child
                found.update(find_iv_fields(child, child_path))
        elif isinstance(value, list):
            for index, child in enumerate(value[:25]):
                child_path = f"{path}[{index}]"
                found.update(find_iv_fields(child, child_path))
        return found

    discovered = find_iv_fields(body)

    return jsonify({
        "ok": True,
        "read_only": True,
        "order_sent": False,
        "project": "NVDA_COVERED_CALL",
        "test": "EULERPOOL_IV_PERCENTILE_CONNECTION",
        "provider": "Eulerpool",
        "symbol": symbol,
        "api_key_configured": True,
        "status_code": response.status_code,
        "iv_percentile_or_rank_fields_found": bool(discovered),
        "discovered_iv_fields": discovered,
        "provider_payload": body,
        "next_interpretation": (
            "Connection succeeded. Validate the exact IV Percentile field, value, "
            "scale, and meaning against the TradeStation OptionStation display "
            "before connecting it to the covered-call approval gate."
        ),
        "safety": (
            "READ ONLY diagnostic. Existing NVDA covered-call approval, QQQ, "
            "SOXL, and all order functions are unchanged."
        )
    }), 200


# ==============================================================
# UNIVERSAL OPTIONS SIM LAB V1 - PHASE 2
# SIM ORDER CONFIRMATION ONLY / NEVER SUBMITS AN ORDER
# ==============================================================

UNIVERSAL_OPTIONS_SIM_API_BASE_URL = "https://sim-api.tradestation.com/v3"
UNIVERSAL_OPTIONS_ALLOWED_ACTIONS = {
    "BUYTOOPEN",
    "SELLTOOPEN",
    "BUYTOCLOSE",
    "SELLTOCLOSE",
}
UNIVERSAL_OPTIONS_ALLOWED_PRICE_EFFECTS = {"DEBIT", "CREDIT"}


def _universal_positive_number(value, field_name, allow_zero=False):
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{field_name} must be numeric.")

    minimum_ok = number >= 0 if allow_zero else number > 0
    if not minimum_ok:
        comparison = "zero or greater" if allow_zero else "greater than zero"
        raise ValueError(f"{field_name} must be {comparison}.")
    return number


def _build_universal_sim_confirmation(payload):
    """Validate an Excel/API request and build one SIM confirmation payload."""
    if not isinstance(payload, dict):
        raise ValueError("Request body must be one JSON object.")

    strategy_name = str(payload.get("strategy_name") or "").strip().upper()
    underlying = str(payload.get("underlying") or "").strip().upper()
    price_effect = str(payload.get("price_effect") or "").strip().upper()
    legs = payload.get("legs")

    if not strategy_name:
        raise ValueError("strategy_name is required.")
    if not underlying or not underlying.replace(".", "").isalnum():
        raise ValueError("underlying is required and must be a ticker symbol.")
    if price_effect not in UNIVERSAL_OPTIONS_ALLOWED_PRICE_EFFECTS:
        raise ValueError("price_effect must be DEBIT or CREDIT.")
    if not isinstance(legs, list) or not 2 <= len(legs) <= 4:
        raise ValueError("legs must contain exactly 2, 3, or 4 option legs.")

    contracts_number = _universal_positive_number(
        payload.get("contracts", 1), "contracts"
    )
    if not contracts_number.is_integer() or contracts_number > 10:
        raise ValueError("contracts must be a whole number from 1 through 10.")
    contracts = int(contracts_number)

    net_price = round(
        _universal_positive_number(payload.get("net_price"), "net_price"),
        2,
    )
    max_loss_dollars = round(
        _universal_positive_number(
            payload.get("max_loss_dollars"), "max_loss_dollars"
        ),
        2,
    )
    max_capital_dollars = round(
        _universal_positive_number(
            payload.get("max_capital_dollars"), "max_capital_dollars"
        ),
        2,
    )
    if max_loss_dollars > max_capital_dollars:
        raise ValueError(
            "Blocked: max_loss_dollars exceeds max_capital_dollars."
        )

    expirations = set()
    order_legs = []
    normalized_legs = []
    for index, leg in enumerate(legs, start=1):
        if not isinstance(leg, dict):
            raise ValueError(f"leg {index} must be a JSON object.")

        symbol = str(leg.get("symbol") or "").strip().upper()
        expiration = str(leg.get("expiration") or "").strip()
        trade_action = str(leg.get("trade_action") or "").strip().upper()
        ratio_number = _universal_positive_number(
            leg.get("ratio", 1), f"leg {index} ratio"
        )

        if not symbol or not symbol.startswith(underlying):
            raise ValueError(
                f"leg {index} symbol must be copied from TradeStation and "
                f"must begin with {underlying}."
            )
        if trade_action not in UNIVERSAL_OPTIONS_ALLOWED_ACTIONS:
            raise ValueError(
                f"leg {index} trade_action must be BUYTOOPEN, SELLTOOPEN, "
                "BUYTOCLOSE, or SELLTOCLOSE."
            )
        if not ratio_number.is_integer() or ratio_number > 10:
            raise ValueError(f"leg {index} ratio must be a whole number from 1 to 10.")
        if not expiration:
            raise ValueError(f"leg {index} expiration is required (YYYY-MM-DD).")
        try:
            datetime.strptime(expiration, "%Y-%m-%d")
        except ValueError:
            raise ValueError(f"leg {index} expiration must use YYYY-MM-DD.")

        ratio = int(ratio_number)
        quantity = ratio * contracts
        expirations.add(expiration)
        order_legs.append({
            "Symbol": symbol,
            "Quantity": str(quantity),
            "TradeAction": trade_action,
        })
        normalized_legs.append({
            "leg": index,
            "symbol": symbol,
            "expiration": expiration,
            "ratio": ratio,
            "quantity": quantity,
            "trade_action": trade_action,
        })

    if len(expirations) != 1:
        raise ValueError(
            "Blocked: TradeStation native multi-leg confirmation requires all "
            "legs to use the same expiration. Double Calendars remain available "
            "for Excel analysis only until TradeStation confirms a safe native "
            "mixed-expiration order format."
        )

    order = {
        "AccountID": TS_SIM_ACCOUNT_ID,
        "OrderType": "Limit",
        "LimitPrice": f"{net_price:.2f}",
        "TimeInForce": {"Duration": "DAY"},
        "Route": "Intelligent",
        "Legs": order_legs,
    }
    return {
        "strategy_name": strategy_name,
        "underlying": underlying,
        "contracts": contracts,
        "price_effect": price_effect,
        "net_price": net_price,
        "max_loss_dollars": max_loss_dollars,
        "max_capital_dollars": max_capital_dollars,
        "expiration": next(iter(expirations)),
        "legs": normalized_legs,
        "order": order,
    }


@app.get("/universal-options-sim-preview-status")
def universal_options_sim_preview_status():
    return jsonify({
        "ok": True,
        "project": "UNIVERSAL_OPTIONS_SIM_LAB_V1",
        "phase": "2_PREVIEW_ONLY",
        "authenticated": bool(token_store.get("access_token")),
        "sim_account_configured": bool(TS_SIM_ACCOUNT_ID),
        "api_base": UNIVERSAL_OPTIONS_SIM_API_BASE_URL,
        "read_only": True,
        "order_sent": False,
        "submit_endpoint_present": False,
        "supported_now": [
            "VERTICAL",
            "BUTTERFLY",
            "IRON_CONDOR",
            "CUSTOM_2_TO_4_LEG_SAME_EXPIRATION",
        ],
        "analysis_only_now": ["CALENDAR", "DOUBLE_CALENDAR"],
        "next_step": "POST validated JSON to /universal-options-sim-preview.",
    }), 200


@app.post("/universal-options-sim-preview")
def universal_options_sim_preview():
    """
    Ask TradeStation SIM to confirm/estimate one same-expiration spread.
    This route deliberately has no call to /orderexecution/orders.
    """
    if not request.is_json:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": "Content-Type must be application/json.",
        }), 415

    if not TS_SIM_ACCOUNT_ID:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": "TS_SIM_ACCOUNT_ID is missing.",
        }), 503

    try:
        confirmation = _build_universal_sim_confirmation(
            request.get_json(silent=False)
        )
    except (ValueError, TypeError) as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": str(exc),
        }), 400

    access_token, error = get_valid_access_token()
    if not access_token:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": error,
            "next_step": "Open /login and authenticate TradeStation.",
        }), 401

    confirm_url = (
        f"{UNIVERSAL_OPTIONS_SIM_API_BASE_URL}/orderexecution/orderconfirm"
    )
    try:
        response = requests.post(
            confirm_url,
            headers=ts_headers(access_token),
            json=confirmation["order"],
            timeout=20,
        )
    except requests.RequestException as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": f"TradeStation SIM confirmation request failed: {exc}",
            "validated_input": {
                key: value for key, value in confirmation.items() if key != "order"
            },
        }), 502

    try:
        ts_body = response.json()
    except ValueError:
        ts_body = {"raw_response": response.text[:2000]}

    result = {
        "ok": response.ok,
        "project": "UNIVERSAL_OPTIONS_SIM_LAB_V1",
        "phase": "2_PREVIEW_ONLY",
        "read_only": True,
        "order_sent": False,
        "submit_endpoint_present": False,
        "sim_api_base": UNIVERSAL_OPTIONS_SIM_API_BASE_URL,
        "trade_station_status_code": response.status_code,
        "validated_input": {
            key: value for key, value in confirmation.items() if key != "order"
        },
        "trade_station_confirmation": ts_body,
        "safety": (
            "CONFIRMATION ONLY. This route cannot place, replace, cancel, "
            "or close an order."
        ),
    }
    return jsonify(result), 200 if response.ok else 502


@app.get("/universal-options-sim-preview-link")
def universal_options_sim_preview_link():
    """Excel-friendly GET wrapper for SIM confirmation only; never submits."""
    leg_count_text = str(request.args.get("leg_count") or "").strip()
    try:
        leg_count = int(leg_count_text)
    except ValueError:
        leg_count = 0

    legs = []
    for index in range(1, leg_count + 1):
        legs.append({
            "symbol": request.args.get(f"leg{index}_symbol"),
            "expiration": request.args.get(f"leg{index}_expiration"),
            "ratio": request.args.get(f"leg{index}_ratio", "1"),
            "trade_action": request.args.get(f"leg{index}_action"),
        })

    payload = {
        "strategy_name": request.args.get("strategy_name"),
        "underlying": request.args.get("underlying"),
        "contracts": request.args.get("contracts", "1"),
        "price_effect": request.args.get("price_effect"),
        "net_price": request.args.get("net_price"),
        "max_loss_dollars": request.args.get("max_loss_dollars"),
        "max_capital_dollars": request.args.get("max_capital_dollars"),
        "legs": legs,
    }

    if not TS_SIM_ACCOUNT_ID:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": "TS_SIM_ACCOUNT_ID is missing.",
        }), 503

    try:
        confirmation = _build_universal_sim_confirmation(payload)
    except (ValueError, TypeError) as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": str(exc),
        }), 400

    access_token, error = get_valid_access_token()
    if not access_token:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": error,
            "next_step": "Open /login and authenticate TradeStation.",
        }), 401

    try:
        response = requests.post(
            f"{UNIVERSAL_OPTIONS_SIM_API_BASE_URL}/orderexecution/orderconfirm",
            headers=ts_headers(access_token),
            json=confirmation["order"],
            timeout=20,
        )
    except requests.RequestException as exc:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "error": f"TradeStation SIM confirmation request failed: {exc}",
        }), 502

    try:
        ts_body = response.json()
    except ValueError:
        ts_body = {"raw_response": response.text[:2000]}

    return jsonify({
        "ok": response.ok,
        "project": "UNIVERSAL_OPTIONS_SIM_LAB_V1",
        "phase": "2_EXCEL_LINK_PREVIEW_ONLY",
        "read_only": True,
        "order_sent": False,
        "submit_endpoint_present": False,
        "sim_api_base": UNIVERSAL_OPTIONS_SIM_API_BASE_URL,
        "trade_station_status_code": response.status_code,
        "validated_input": {
            key: value for key, value in confirmation.items() if key != "order"
        },
        "trade_station_confirmation": ts_body,
        "safety": "CONFIRMATION ONLY. No order can be submitted by this link.",
    }), 200 if response.ok else 502


# ==============================================================
# QQQ STAGE 1 HISTORICAL DIRECTION STUDY
# READ ONLY / UNDERLYING BARS ONLY / NO OPTION DATA / NO ORDERS
# ==============================================================

def _qqq_history_number(value, default=None):
    try:
        if value in (None, ""):
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def _qqq_history_median(values):
    clean = sorted(float(value) for value in values if value is not None)
    if not clean:
        return None
    middle = len(clean) // 2
    if len(clean) % 2:
        return clean[middle]
    return (clean[middle - 1] + clean[middle]) / 2.0


def _qqq_history_average(values):
    clean = [float(value) for value in values if value is not None]
    return (sum(clean) / len(clean)) if clean else None


def _qqq_history_ema_series(values, length):
    if not values:
        return []
    alpha = 2.0 / (float(length) + 1.0)
    result = [float(values[0])]
    for value in values[1:]:
        result.append(
            alpha * float(value) + (1.0 - alpha) * result[-1]
        )
    return result


def _qqq_history_adx_series(highs, lows, closes, length=14):
    """Return a Wilder ADX series aligned to the input bars."""
    count = len(closes)
    result = [None] * count
    if count < (length * 2 + 1):
        return result

    tr = [0.0] * count
    plus_dm = [0.0] * count
    minus_dm = [0.0] * count

    for index in range(1, count):
        tr[index] = max(
            highs[index] - lows[index],
            abs(highs[index] - closes[index - 1]),
            abs(lows[index] - closes[index - 1]),
        )
        up_move = highs[index] - highs[index - 1]
        down_move = lows[index - 1] - lows[index]
        plus_dm[index] = (
            up_move if up_move > down_move and up_move > 0 else 0.0
        )
        minus_dm[index] = (
            down_move if down_move > up_move and down_move > 0 else 0.0
        )

    atr = [None] * count
    plus_smoothed = [None] * count
    minus_smoothed = [None] * count
    seed_index = length
    atr[seed_index] = sum(tr[1:seed_index + 1]) / float(length)
    plus_smoothed[seed_index] = (
        sum(plus_dm[1:seed_index + 1]) / float(length)
    )
    minus_smoothed[seed_index] = (
        sum(minus_dm[1:seed_index + 1]) / float(length)
    )

    for index in range(seed_index + 1, count):
        atr[index] = (
            atr[index - 1] * (length - 1) + tr[index]
        ) / float(length)
        plus_smoothed[index] = (
            plus_smoothed[index - 1] * (length - 1) + plus_dm[index]
        ) / float(length)
        minus_smoothed[index] = (
            minus_smoothed[index - 1] * (length - 1) + minus_dm[index]
        ) / float(length)

    dx = [None] * count
    for index in range(seed_index, count):
        if not atr[index]:
            continue
        plus_di = 100.0 * plus_smoothed[index] / atr[index]
        minus_di = 100.0 * minus_smoothed[index] / atr[index]
        denominator = plus_di + minus_di
        dx[index] = (
            0.0
            if denominator == 0
            else 100.0 * abs(plus_di - minus_di) / denominator
        )

    first_adx_index = seed_index + length - 1
    first_dx = [
        dx[index]
        for index in range(seed_index, first_adx_index + 1)
        if dx[index] is not None
    ]
    if len(first_dx) != length:
        return result

    result[first_adx_index] = sum(first_dx) / float(length)
    for index in range(first_adx_index + 1, count):
        if dx[index] is None:
            continue
        result[index] = (
            result[index - 1] * (length - 1) + dx[index]
        ) / float(length)
    return result


def _qqq_history_adx_bucket(value):
    if value is None:
        return "UNAVAILABLE"
    if value < 15.0:
        return "BELOW_15"
    if value < 20.0:
        return "15_TO_20"
    if value < 25.0:
        return "20_TO_25"
    return "25_AND_ABOVE"


def _qqq_history_round(value, places=4):
    return round(value, places) if value is not None else ""


def _qqq_history_summarize(events, completed_session_count):
    horizons = ("return_15m_pct", "return_30m_pct", "return_60m_pct", "return_1545_pct")
    summary = {
        "trigger_days": len(events),
        "completed_sessions": completed_session_count,
        "trigger_frequency_pct": round(
            (len(events) / completed_session_count) * 100.0, 2
        ) if completed_session_count else 0.0,
        "no_trigger_days": max(completed_session_count - len(events), 0),
    }

    for field in horizons:
        values = [event.get(field) for event in events if event.get(field) is not None]
        label = field.replace("_pct", "")
        summary[label] = {
            "observations": len(values),
            "positive_pct": round(
                sum(1 for value in values if value > 0) / len(values) * 100.0,
                2,
            ) if values else "",
            "average_pct": _qqq_history_round(_qqq_history_average(values)),
            "median_pct": _qqq_history_round(_qqq_history_median(values)),
        }

    summary["mfe_to_1545"] = {
        "average_pct": _qqq_history_round(
            _qqq_history_average([event.get("mfe_to_1545_pct") for event in events])
        ),
        "median_pct": _qqq_history_round(
            _qqq_history_median([event.get("mfe_to_1545_pct") for event in events])
        ),
    }
    summary["mae_to_1545"] = {
        "average_pct": _qqq_history_round(
            _qqq_history_average([event.get("mae_to_1545_pct") for event in events])
        ),
        "median_pct": _qqq_history_round(
            _qqq_history_median([event.get("mae_to_1545_pct") for event in events])
        ),
    }

    adx_buckets = {}
    for bucket_name in ("BELOW_15", "15_TO_20", "20_TO_25", "25_AND_ABOVE", "UNAVAILABLE"):
        bucket_events = [
            event for event in events if event.get("adx_bucket") == bucket_name
        ]
        if not bucket_events:
            continue
        values_60 = [
            event.get("return_60m_pct")
            for event in bucket_events
            if event.get("return_60m_pct") is not None
        ]
        values_close = [
            event.get("return_1545_pct")
            for event in bucket_events
            if event.get("return_1545_pct") is not None
        ]
        adx_buckets[bucket_name] = {
            "triggers": len(bucket_events),
            "positive_60m_pct": round(
                sum(1 for value in values_60 if value > 0) / len(values_60) * 100.0,
                2,
            ) if values_60 else "",
            "average_60m_pct": _qqq_history_round(_qqq_history_average(values_60)),
            "median_60m_pct": _qqq_history_round(_qqq_history_median(values_60)),
            "positive_1545_pct": round(
                sum(1 for value in values_close if value > 0) / len(values_close) * 100.0,
                2,
            ) if values_close else "",
            "average_1545_pct": _qqq_history_round(_qqq_history_average(values_close)),
            "median_1545_pct": _qqq_history_round(_qqq_history_median(values_close)),
        }
    summary["adx_buckets"] = adx_buckets
    return summary


@app.get("/odts-qqq-stage1-history")
def odts_qqq_stage1_history():
    """
    Compare first-daily QQQ bullish signals over historical 3-minute bars.

    This route reads QQQ underlying OHLCV bars only. It does not request an
    option chain and has no order, confirmation, approval, or execution call.
    """
    access_token, error = get_valid_access_token()
    if not access_token:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "QQQ_STAGE1_HISTORY",
            "error": error,
            "next_step": "Open /login",
        }), 401

    try:
        requested_days = int(request.args.get("days", "183"))
    except (TypeError, ValueError):
        requested_days = 183
    requested_days = max(30, min(requested_days, 365))

    end_et = now_et()
    start_et = end_et - timedelta(days=requested_days)
    bars_url = f"{TS_API_BASE_URL}/marketdata/barcharts/QQQ"
    chunk_days = 30
    raw_bars_by_timestamp = {}
    chunk_start = start_et
    requests_completed = 0

    while chunk_start < end_et:
        chunk_end = min(chunk_start + timedelta(days=chunk_days), end_et)
        params = {
            "interval": "3",
            "unit": "Minute",
            "firstdate": chunk_start.astimezone(timezone.utc).isoformat(),
            "lastdate": chunk_end.astimezone(timezone.utc).isoformat(),
            "sessiontemplate": "Default",
        }

        try:
            response = requests.get(
                bars_url,
                headers=ts_headers(access_token),
                params=params,
                timeout=45,
            )
        except requests.RequestException as exc:
            return jsonify({
                "ok": False,
                "read_only": True,
                "order_sent": False,
                "project": "QQQ_STAGE1_HISTORY",
                "error": f"QQQ historical-bar request failed: {exc}",
                "requests_completed": requests_completed,
            }), 502

        if not response.ok:
            return jsonify({
                "ok": False,
                "read_only": True,
                "order_sent": False,
                "project": "QQQ_STAGE1_HISTORY",
                "status_code": response.status_code,
                "response": response.text[:1000],
                "failed_chunk_start": chunk_start.isoformat(),
                "failed_chunk_end": chunk_end.isoformat(),
                "requests_completed": requests_completed,
            }), response.status_code

        try:
            body = response.json()
        except ValueError:
            return jsonify({
                "ok": False,
                "read_only": True,
                "order_sent": False,
                "project": "QQQ_STAGE1_HISTORY",
                "error": "TradeStation historical bars were not valid JSON.",
                "requests_completed": requests_completed,
            }), 502

        chunk_bars = body.get("Bars", []) if isinstance(body, dict) else []
        for raw_bar in chunk_bars if isinstance(chunk_bars, list) else []:
            timestamp = str(raw_bar.get("TimeStamp", "")).strip()
            if timestamp:
                raw_bars_by_timestamp[timestamp] = raw_bar

        requests_completed += 1
        chunk_start = chunk_end + timedelta(seconds=1)

    raw_bars = list(raw_bars_by_timestamp.values())
    parsed_bars = []
    for raw_bar in raw_bars if isinstance(raw_bars, list) else []:
        try:
            raw_timestamp = str(raw_bar.get("TimeStamp", "")).strip()
            bar_dt = datetime.fromisoformat(
                raw_timestamp.replace("Z", "+00:00")
            ).astimezone(ET)
            high = float(raw_bar.get("High"))
            low = float(raw_bar.get("Low"))
            close = float(raw_bar.get("Close"))
            volume = float(raw_bar.get("TotalVolume", 0) or 0)
        except (TypeError, ValueError, OverflowError):
            continue

        minute_of_day = bar_dt.hour * 60 + bar_dt.minute
        if not (570 <= minute_of_day <= 960):
            continue
        parsed_bars.append({
            "dt": bar_dt,
            "date": bar_dt.date(),
            "minute": minute_of_day,
            "high": high,
            "low": low,
            "close": close,
            "volume": volume,
        })

    parsed_bars.sort(key=lambda item: item["dt"])
    if len(parsed_bars) < 100:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "project": "QQQ_STAGE1_HISTORY",
            "error": "Not enough completed QQQ 3-minute bars were returned.",
            "bars_received": len(parsed_bars),
        }), 502

    highs = [bar["high"] for bar in parsed_bars]
    lows = [bar["low"] for bar in parsed_bars]
    closes = [bar["close"] for bar in parsed_bars]
    ema21 = _qqq_history_ema_series(closes, 21)

    zlema_length = 5
    zlema_lag = int((zlema_length - 1) / 2)
    adjusted = []
    for index, close in enumerate(closes):
        adjusted.append(
            close
            if index < zlema_lag
            else close + (close - closes[index - zlema_lag])
        )
    zlema5 = _qqq_history_ema_series(adjusted, zlema_length)
    adx14 = _qqq_history_adx_series(highs, lows, closes, 14)

    session_pv = 0.0
    session_volume = 0.0
    current_session = None
    vwap = []
    indices_by_date = {}
    for index, bar in enumerate(parsed_bars):
        if bar["date"] != current_session:
            current_session = bar["date"]
            session_pv = 0.0
            session_volume = 0.0
        typical_price = (bar["high"] + bar["low"] + bar["close"]) / 3.0
        session_pv += typical_price * bar["volume"]
        session_volume += bar["volume"]
        vwap.append(
            session_pv / session_volume if session_volume > 0 else None
        )
        indices_by_date.setdefault(bar["date"], []).append(index)

    completed_dates = []
    for session_date, indices in indices_by_date.items():
        if any(parsed_bars[index]["minute"] >= 945 for index in indices):
            completed_dates.append(session_date)
    completed_dates.sort()

    variants = {
        "ZLEMA_ONLY": lambda index: True,
        "ZLEMA_ABOVE_EMA21": lambda index: closes[index] > ema21[index],
        "ZLEMA_ABOVE_VWAP": lambda index: (
            vwap[index] is not None and closes[index] > vwap[index]
        ),
        "ZLEMA_ABOVE_EITHER": lambda index: (
            closes[index] > ema21[index]
            or (vwap[index] is not None and closes[index] > vwap[index])
        ),
        "ZLEMA_ABOVE_BOTH": lambda index: (
            vwap[index] is not None
            and closes[index] > ema21[index]
            and closes[index] > vwap[index]
        ),
    }
    events_by_variant = {name: [] for name in variants}

    for session_date in completed_dates:
        session_indices = indices_by_date[session_date]
        analysis_indices = [
            index for index in session_indices
            if 600 <= parsed_bars[index]["minute"] < 900
        ]
        exit_indices = [
            index for index in session_indices
            if parsed_bars[index]["minute"] <= 945
        ]
        if not analysis_indices or not exit_indices:
            continue
        exit_1545_index = exit_indices[-1]

        for variant_name, extra_condition in variants.items():
            trigger_index = None
            for index in analysis_indices:
                if index < 2:
                    continue
                zlema_confirmed_bullish = (
                    zlema5[index] > zlema5[index - 1]
                    and zlema5[index - 1] > zlema5[index - 2]
                )
                if zlema_confirmed_bullish and extra_condition(index):
                    trigger_index = index
                    break

            if trigger_index is None:
                continue

            entry = closes[trigger_index]
            trigger_dt = parsed_bars[trigger_index]["dt"]

            def forward_return(minutes):
                target = trigger_dt + timedelta(minutes=minutes)
                for candidate in session_indices:
                    if candidate <= trigger_index:
                        continue
                    if parsed_bars[candidate]["dt"] >= target:
                        if candidate > exit_1545_index:
                            return None
                        return (closes[candidate] / entry - 1.0) * 100.0
                return None

            path_indices = [
                index for index in session_indices
                if trigger_index <= index <= exit_1545_index
            ]
            path_high = max(highs[index] for index in path_indices)
            path_low = min(lows[index] for index in path_indices)
            event = {
                "date": session_date.isoformat(),
                "trigger_time_et": trigger_dt.strftime("%H:%M"),
                "entry_price": round(entry, 4),
                "ema21": round(ema21[trigger_index], 4),
                "vwap": _qqq_history_round(vwap[trigger_index]),
                "adx14": _qqq_history_round(adx14[trigger_index]),
                "adx_bucket": _qqq_history_adx_bucket(adx14[trigger_index]),
                "return_15m_pct": forward_return(15),
                "return_30m_pct": forward_return(30),
                "return_60m_pct": forward_return(60),
                "return_1545_pct": (
                    closes[exit_1545_index] / entry - 1.0
                ) * 100.0,
                "mfe_to_1545_pct": (path_high / entry - 1.0) * 100.0,
                "mae_to_1545_pct": (path_low / entry - 1.0) * 100.0,
            }
            events_by_variant[variant_name].append(event)

    summaries = {
        name: _qqq_history_summarize(events, len(completed_dates))
        for name, events in events_by_variant.items()
    }

    eligible_for_preliminary_choice = []
    for name, summary in summaries.items():
        sixty = summary.get("return_60m", {})
        if summary.get("trigger_days", 0) >= 20 and sixty.get("positive_pct", "") != "":
            eligible_for_preliminary_choice.append((
                float(sixty["positive_pct"]),
                float(sixty.get("median_pct", 0) or 0),
                int(summary["trigger_days"]),
                name,
            ))
    eligible_for_preliminary_choice.sort(reverse=True)
    preliminary_choice = (
        eligible_for_preliminary_choice[0][3]
        if eligible_for_preliminary_choice
        else "INSUFFICIENT_SAMPLE"
    )

    recent_examples = {
        name: [
            {
                key: (_qqq_history_round(value) if isinstance(value, float) else value)
                for key, value in event.items()
            }
            for event in events[-5:]
        ]
        for name, events in events_by_variant.items()
    }

    return jsonify({
        "ok": True,
        "read_only": True,
        "order_sent": False,
        "approval_enabled": False,
        "option_data_requested": False,
        "project": "QQQ_STAGE1_HISTORY",
        "underlying": "QQQ",
        "purpose": (
            "Measure the first bullish underlying signal per completed session "
            "before applying any option-contract rules."
        ),
        "requested_calendar_days": requested_days,
        "history_requests_completed": requests_completed,
        "history_request_chunk_days": chunk_days,
        "first_bar_et": parsed_bars[0]["dt"].isoformat(),
        "last_bar_et": parsed_bars[-1]["dt"].isoformat(),
        "regular_session_3_minute_bars": len(parsed_bars),
        "completed_sessions": len(completed_dates),
        "definitions": {
            "timeframe": "3 Minute",
            "entry_window_et": "10:00-15:00",
            "first_trigger_per_variant_per_day": True,
            "zlema_length": 5,
            "zlema_confirmation": "Two consecutive rising closed-bar values",
            "ema_length": 21,
            "vwap": "Session VWAP reset each trading date",
            "adx_length": 14,
            "adx_is_a_study_bucket_not_an_entry_gate": True,
            "outcome_horizons": ["15m", "30m", "60m", "15:45 ET"],
        },
        "preliminary_best_60m_directional_variant": preliminary_choice,
        "variant_results": summaries,
        "recent_trigger_examples": recent_examples,
        "limitations": [
            "Underlying QQQ direction study only; this is not option P/L.",
            "No commissions, spread slippage, or option Greeks are modeled.",
            "The preliminary variant is in-sample and must remain SIM/read-only.",
        ],
        "safety": "READ ONLY - NO OPTION CHAIN AND NO ORDER CAPABILITY",
    }), 200


if __name__ == "__main__":
    port = int(
        os.environ.get(
            "PORT",
            "10000"
        )
    )

    app.run(
        host="0.0.0.0",
        port=port
    )


# ==============================================================
# NVDA COVERED CALL - IV PERCENTILE API DISCOVERY #13
# READ ONLY / NO ORDER SUBMISSION
# ==============================================================
@app.get("/odts-nvda-iv-percentile-test")
def odts_nvda_iv_percentile_test():

    """Inspect live TradeStation v3 payloads for a native IV percentile/rank field."""
    access_token, error = get_valid_access_token()
    if not access_token:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "approval_enabled": False,
            "project": "NVDA_COVERED_CALL_IV_PERCENTILE_DISCOVERY_13",
            "error": error, "next_step": "Open /login",
        }), 401

    underlying = "NVDA"

    def clean_keys(payload):
        return sorted(str(k) for k in payload.keys()) if isinstance(payload, dict) else []

    def percentile_like_fields(payload):
        if not isinstance(payload, dict):
            return {}
        result = {}
        for key, value in payload.items():
            name = str(key).lower().replace("_", "").replace("-", "")
            if ("percentile" in name or "ivrank" in name
                    or "volatilityrank" in name or "ivpercent" in name):
                result[str(key)] = value
        return result

    quote_payload, quote_error, quote_response = {}, None, None
    try:
        quote_url = f"{TS_API_BASE_URL}/marketdata/stream/quotes/{requests.utils.quote(underlying, safe='')}"
        quote_response = requests.get(
            quote_url, headers=ts_headers(access_token),
            stream=True, timeout=(3, 4)
        )
        if quote_response.ok:
            for line in quote_response.iter_lines():
                if not line:
                    continue
                try:
                    item = json.loads(line.decode("utf-8", errors="replace").strip())
                except ValueError:
                    continue
                if item.get("StreamStatus") or item.get("Error"):
                    continue
                quote_payload = item
                break
        else:
            quote_error = f"HTTP {quote_response.status_code}: {quote_response.text[:500]}"
    except requests.RequestException as exc:
        quote_error = str(exc)
    finally:
        if quote_response is not None:
            try:
                quote_response.close()
            except Exception:
                pass

    chain_payload, chain_error, chain_response = {}, None, None
    try:
        chain_url = f"{TS_API_BASE_URL}/marketdata/stream/options/chains/{underlying}"
        chain_response = requests.get(
            chain_url, headers=ts_headers(access_token),
            params={
                "strikeProximity": 5, "spreadType": "Single",
                "enableGreeks": "true", "optionType": "Call",
            },
            stream=True, timeout=(3, 4)
        )
        if chain_response.ok:
            for line in chain_response.iter_lines():
                if not line:
                    continue
                try:
                    item = json.loads(line.decode("utf-8", errors="replace").strip())
                except ValueError:
                    continue
                if item.get("StreamStatus") or item.get("Error"):
                    continue
                chain_payload = item
                break
        else:
            chain_error = f"HTTP {chain_response.status_code}: {chain_response.text[:500]}"
    except requests.RequestException as exc:
        chain_error = str(exc)
    finally:
        if chain_response is not None:
            try:
                chain_response.close()
            except Exception:
                pass

    quote_fields = percentile_like_fields(quote_payload)
    chain_fields = percentile_like_fields(chain_payload)
    native_found = bool(quote_fields or chain_fields)

    return jsonify({
        "ok": True, "read_only": True, "order_sent": False,
        "approval_enabled": False,
        "project": "NVDA_COVERED_CALL_IV_PERCENTILE_DISCOVERY_13",
        "stock": underlying,
        "native_iv_percentile_field_found": native_found,
        "quote_percentile_like_fields": quote_fields,
        "option_chain_percentile_like_fields": chain_fields,
        "quote_payload_keys": clean_keys(quote_payload),
        "option_chain_payload_keys": clean_keys(chain_payload),
        "quote_error": quote_error or "",
        "option_chain_error": chain_error or "",
        "contract_implied_volatility": chain_payload.get("ImpliedVolatility", "") if isinstance(chain_payload, dict) else "",
        "interpretation": (
            "Native IV percentile/rank field found. Validate its scale before using it."
            if native_found else
            "No native IV percentile/rank field found in the sampled TradeStation v3 quote or option-chain payload. Do not substitute contract ImpliedVolatility for IV Percentile."
        ),
        "safety": "READ ONLY diagnostic. No covered-call, QQQ, SOXL, or other order function is called.",
    }), 200


# ==============================================================
# QQQ EXCEL WAR ROOM -> RENDER -> TRADESTATION CENTRAL BRIDGE V2
# SIM/LIVE, ACCOUNT AND QUANTITY ARE CENTRAL CONTROLS.
# LIVE SUBMISSION IS HARD-GATED OFF BY DEFAULT.
# ==============================================================

QQQ_EXCEL_BRIDGE_TOKEN = os.getenv(
    "QQQ_EXCEL_BRIDGE_TOKEN", ""
).strip()
QQQ_EXCEL_EXECUTION_TOKEN = os.getenv(
    "QQQ_EXCEL_EXECUTION_TOKEN", ""
).strip()
QQQ_EXCEL_SIM_EXECUTION_ENABLED = os.getenv(
    "QQQ_EXCEL_SIM_EXECUTION_ENABLED", "NO"
).strip().upper()
QQQ_EXCEL_LIVE_EXECUTION_ENABLED = os.getenv(
    "QQQ_EXCEL_LIVE_EXECUTION_ENABLED", "NO"
).strip().upper()
QQQ_EXCEL_LIVE_EXECUTION_TOKEN = os.getenv(
    "QQQ_EXCEL_LIVE_EXECUTION_TOKEN", ""
).strip()
QQQ_EXCEL_MAX_QUANTITY = 4
QQQ_EXCEL_ABSOLUTE_MAX_TOTAL_LOSS = float(os.getenv(
    "QQQ_EXCEL_ABSOLUTE_MAX_TOTAL_LOSS", "340"
))

QQQ_EXCEL_PREVIEW_TTL_SECONDS = 120
QQQ_EXCEL_MAX_QUOTE_AGE_SECONDS = 60
QQQ_EXCEL_MAX_LOSS_DOLLARS = 85.0
QQQ_EXCEL_MIN_REWARD_RISK = 1.35

qqq_excel_preview_lock = threading.Lock()
qqq_excel_previews = {}
qqq_excel_monitors = {}


def _qqq_excel_encode_monitor(monitor):
    payload = json.dumps(monitor, separators=(",", ":"), sort_keys=True).encode("utf-8")
    encoded = base64.urlsafe_b64encode(payload).decode("ascii").rstrip("=")
    signature = hmac.new(
        QQQ_EXCEL_BRIDGE_TOKEN.encode("utf-8"),
        encoded.encode("ascii"),
        hashlib.sha256,
    ).hexdigest()
    return f"{encoded}.{signature}"


def _qqq_excel_decode_monitor(monitor_id):
    try:
        encoded, signature = str(monitor_id or "").rsplit(".", 1)
        expected = hmac.new(
            QQQ_EXCEL_BRIDGE_TOKEN.encode("utf-8"),
            encoded.encode("ascii"),
            hashlib.sha256,
        ).hexdigest()
        if not hmac.compare_digest(signature, expected):
            return None
        padded = encoded + "=" * (-len(encoded) % 4)
        monitor = json.loads(base64.urlsafe_b64decode(padded.encode("ascii")))
        if not isinstance(monitor, dict):
            return None
        return monitor
    except (ValueError, TypeError, json.JSONDecodeError):
        return None


def _qqq_excel_number(value, field_name):
    try:
        number = float(value)
    except (TypeError, ValueError):
        raise ValueError(f"{field_name} must be numeric.")
    if number <= 0:
        raise ValueError(f"{field_name} must be greater than zero.")
    return number


def _qqq_excel_authorized():
    supplied = str(request.headers.get("X-QQQ-Bridge-Token") or "")
    return bool(
        QQQ_EXCEL_BRIDGE_TOKEN
        and supplied
        and secrets.compare_digest(supplied, QQQ_EXCEL_BRIDGE_TOKEN)
    )


def _qqq_excel_execution_authorized():
    supplied = str(request.headers.get("X-QQQ-Execution-Token") or "")
    return bool(
        QQQ_EXCEL_EXECUTION_TOKEN
        and supplied
        and secrets.compare_digest(supplied, QQQ_EXCEL_EXECUTION_TOKEN)
    )


def _qqq_excel_live_execution_authorized():
    supplied = str(request.headers.get("X-QQQ-Live-Execution-Token") or "")
    return bool(
        QQQ_EXCEL_LIVE_EXECUTION_TOKEN
        and supplied
        and secrets.compare_digest(supplied, QQQ_EXCEL_LIVE_EXECUTION_TOKEN)
    )


def _qqq_excel_environment_settings(environment):
    environment = str(environment or "").strip().upper()
    if environment == "SIM":
        return {
            "environment": "SIM",
            "api_base": "https://sim-api.tradestation.com/v3",
            "configured_account": TS_SIM_ACCOUNT_ID,
            "execution_enabled": QQQ_EXCEL_SIM_EXECUTION_ENABLED == "YES",
        }
    if environment == "LIVE":
        return {
            "environment": "LIVE",
            "api_base": TS_LIVE_API_BASE_URL,
            "configured_account": TS_LIVE_ACCOUNT_ID,
            "execution_enabled": QQQ_EXCEL_LIVE_EXECUTION_ENABLED == "YES",
        }
    raise ValueError("environment must be SIM or LIVE.")


def _qqq_excel_parse_et_timestamp(value):
    raw = str(value or "").strip()
    if not raw:
        raise ValueError("feed_timestamp_et is required.")
    parsed = None
    for candidate in (raw, raw.replace("Z", "+00:00")):
        try:
            parsed = datetime.fromisoformat(candidate)
            break
        except ValueError:
            pass
    if parsed is None:
        for fmt in ("%Y-%m-%d %H:%M:%S", "%m/%d/%Y %H:%M:%S"):
            try:
                parsed = datetime.strptime(raw, fmt)
                break
            except ValueError:
                pass
    if parsed is None:
        raise ValueError("feed_timestamp_et must be a valid date and time.")
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=ET)
    else:
        parsed = parsed.astimezone(ET)
    return parsed


def _qqq_excel_validate_request(payload):
    if not isinstance(payload, dict):
        raise ValueError("Request body must be one JSON object.")

    if str(payload.get("project") or "").strip().upper() != "QQQ_VERTICAL_V1":
        raise ValueError("project must be QQQ_VERTICAL_V1.")
    environment = str(payload.get("environment") or "").strip().upper()
    environment_settings = _qqq_excel_environment_settings(environment)
    configured_account = str(environment_settings["configured_account"] or "").strip()
    requested_account = str(payload.get("account_id") or "").strip()
    if not configured_account:
        raise ValueError(f"The configured {environment} account is missing in Render.")
    if not requested_account:
        raise ValueError("account_id is required.")
    if requested_account.upper() != configured_account.upper():
        raise ValueError(
            f"Blocked: account_id does not match the configured {environment} account."
        )
    live_confirmation = str(payload.get("live_confirmation") or "").strip().upper()
    if environment == "LIVE" and live_confirmation != "LIVE APPROVE":
        raise ValueError("Blocked: LIVE confirmation must be LIVE APPROVE.")
    if str(payload.get("underlying") or "").strip().upper() != "QQQ":
        raise ValueError("underlying must be QQQ.")

    user_approval = str(payload.get("user_approval") or "").strip().upper()
    proposal_decision = str(payload.get("proposal_decision") or "").strip().upper()
    quote_freshness = str(payload.get("quote_freshness") or "").strip().upper()
    trend_condition = str(payload.get("trend_condition") or "").strip().upper()
    spread_structure = str(payload.get("spread_structure") or "").strip().upper()
    max_loss_rule = str(payload.get("max_loss_rule") or "").strip().upper()
    min_reward_risk_rule = str(payload.get("min_reward_risk_rule") or "").strip().upper()
    trend = str(payload.get("trend") or "").strip().upper()
    spread_type = str(payload.get("spread_type") or "").strip().upper()

    required_gate_values = {
        "user_approval": (user_approval, "APPROVE"),
        "proposal_decision": (proposal_decision, "REVIEW ONLY"),
        "quote_freshness": (quote_freshness, "FRESH"),
        "trend_condition": (trend_condition, "YES"),
        "spread_structure": (spread_structure, "YES"),
        "max_loss_rule": (max_loss_rule, "YES"),
        "min_reward_risk_rule": (min_reward_risk_rule, "YES"),
    }
    for field_name, (actual, required) in required_gate_values.items():
        if actual != required:
            raise ValueError(
                f"Blocked: {field_name} must be {required}; received {actual or 'blank'}."
            )

    if spread_type not in {"CALL DEBIT", "PUT DEBIT"}:
        raise ValueError("spread_type must be CALL DEBIT or PUT DEBIT.")
    if trend not in {"BULLISH", "BEARISH"}:
        raise ValueError("trend must be BULLISH or BEARISH.")
    if (trend == "BULLISH" and spread_type != "CALL DEBIT") or (
        trend == "BEARISH" and spread_type != "PUT DEBIT"
    ):
        raise ValueError("Blocked: spread_type does not match the current trend.")

    expiration_text = str(payload.get("expiration") or "").strip()
    try:
        expiration = datetime.strptime(expiration_text, "%Y-%m-%d").date()
    except ValueError:
        raise ValueError("expiration must use YYYY-MM-DD.")
    calendar_dte = (expiration - now_et().date()).days
    if calendar_dte < 1 or calendar_dte > 7:
        raise ValueError("Blocked: expiration must be 1 through 7 calendar days away.")

    quantity = _qqq_excel_number(payload.get("quantity"), "quantity")
    if not quantity.is_integer() or int(quantity) > QQQ_EXCEL_MAX_QUANTITY:
        raise ValueError(
            f"Blocked: quantity must be a whole number from 1 through {QQQ_EXCEL_MAX_QUANTITY}."
        )
    quantity = int(quantity)

    buy_strike = round(_qqq_excel_number(payload.get("buy_strike"), "buy_strike"), 4)
    sell_strike = round(_qqq_excel_number(payload.get("sell_strike"), "sell_strike"), 4)
    workbook_debit = round(_qqq_excel_number(payload.get("entry_debit"), "entry_debit"), 4)
    workbook_max_loss = round(_qqq_excel_number(payload.get("max_loss"), "max_loss"), 2)
    workbook_reward_risk = round(
        _qqq_excel_number(payload.get("reward_risk"), "reward_risk"), 4
    )

    if spread_type == "CALL DEBIT" and not buy_strike < sell_strike:
        raise ValueError("Blocked: CALL DEBIT buy strike must be below sell strike.")
    if spread_type == "PUT DEBIT" and not buy_strike > sell_strike:
        raise ValueError("Blocked: PUT DEBIT buy strike must be above sell strike.")
    approved_total_loss = round(
        _qqq_excel_number(payload.get("approved_total_loss"), "approved_total_loss"), 2
    )
    expected_total_loss = round(workbook_max_loss * quantity, 2)
    if workbook_max_loss > QQQ_EXCEL_MAX_LOSS_DOLLARS:
        raise ValueError("Blocked: workbook maximum loss per spread exceeds $85.")
    if expected_total_loss > approved_total_loss:
        raise ValueError(
            f"Blocked: expected total loss ${expected_total_loss:.2f} exceeds the "
            f"approved total loss ${approved_total_loss:.2f}."
        )
    if approved_total_loss > QQQ_EXCEL_ABSOLUTE_MAX_TOTAL_LOSS:
        raise ValueError(
            "Blocked: approved total loss exceeds the Render absolute safety limit."
        )
    if workbook_reward_risk < QQQ_EXCEL_MIN_REWARD_RISK:
        raise ValueError("Blocked: workbook reward/risk is below 1.35.")

    feed_timestamp = _qqq_excel_parse_et_timestamp(payload.get("feed_timestamp_et"))
    quote_age_seconds = (now_et() - feed_timestamp).total_seconds()
    if quote_age_seconds < -5 or quote_age_seconds > QQQ_EXCEL_MAX_QUOTE_AGE_SECONDS:
        raise ValueError(
            f"Blocked: TradeStation feed age is {quote_age_seconds:.1f} seconds; "
            "maximum is 60 seconds."
        )

    return {
        "project": "QQQ_VERTICAL_V1",
        "environment": environment,
        "api_base": environment_settings["api_base"],
        "account_id": configured_account,
        "live_confirmation": live_confirmation,
        "underlying": "QQQ",
        "user_approval": user_approval,
        "proposal_decision": proposal_decision,
        "quote_freshness": quote_freshness,
        "trend": trend,
        "spread_type": spread_type,
        "expiration": expiration,
        "calendar_dte": calendar_dte,
        "buy_strike": buy_strike,
        "sell_strike": sell_strike,
        "quantity": quantity,
        "workbook_debit": workbook_debit,
        "workbook_max_loss": workbook_max_loss,
        "expected_total_loss": expected_total_loss,
        "approved_total_loss": approved_total_loss,
        "workbook_reward_risk": workbook_reward_risk,
        "feed_timestamp_et": feed_timestamp,
        "quote_age_seconds": round(quote_age_seconds, 3),
    }


def _qqq_excel_resolve_vertical(access_token, validated):
    option_type = "Call" if validated["spread_type"] == "CALL DEBIT" else "Put"
    chain_url = f"{validated['api_base']}/marketdata/stream/options/chains/QQQ"
    params = {
        "expiration": validated["expiration"].strftime("%m-%d-%Y"),
        "strikeProximity": 40,
        "spreadType": "Single",
        "enableGreeks": "true",
        "optionType": option_type,
    }
    wanted = {
        round(validated["buy_strike"], 4): "buy",
        round(validated["sell_strike"], 4): "sell",
    }
    found = {}
    response = None
    message_count = 0
    try:
        response = requests.get(
            chain_url,
            headers=ts_headers(access_token),
            params=params,
            stream=True,
            timeout=(5, 8),
        )
        if not response.ok:
            return False, {
                "error": "TradeStation option-chain request failed.",
                "status_code": response.status_code,
                "response": response.text[:1000],
            }
        for line in response.iter_lines():
            if not line:
                continue
            try:
                item = json.loads(line.decode("utf-8", errors="replace").strip())
            except ValueError:
                continue
            if item.get("StreamStatus") in {"EndSnapshot", "GoAway"}:
                break
            message_count += 1
            legs = item.get("Legs") or []
            leg = legs[0] if legs and isinstance(legs[0], dict) else {}
            try:
                strike = round(float(leg.get("StrikePrice")), 4)
                bid = float(item.get("Bid"))
                ask = float(item.get("Ask"))
            except (TypeError, ValueError):
                continue
            if strike not in wanted or bid <= 0 or ask <= 0 or ask < bid:
                continue
            symbol = str(leg.get("Symbol") or item.get("Symbol") or "").strip().upper()
            if not symbol.startswith("QQQ"):
                continue
            found[wanted[strike]] = {
                "symbol": symbol,
                "strike": strike,
                "bid": round(bid, 4),
                "ask": round(ask, 4),
                "delta": item.get("Delta"),
                "open_interest": item.get("DailyOpenInterest"),
            }
            if len(found) == 2:
                break
            if message_count >= 250:
                break
    except requests.RequestException as exc:
        return False, {"error": f"TradeStation option-chain request failed: {exc}"}
    finally:
        if response is not None:
            try:
                response.close()
            except Exception:
                pass

    if "buy" not in found or "sell" not in found:
        return False, {
            "error": "The exact two QQQ option legs were not found in the current chain.",
            "buy_strike": validated["buy_strike"],
            "sell_strike": validated["sell_strike"],
            "expiration": validated["expiration"].isoformat(),
            "messages_read": message_count,
        }

    current_debit = round(found["buy"]["ask"] - found["sell"]["bid"], 2)
    if current_debit <= 0:
        return False, {"error": "Current conservative net debit is not positive."}
    current_max_loss = round(current_debit * 100.0, 2)
    current_total_max_loss = round(current_max_loss * validated["quantity"], 2)
    if current_max_loss > QQQ_EXCEL_MAX_LOSS_DOLLARS:
        return False, {
            "error": "Current repriced maximum loss per spread exceeds $85.",
            "current_debit": current_debit,
            "current_max_loss": current_max_loss,
        }
    if current_total_max_loss > validated["approved_total_loss"]:
        return False, {
            "error": "Current repriced total maximum loss exceeds the approved total loss.",
            "current_debit": current_debit,
            "current_max_loss_per_spread": current_max_loss,
            "current_total_max_loss": current_total_max_loss,
            "approved_total_loss": validated["approved_total_loss"],
        }
    max_allowed_debit = round(validated["workbook_debit"] * 1.05, 2)
    if current_debit > max_allowed_debit:
        return False, {
            "error": "Current net debit is more than 5% above the approved workbook debit.",
            "approved_debit": validated["workbook_debit"],
            "current_debit": current_debit,
            "max_allowed_debit": max_allowed_debit,
        }

    order = {
        "AccountID": validated["account_id"],
        "OrderType": "Limit",
        "LimitPrice": f"{current_debit:.2f}",
        "TimeInForce": {"Duration": "DAY"},
        "Route": "Intelligent",
        "Legs": [
            {
                "Symbol": found["buy"]["symbol"],
                "Quantity": str(validated["quantity"]),
                "TradeAction": "BUYTOOPEN",
            },
            {
                "Symbol": found["sell"]["symbol"],
                "Quantity": str(validated["quantity"]),
                "TradeAction": "SELLTOOPEN",
            },
        ],
    }
    return True, {
        "buy_leg": found["buy"],
        "sell_leg": found["sell"],
        "current_debit": current_debit,
        "current_max_loss": current_max_loss,
        "current_total_max_loss": current_total_max_loss,
        "order": order,
    }


def _qqq_excel_public_validated(validated):
    public = dict(validated)
    public.pop("api_base", None)
    public["expiration"] = validated["expiration"].isoformat()
    public["feed_timestamp_et"] = validated["feed_timestamp_et"].isoformat()
    return public


@app.get("/qqq-excel-bridge-status")
def qqq_excel_bridge_status():
    return jsonify({
        "ok": True,
        "project": "QQQ_VERTICAL_V1",
        "phase": "6_CENTRAL_SIM_LIVE_CONTROL",
        "supported_environments": ["SIM", "LIVE"],
        "maximum_quantity": QQQ_EXCEL_MAX_QUANTITY,
        "absolute_maximum_total_loss": QQQ_EXCEL_ABSOLUTE_MAX_TOTAL_LOSS,
        "bridge_token_configured": bool(QQQ_EXCEL_BRIDGE_TOKEN),
        "sim_account_configured": bool(TS_SIM_ACCOUNT_ID),
        "live_account_configured": bool(TS_LIVE_ACCOUNT_ID),
        "authenticated": bool(token_store.get("access_token")),
        "preview_endpoint": "/qqq-excel-preview",
        "submit_endpoint": "/qqq-excel-submit",
        "health_endpoint": "/qqq-excel-health",
        "sim_execution_enabled": QQQ_EXCEL_SIM_EXECUTION_ENABLED == "YES",
        "live_execution_enabled": QQQ_EXCEL_LIVE_EXECUTION_ENABLED == "YES",
        "master_trading_enabled": TRADING_ENABLED == "YES",
        "read_only": not (
            QQQ_EXCEL_SIM_EXECUTION_ENABLED == "YES"
            or QQQ_EXCEL_LIVE_EXECUTION_ENABLED == "YES"
        ),
        "order_sent": False,
        "safety": (
            "Preview uses the selected environment's TradeStation orderconfirm endpoint. "
            "SIM and LIVE submissions have independent server gates. LIVE is disabled by default."
        ),
    }), 200


@app.post("/qqq-excel-sim-preview")
@app.post("/qqq-excel-preview")
def qqq_excel_sim_preview():
    if not _qqq_excel_authorized():
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "result": "BRIDGE_AUTHENTICATION_FAILED",
        }), 401
    if not request.is_json:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "error": "Content-Type must be application/json.",
        }), 415
    if not odts_sim_session_now():
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "result": "BLOCKED_OUTSIDE_MARKET_HOURS",
            "error": "Preview requires the 09:30-16:00 ET regular session.",
        }), 403

    try:
        validated = _qqq_excel_validate_request(request.get_json(silent=False))
    except (ValueError, TypeError) as exc:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "result": "WORKBOOK_GATES_BLOCKED",
            "error": str(exc),
        }), 400

    access_token, error = get_valid_access_token()
    if not access_token:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "error": error, "next_step": "Open /login first.",
        }), 401

    resolved_ok, resolved = _qqq_excel_resolve_vertical(access_token, validated)
    if not resolved_ok:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "result": "CURRENT_OPTION_REVALIDATION_BLOCKED",
            "detail": resolved,
        }), 409

    try:
        confirmation_response = requests.post(
            f"{validated['api_base']}/orderexecution/orderconfirm",
            headers=ts_headers(access_token),
            json=resolved["order"],
            timeout=20,
        )
    except requests.RequestException as exc:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "error": (
                f"TradeStation {validated['environment']} confirmation request failed: {exc}"
            ),
        }), 502

    try:
        ts_body = confirmation_response.json()
    except ValueError:
        ts_body = {"raw_response": confirmation_response.text[:2000]}
    if not confirmation_response.ok:
        return jsonify({
            "ok": False,
            "read_only": True,
            "order_sent": False,
            "result": "TRADESTATION_CONFIRMATION_REJECTED",
            "trade_station_status_code": confirmation_response.status_code,
            "trade_station_confirmation": ts_body,
        }), 502

    preview_id = secrets.token_urlsafe(24)
    now_ts = time.time()
    with qqq_excel_preview_lock:
        qqq_excel_previews[preview_id] = {
            "created_at": now_ts,
            "expires_at": now_ts + QQQ_EXCEL_PREVIEW_TTL_SECONDS,
            "used": False,
            "validated": validated,
            "resolved": resolved,
        }
        stale = [
            key for key, value in qqq_excel_previews.items()
            if value.get("expires_at", 0) < now_ts - 300
        ]
        for key in stale:
            qqq_excel_previews.pop(key, None)

    return jsonify({
        "ok": True,
        "project": "QQQ_VERTICAL_V1",
        "environment": validated["environment"],
        "result": "DRY_RUN_ACCEPTED",
        "read_only": True,
        "order_sent": False,
        "preview_id": preview_id,
        "preview_expires_in_seconds": QQQ_EXCEL_PREVIEW_TTL_SECONDS,
        "validated_input": _qqq_excel_public_validated(validated),
        "current_option_snapshot": {
            key: value for key, value in resolved.items() if key != "order"
        },
        "trade_station_status_code": confirmation_response.status_code,
        "trade_station_confirmation": ts_body,
        "execution_enabled": _qqq_excel_environment_settings(
            validated["environment"]
        )["execution_enabled"],
        "safety": (
            f"TRADESTATION {validated['environment']} CONFIRMATION ONLY. "
            "/orderexecution/orders was not called."
        ),
    }), 200


@app.post("/qqq-excel-sim-submit")
@app.post("/qqq-excel-submit")
def qqq_excel_sim_submit():
    if not _qqq_excel_authorized() or not _qqq_excel_execution_authorized():
        return jsonify({
            "ok": False, "order_sent": False,
            "result": "EXECUTION_AUTHENTICATION_FAILED",
        }), 401
    if TRADING_ENABLED != "YES":
        return jsonify({
            "ok": False, "order_sent": False,
            "result": "MASTER_TRADING_DISABLED",
            "error": "TRADING_ENABLED is not YES.",
        }), 403
    if not odts_sim_session_now():
        return jsonify({
            "ok": False, "order_sent": False,
            "result": "SESSION_GATE_BLOCKED",
        }), 403
    body = request.get_json(silent=True) or {}
    preview_id = str(body.get("preview_id") or "").strip()
    with qqq_excel_preview_lock:
        preview = qqq_excel_previews.get(preview_id)
        if not preview:
            return jsonify({
                "ok": False, "order_sent": False,
                "result": "PREVIEW_NOT_FOUND",
            }), 404
        if preview.get("used"):
            return jsonify({
                "ok": False, "order_sent": False,
                "result": "PREVIEW_ALREADY_USED",
            }), 409
        if time.time() > float(preview.get("expires_at", 0)):
            preview["used"] = True
            return jsonify({
                "ok": False, "order_sent": False,
                "result": "PREVIEW_EXPIRED",
            }), 409
        validated = preview["validated"]
        environment = validated["environment"]
        settings = _qqq_excel_environment_settings(environment)
        if not settings["execution_enabled"]:
            return jsonify({
                "ok": False,
                "environment": environment,
                "order_sent": False,
                "result": "EXECUTION_DISABLED",
                "error": f"{environment} execution is disabled in Render.",
            }), 403
        if environment == "LIVE" and not _qqq_excel_live_execution_authorized():
            return jsonify({
                "ok": False,
                "environment": "LIVE",
                "order_sent": False,
                "result": "LIVE_EXECUTION_AUTHENTICATION_FAILED",
            }), 401
        preview["used"] = True
        order = dict(preview["resolved"]["order"])

    access_token, error = get_valid_access_token()
    if not access_token:
        return jsonify({
            "ok": False, "order_sent": False, "error": error,
            "next_step": "Open /login first.",
        }), 401
    try:
        response = requests.post(
            f"{settings['api_base']}/orderexecution/orders",
            headers=ts_headers(access_token),
            json=order,
            timeout=20,
        )
    except requests.RequestException as exc:
        return jsonify({
            "ok": False, "order_sent": False,
            "error": f"TradeStation {environment} spread submission failed: {exc}",
        }), 502
    try:
        ts_body = response.json()
    except ValueError:
        ts_body = {"raw_response": response.text[:2000]}
    monitor_id = ""
    if response.ok:
        monitor_record = {
            "created_at": time.time(),
            "environment": environment,
            "api_base": settings["api_base"],
            "account_id": validated["account_id"],
            "quantity": validated["quantity"],
            "buy_leg": preview["resolved"]["buy_leg"],
            "sell_leg": preview["resolved"]["sell_leg"],
            "entry_debit": preview["resolved"]["current_debit"],
            "entry_total_max_loss": preview["resolved"]["current_total_max_loss"],
        }
        monitor_id = _qqq_excel_encode_monitor(monitor_record)
        with qqq_excel_preview_lock:
            qqq_excel_monitors[monitor_id] = monitor_record
    return jsonify({
        "ok": response.ok,
        "project": "QQQ_VERTICAL_V1",
        "environment": environment,
        "result": (
            f"{environment}_SPREAD_ORDER_SUBMITTED"
            if response.ok else f"{environment}_ORDER_REJECTED"
        ),
        "order_sent": bool(response.ok),
        "monitor_id": monitor_id,
        "trade_station_status_code": response.status_code,
        "trade_station_response": ts_body,
    }), 200 if response.ok else 502


def _qqq_excel_position_view(position):
    return {
        "symbol": position.get("Symbol"),
        "quantity": position.get("Quantity"),
        "average_price": position.get("AveragePrice"),
        "last": position.get("Last"),
        "market_value": position.get("MarketValue"),
        "unrealized_profit_loss": position.get("UnrealizedProfitLoss"),
        "unrealized_profit_loss_percent": position.get("UnrealizedProfitLossPercent"),
        "timestamp": position.get("Timestamp"),
    }


@app.post("/qqq-excel-health")
def qqq_excel_health():
    if not _qqq_excel_authorized():
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "result": "BRIDGE_AUTHENTICATION_FAILED",
        }), 401
    body = request.get_json(silent=True) or {}
    monitor_id = str(body.get("monitor_id") or "").strip()
    with qqq_excel_preview_lock:
        monitor = qqq_excel_monitors.get(monitor_id)
        if monitor:
            monitor = dict(monitor)
    if not monitor:
        monitor = _qqq_excel_decode_monitor(monitor_id)
    if not monitor:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "result": "MONITOR_NOT_FOUND",
            "error": "Use the monitor_id returned by a successful spread submission.",
        }), 404

    access_token, error = get_valid_access_token()
    if not access_token:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "error": error, "next_step": "Open /login first.",
        }), 401
    url = (
        f"{monitor['api_base']}/brokerage/accounts/"
        f"{monitor['account_id']}/positions"
    )
    try:
        response = requests.get(url, headers=ts_headers(access_token), timeout=20)
    except requests.RequestException as exc:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "error": f"TradeStation position-health request failed: {exc}",
        }), 502
    try:
        ts_body = response.json()
    except ValueError:
        ts_body = {"raw_response": response.text[:2000]}
    if not response.ok:
        return jsonify({
            "ok": False, "read_only": True, "order_sent": False,
            "result": "TRADESTATION_POSITION_QUERY_FAILED",
            "trade_station_status_code": response.status_code,
            "trade_station_response": ts_body,
        }), 502

    positions = ts_body.get("Positions", []) if isinstance(ts_body, dict) else []
    if not isinstance(positions, list):
        positions = []
    symbols = {
        str(monitor["buy_leg"].get("symbol") or "").upper(),
        str(monitor["sell_leg"].get("symbol") or "").upper(),
    }
    matched = [
        item for item in positions
        if str(item.get("Symbol") or "").strip().upper() in symbols
    ]
    quantities = {}
    total_unrealized = 0.0
    for item in matched:
        symbol = str(item.get("Symbol") or "").strip().upper()
        try:
            quantities[symbol] = float(item.get("Quantity") or 0)
        except (TypeError, ValueError):
            quantities[symbol] = 0.0
        try:
            total_unrealized += float(item.get("UnrealizedProfitLoss") or 0)
        except (TypeError, ValueError):
            pass
    buy_symbol = str(monitor["buy_leg"].get("symbol") or "").upper()
    sell_symbol = str(monitor["sell_leg"].get("symbol") or "").upper()
    expected = float(monitor["quantity"])
    buy_qty = quantities.get(buy_symbol, 0.0)
    sell_qty = quantities.get(sell_symbol, 0.0)
    if buy_qty == 0 and sell_qty == 0:
        health_status = "FLAT_OR_NOT_YET_FILLED"
    elif abs(buy_qty) == expected and abs(sell_qty) == expected:
        health_status = "BOTH_LEGS_PRESENT"
    else:
        health_status = "ATTENTION_LEG_QUANTITY_MISMATCH"

    return jsonify({
        "ok": True,
        "project": "QQQ_VERTICAL_V1",
        "environment": monitor["environment"],
        "read_only": True,
        "order_sent": False,
        "monitor_id": monitor_id,
        "health_status": health_status,
        "expected_quantity_each_leg": monitor["quantity"],
        "buy_symbol": buy_symbol,
        "buy_position_quantity": buy_qty,
        "sell_symbol": sell_symbol,
        "sell_position_quantity": sell_qty,
        "estimated_total_unrealized_profit_loss": round(total_unrealized, 2),
        "entry_debit": monitor["entry_debit"],
        "entry_total_max_loss": monitor["entry_total_max_loss"],
        "positions": [_qqq_excel_position_view(item) for item in matched],
        "safety": "READ ONLY. No order, replace, cancel, or corrective action was called.",
    }), 200

