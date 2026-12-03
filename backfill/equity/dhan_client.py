"""Dhan 1-minute candles of NSE equity (POST /v2/charts/intraday, segment NSE_EQ), shaped like KiteConnect's
historical_data so backfill.fetch.fetch_chunk retries, slows down or stops exactly as it does for Kite.

Equity code never imports the F&O client (backfill/dhan_api.py, tests/test_equity_imports.py): the few lines needed
(endpoint, token rule, candle arrays, error map) are copied here. The access token is read from the secrets file of
the repo (config.load_env) or, with env_dir, of another folder (a git worktree has none); it is never printed, logged
or put in a message. docs/dev/dhan_equity.md."""
import os
from datetime import datetime, time as dtime
from zoneinfo import ZoneInfo

import requests
from kiteconnect import exceptions as kex

import config

API_URL = "https://api.dhan.co/v2"
INTRADAY_URL = f"{API_URL}/charts/intraday"
TIMEOUT = 30
IST = ZoneInfo("Asia/Kolkata")
SPEED = 4.0                     # requests per second (Dhan Data APIs allow 5)
MAX_SPEED = 5.0
SEGMENT, INSTRUMENT = "NSE_EQ", "EQUITY"
DAY_FROM, DAY_TO = dtime(9, 0), dtime(16, 0)   # the sample's window: covers 09:15-15:29 and any pre-open / late bar
NO_DATA = ("DH-907",)
STOP_CODES = ("DH-901", "806", "807")           # token invalid / expired, not subscribed: stop the run
PERMISSION_CODES = ("DH-902",)                  # no Data API subscription: stop the run
RATE_CODES = ("DH-904", "805")                  # too many requests: slow down and retry
SERVER_CODES = ("DH-908", "DH-909", "DH-910")   # Dhan's server / network: retry
ENV_FILE = ".env"


def parse_env(path):
    """key=value lines of a secrets file (the same rules as config.load_env); {} when the file is missing."""
    env = {}
    if os.path.exists(path):
        with open(path, encoding="utf-8") as f:
            for line in f:
                line = line.strip()
                if line and not line.startswith("#") and "=" in line:
                    key, value = line.split("=", 1)
                    env[key.strip()] = value.strip().strip('"').strip("'")
    return env


def read_env(env_dir=None):
    """The repo's settings (config.load_env), or those of the secrets file in env_dir (absolute folder)."""
    if env_dir is None:
        return config.load_env()
    return parse_env(os.path.join(env_dir, ENV_FILE))


def token_connected(env, now=None):
    """True when DHAN_ACCESS_TOKEN is set and its DHAN_TOKEN_EXPIRY (IST, no offset) is in the future (or unknown)."""
    expiry = env.get("DHAN_TOKEN_EXPIRY", "")
    connected = bool(env.get("DHAN_ACCESS_TOKEN"))
    if connected and expiry:
        try:
            now = now or datetime.now(IST)
            connected = datetime.fromisoformat(expiry).replace(tzinfo=None) > now.replace(tzinfo=None)
        except ValueError:
            pass
    return connected


def token_ok(env, now=None):
    """(token, "") for a saved token that has not expired, else ("", why). The why never holds the token."""
    if not env.get("DHAN_ACCESS_TOKEN"):
        return "", "DHAN_ACCESS_TOKEN is missing. Connect Dhan on the Dhan tab of the sign-in page."
    if not token_connected(env, now):
        return "", (f"The Dhan access token expired ({env.get('DHAN_TOKEN_EXPIRY', '').replace('T', ' ')} IST). "
                    "Paste a new one on the Dhan tab of the sign-in page.")
    return env["DHAN_ACCESS_TOKEN"], ""


def error_text(data):
    if isinstance(data, dict):
        msg = data.get("errorMessage") or data.get("message") or data.get("remarks") or ""
        return msg if isinstance(msg, str) else str(msg)
    return ""


def error_code(data):
    if not isinstance(data, dict):
        return ""
    for src in (data, data.get("remarks") if isinstance(data.get("remarks"), dict) else {}):
        for k in ("errorCode", "error_code", "code"):
            v = src.get(k)
            if v not in (None, ""):
                return str(v)
    return ""


def candles_from(data):
    """Dhan's column arrays as Kite-style candle dicts; the epoch seconds become IST datetimes (the bar's start)."""
    if not isinstance(data, dict) or not data.get("timestamp"):
        return []
    return [{"date": datetime.fromtimestamp(float(ts), IST),
             **{k: data[k][n] for k in ("open", "high", "low", "close", "volume")}}
            for n, ts in enumerate(data["timestamp"])]


def raise_for(status, data):
    """Map a failed Dhan answer to the kiteconnect exception fetch_chunk expects (token never in the text)."""
    code = error_code(data)
    msg = error_text(data) or f"HTTP {status}"
    text = f"Dhan {code + ': ' if code else ''}{msg}"[:300]
    if status == 401 or code in STOP_CODES:
        raise kex.TokenException(f"{text}. Paste a new Dhan access token.", code=403)
    if code in PERMISSION_CODES:
        raise kex.PermissionException(f"{text}. Is the Dhan Data API subscription active?", code=403)
    if status == 429 or code in RATE_CODES:
        raise kex.KiteException(text, code=429)
    if status >= 500 or code in SERVER_CODES:
        raise kex.NetworkException(text, code=503)
    raise kex.InputException(text, code=400)


class DhanEquityClient:
    """historical_data() for NSE equity, the one KiteConnect method fetch_chunk calls."""

    def __init__(self, access_token):
        self._token = access_token
        self.calls = 0

    def __repr__(self):
        return f"DhanEquityClient(calls={self.calls})"

    def _headers(self):
        return {"access-token": self._token, "Accept": "application/json", "Content-Type": "application/json"}

    def historical_data(self, instrument_token, from_date, to_date, interval="minute", continuous=False, oi=False):
        body = {"securityId": str(instrument_token), "exchangeSegment": SEGMENT, "instrument": INSTRUMENT,
                "interval": "1", "oi": False,
                "fromDate": f"{from_date:%Y-%m-%d %H:%M:%S}", "toDate": f"{to_date:%Y-%m-%d %H:%M:%S}"}
        self.calls += 1
        r = requests.post(INTRADAY_URL, json=body, headers=self._headers(), timeout=TIMEOUT)
        try:
            data = r.json()
        except ValueError:
            data = {}
        failed = r.status_code != 200 or (isinstance(data, dict) and bool(data.get("errorCode")))
        if not failed:
            return candles_from(data)
        if error_code(data) in NO_DATA or "no data" in error_text(data).lower():
            return []
        raise_for(r.status_code, data)

    def intraday(self, security_id, day):
        """One day's 1-minute candles (09:00:00 to 16:00:00 IST)."""
        return self.historical_data(security_id, datetime.combine(day, DAY_FROM), datetime.combine(day, DAY_TO))
