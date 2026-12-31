import os
import re
import csv
import json
import time
import asyncio
import aiohttp
import requests
import pandas as pd
from datetime import datetime, timedelta, timezone
from urllib.parse import quote
from aiohttp import ClientTimeout, TCPConnector
from aiolimiter import AsyncLimiter
from asyncio import Semaphore

# ==========================================================
# WHAT THIS IS
# ==========================================================
# The 1NCE daily SIM report — sibling to monogoto_sim_report.py, telenor_sim_report.py
# and flolive_sim_report.py, now converted to the same repo/CI-ready pattern:
# env-var credentials and a Zoho Analytics write-back instead of a local
# Excel file.
#   1) Auth: 1NCE Management API OAuth2 client_credentials grant.
#   2) SIM inventory: GET /v1/sims, paginated — carries 1NCE's own SIM
#      status for free.
#   3) Usage + quota: per-SIM concurrent calls (GET /v1/sims/{iccid}/usage
#      for yesterday's window, GET /v1/sims/{iccid}/quota/data for the
#      current plan/quota), rate-limited with the same
#      AsyncLimiter/Semaphore pattern the FloLive script uses.
#   4) AccountId / Account Name mapping: identical Zoho Analytics logic to
#      the other three scripts (no Zenduit website/API calls).
#
# ⚠️ CREDENTIALS: this script previously had a real 1NCE Management API
# client id + secret hard-coded at the top. That is a serious problem for a
# script that lives in a repo — anyone who can read the file gets live API
# access. Both values now come from environment variables (ONCE_USERNAME /
# ONCE_PASSWORD), set as GitHub Actions secrets for the scheduled run, the
# same way the Monogoto/Telenor/FloLive scripts do it. If that client
# secret was ever committed, pasted, or shared, treat it as compromised and
# rotate it in the 1NCE portal.
#
# OUTPUT: this used to write a local .xlsx to a hard-coded Windows path,
# which only works on one machine and can't run on a GitHub Actions runner.
# Like the other three scripts, Zoho Analytics is now the ONLY destination —
# a write-back block (previously missing from this script, which only READ
# from Analytics) pushes the combined report into a 'OneNCE_daily_report'
# table. Nothing is written to disk, so this runs cleanly on CI with no
# path configuration at all.
#
# THE ZANALYTICS-ORGID FIX (carried over from Monogoto/Telenor/FloLive): Zoho
# Analytics calls were failing with ORGID_NOT_PRESENT_IN_THE_HEADER
# (errorCode 8083) because `os.getenv("ZOHO_ORG_ID", default)` only falls
# back to the default when the var is UNSET — GitHub Actions sets it to an
# EMPTY STRING when the secret doesn't exist, so the default never kicked
# in and the header went out blank. Fixed by treating blank/whitespace as
# unset, AND by also sending the org id in the request payload (form field /
# query string) alongside the header, belt and braces.
#
# Everything else — the 1NCE fetching logic, usage/quota parsing, the Zoho
# Analytics device/account read lookups, the report shape (base_combined /
# no_customer_in_zenduone / account_usage_summary) — is unchanged from what
# was pasted; only the three items above (credentials, output destination,
# org-id handling) were touched.
#
# MULTIPLE 1NCE ACCOUNTS: 1NCE gives each account its own Management API
# login, and the UAE customers sit on a separate account. The script now
# loops over ONE_NCE_ACCOUNTS (Main + UAE), pulls the SIM list from each and
# loads them into the SAME Zoho table, with a OneNCE_Account column saying
# which login each SIM came from. UAE credentials come from
# ONCE_UAE_USERNAME / ONCE_UAE_PASSWORD.
# ==========================================================
# ==========================================================
# CONFIG
# ==========================================================
def _env(name, default=""):
    # Blank/whitespace counts as unset: GitHub Actions sets a variable to an
    # EMPTY STRING when the secret behind it doesn't exist.
    return (os.getenv(name) or "").strip() or default


_ONCE_BASE_URL = _env("ONCE_BASE_URL", "https://api.1nce.com")

# One entry per 1NCE login. Credentials come from environment variables so
# that NOTHING SECRET is ever stored in this file - important because this
# repo is public. Set them locally (PyCharm run config or your shell) and as
# GitHub Actions repository secrets for the scheduled run - and remember the
# workflow's `env:` block has to pass each secret through, or the script sees
# an empty value.
#   Main: ONCE_USERNAME      / ONCE_PASSWORD        (required)
#   UAE:  ONCE_UAE_USERNAME  / ONCE_UAE_PASSWORD    (optional ONCE_UAE_BASE_URL)
# "required": False means the account is SKIPPED, with a warning, while both
# of its variables are unset - so this file can be merged before the UAE
# secrets exist. Once they are set, a UAE login failure fails the run like a
# Main one does. To add another account later, add another entry here.
ONE_NCE_ACCOUNTS = [
    {
        "name": "Main",
        "required": True,
        "url": _ONCE_BASE_URL,
        "env": ("ONCE_USERNAME", "ONCE_PASSWORD"),
        "username": os.getenv("ONCE_USERNAME", ""),
        "password": os.getenv("ONCE_PASSWORD", ""),
    },
    {
        "name": "UAE",
        "required": False,
        "url": _env("ONCE_UAE_BASE_URL", _ONCE_BASE_URL),
        "env": ("ONCE_UAE_USERNAME", "ONCE_UAE_PASSWORD"),
        "username": _env("ONCE_UAE_USERNAME"),
        "password": _env("ONCE_UAE_PASSWORD"),
    },
]
# Column in the Zoho table that says which 1NCE login a SIM came from.
ACCOUNT_COLUMN = "OneNCE_Account"


def _active_1nce_accounts():
    """Accounts to pull this run. Raises when a required account has no
    credentials, or when an account has only one of its two variables set."""
    active = []
    for acct in ONE_NCE_ACCOUNTS:
        user_var, pass_var = acct["env"]
        has_user, has_pass = bool(acct["username"]), bool(acct["password"])
        if has_user and has_pass:
            active.append(acct)
        elif has_user != has_pass:
            raise RuntimeError(
                f"1NCE {acct['name']} account: only one of {user_var}/{pass_var} is set. "
                f"Set both (the Management API client id + client secret)."
            )
        elif acct["required"]:
            raise RuntimeError(
                f"{user_var}/{pass_var} are not set. Fill these in as environment "
                f"variables (your 1NCE Management API client id + client secret)."
            )
        else:
            print(f"\u26a0\ufe0f 1NCE {acct['name']} account SKIPPED: {user_var}/{pass_var} are not "
                  f"set, so its SIMs are NOT in today's table. In GitHub Actions, add the "
                  f"secrets AND pass them in the workflow's env: block.")
    return active
PAGE_SIZE = 100
# The rate limit below is shared by ALL accounts (one limiter for the whole
# run), so adding an account adds calls but never raises the request rate.
# 15 requests per second is the measured sweet spot: the 23 Dec 2026 run made
# about 21,800 calls and got only 20 rate-limit (429) replies, every one of
# which succeeded on its first retry. Dropping to 10 added ~12 minutes to the
# run for no benefit, so it is back at 15. Each SIM needs two calls (usage +
# quota), so the run takes roughly 25 minutes; that is set by 1NCE's rate
# limit, not by this script.
MAX_RPS = 15
CONCURRENT_REQUESTS = 15
PROGRESS_EVERY_SECONDS = 30

# 1NCE retires Management API v1 at the end of 2026, so every account (Main
# and UAE) now calls v2. v2 keeps the same three calls this script makes -
# /sims, /sims/{iccid}/usage and /sims/{iccid}/quota/data - with the same
# parameters. Set ONE_NCE_API_VERSION=v1 to go back while v1 still answers.
ONE_NCE_API = (os.getenv("ONE_NCE_API_VERSION") or "").strip() or "v2"

# If more than this share of SIMs returns no usage, or the Zoho device/account
# lookups come back empty, the run is marked FAILED instead of green. Since
# 10 Dec 2026 every usage call had been failing with HTTP 400 while the run
# still reported success.
MAX_USAGE_FAILED_SHARE = 0.05


def _iccid_key(value):
    """Key used to match a carrier ICCID to the SIM stored in Zenduit Devices.
    The same SIM is written two ways: 19 digits (as 1NCE reports it) or 20
    digits with the check digit on the end (as it is often typed into
    Zenduit), sometimes with a trailing 'F'. Comparing the first 19 digits
    matches both. Same rule as the overconsumption reports."""
    digits = re.sub(r"\D", "", "" if value is None else str(value))
    if len(digits) >= 19:
        return digits[:19]
    return digits or None

# Retry policy for 1NCE calls. Run #78 died with a single
# "502 Bad Gateway" on /v1/sims?page=3 — a transient upstream blip that
# should never take down a daily job. Every 1NCE request now goes through
# _nce_request() below, which retries 429 / 5xx / connection errors /
# timeouts with exponential backoff + jitter before giving up.
NCE_MAX_ATTEMPTS = int(os.getenv("ONCE_MAX_ATTEMPTS", "6"))
NCE_BACKOFF_BASE_SECONDS = 2.0     # 2, 4, 8, 16, 32 ... (capped below)
NCE_BACKOFF_MAX_SECONDS = 60.0
NCE_RETRY_STATUSES = {408, 429, 500, 502, 503, 504}


def _basic_auth_header(username, password):
    # aiohttp deprecated the `auth=BasicAuth(...)` parameter (removed in 4.0)
    # in favour of sending the Authorization header yourself. Building it by
    # hand keeps us independent of the aiohttp version on the runner.
    import base64
    raw = f"{username}:{password}".encode("utf-8")
    return "Basic " + base64.b64encode(raw).decode("ascii")


def _retry_delay(attempt, retry_after=None):
    """Seconds to sleep before `attempt` (1-based) is retried."""
    import random
    if retry_after:
        try:
            return min(float(retry_after), NCE_BACKOFF_MAX_SECONDS)
        except (TypeError, ValueError):
            pass
    delay = min(NCE_BACKOFF_BASE_SECONDS * (2 ** (attempt - 1)), NCE_BACKOFF_MAX_SECONDS)
    return delay + random.uniform(0, delay * 0.25)


async def _nce_request(session, method, url, *, max_attempts=None, label=None, **kwargs):
    """
    Perform one 1NCE HTTP request with retries.

    Returns (status, json_or_None). Retries on retryable HTTP statuses
    (NCE_RETRY_STATUSES), on aiohttp connection errors and on timeouts.
    Non-retryable statuses (401, 403, 404 ...) are returned immediately
    without raising so the caller decides what they mean. Only after the
    last attempt still fails with a retryable error is the error raised.
    """
    max_attempts = max_attempts or NCE_MAX_ATTEMPTS
    label = label or f"{method} {url}"
    last_err = None
    for attempt in range(1, max_attempts + 1):
        try:
            async with session.request(method, url, **kwargs) as r:
                if r.status in NCE_RETRY_STATUSES:
                    last_err = aiohttp.ClientResponseError(
                        r.request_info, r.history, status=r.status,
                        message=r.reason or "", headers=r.headers,
                    )
                    retry_after = r.headers.get("Retry-After")
                else:
                    if r.status == 204:
                        return r.status, None
                    try:
                        return r.status, await r.json(content_type=None)
                    except Exception:
                        return r.status, None
        except (aiohttp.ClientConnectionError, aiohttp.ClientPayloadError, asyncio.TimeoutError) as e:
            last_err = e
            retry_after = None

        if attempt == max_attempts:
            break
        delay = _retry_delay(attempt, retry_after)
        print(f"⚠️ 1NCE {label}: {type(last_err).__name__}: {last_err} — "
              f"retry {attempt}/{max_attempts - 1} in {delay:.1f}s")
        await asyncio.sleep(delay)

    raise last_err


# ==========================================================
# SMALL SHARED HELPER (used by both Zoho Analytics column lookups below)
# ==========================================================
def _find_col(df, candidates):
    # Guard against non-string column labels: csv.DictReader stuffs any
    # values beyond the header row under a None key.
    lower_map = {str(c).lower(): c for c in df.columns if c is not None}
    for cand in candidates:
        if cand.lower() in lower_map:
            return lower_map[cand.lower()]
    return None


def _numeric_fillna(series, fill=0):
    """
    fillna(0) on an all-NaN *object* column (which is what a failed merge
    leaves behind) triggers pandas' "Downcasting object dtype arrays on
    .fillna is deprecated" FutureWarning. Coercing to numeric first both
    silences that and guarantees the column is actually summable downstream.
    """
    return pd.to_numeric(series, errors="coerce").fillna(fill)


# ==========================================================
# AUTH
# ==========================================================
def _credential_shape(value):
    """Describes a credential WITHOUT revealing it, to explain a rejected login."""
    v = value or ""
    notes = []
    if "@" in v:
        notes.append("contains @ (looks like an email / portal login)")
    if v.startswith("eyJ") or v.count(".") == 2:
        notes.append("looks like an access token, not a client id or secret")
    if v.lower().startswith(("bearer ", "basic ")):
        notes.append("starts with Bearer/Basic")
    if any(c.isspace() for c in v):
        notes.append("has a space or line break inside it")
    if v[:1] in ('"', "'") or v[-1:] in ('"', "'"):
        notes.append("is wrapped in quote marks")
    if ":" in v:
        notes.append("contains a colon")
    if len(v) < 8:
        notes.append("is shorter than 8 characters")
    return "; ".join(notes) or "nothing unusual"


async def get_1nce_token(account):
    user_var, pass_var = account["env"]
    url = f"{account['url']}/management-api/oauth/token"
    headers = {"Authorization": _basic_auth_header(account["username"], account["password"])}
    # 1NCE's v2 documentation shows the grant type as a JSON body; the older
    # API users have always worked with a form body. Try the form first and
    # fall back to JSON, so both kinds of credential are covered.
    bodies = [
        ("form body", {"data": {"grant_type": "client_credentials"}}),
        ("JSON body", {"json": {"grant_type": "client_credentials"}}),
    ]
    results = []
    async with aiohttp.ClientSession() as session:
        for body_label, body in bodies:
            status, data = await _nce_request(
                session, "POST", url,
                label=f"[{account['name']}] oauth/token",
                headers=headers,
                timeout=ClientTimeout(total=30),
                **body,
            )
            if status == 200 and isinstance(data, dict) and "access_token" in data:
                if results:
                    print(f"  [{account['name']}] token accepted with {body_label}")
                return data["access_token"]
            results.append(f"{body_label}: HTTP {status} {data!r}")
    print(f"  [{account['name']}] {user_var} check: {_credential_shape(account['username'])}")
    print(f"  [{account['name']}] {pass_var} check: {_credential_shape(account['password'])}")
    if account["username"] == account["password"]:
        print(f"  [{account['name']}] {user_var} and {pass_var} hold the SAME value")
    raise RuntimeError(
        f"1NCE {account['name']} token request failed: {' | '.join(results)}. "
        f"1NCE rejected the {user_var}/{pass_var} pair."
    )


# ==========================================================
# 1NCE SIM INVENTORY (BASE) - carries SIM_Status.
# ==========================================================
def parse_status(payload):
    if isinstance(payload, dict):
        return payload.get("status") or payload.get("simState") or payload.get("state")
    if isinstance(payload, str):
        return payload
    return None


async def fetch_all_sims(account, token):
    name = account["name"]
    headers = {"Authorization": f"Bearer {token}"}
    page = 1
    rows = []
    async with aiohttp.ClientSession() as session:
        while True:
            # Retries transient 5xx/429/connection errors per page. If a page
            # STILL fails after all attempts we let it raise: the Zoho table
            # is replaced wholesale at the end, so a silently-partial
            # inventory would be worse than a red run.
            status, batch = await _nce_request(
                session, "GET",
                f"{account['url']}/management-api/{ONE_NCE_API}/sims",
                label=f"[{name}] /{ONE_NCE_API}/sims page={page}",
                headers=headers,
                params={"page": page, "pageSize": PAGE_SIZE},
                timeout=ClientTimeout(total=30),
            )
            if status != 200:
                raise RuntimeError(f"1NCE [{name}] /sims page={page} returned HTTP {status}: {batch!r}")
            if not isinstance(batch, list):
                raise RuntimeError(f"1NCE [{name}] /sims page={page} returned unexpected payload: {batch!r}")
            if not batch:
                break
            rows.extend(batch)
            if len(batch) < PAGE_SIZE:
                break
            page += 1

    if rows:
        print(f"--- [{name}] Sample fields available directly from /sims (record 1 of {len(rows)}) ---")
        print(rows[0])
        print("-" * 60)

    df = pd.DataFrame(rows)
    if df.empty or "iccid" not in df.columns:
        return pd.DataFrame(columns=["ICCID", "SIM_Status"])

    df["iccid"] = df["iccid"].where(df["iccid"].notna(), None)
    df["iccid"] = df["iccid"].astype(str).str.strip()
    df.loc[df["iccid"].isin(["None", "nan", ""]), "iccid"] = None

    if "status" in df.columns:
        df["status"] = df["status"].apply(parse_status)
    else:
        df["status"] = None

    return df[["iccid", "status"]].rename(columns={"iccid": "ICCID", "status": "SIM_Status"})


# ==========================================================
# 1NCE - usage (single day) + plan/quota, combined per SIM.
# ==========================================================
def _first_present(payload, *keys):
    for k in keys:
        if payload.get(k) is not None:
            return payload[k]
    return None


def parse_quota(payload):
    # 1NCE names these fields total_volume / expiry_date (snake_case). The
    # script used to read only totalVolume / expiryDate, which left
    # OneNCE_Plan_MB and OneNCE_Quota_Expiry blank for every SIM. Both
    # spellings are accepted so a change on 1NCE's side can't blank them again.
    if not isinstance(payload, dict):
        return None, None, None
    return (
        _first_present(payload, "total_volume", "totalVolume"),
        _first_present(payload, "volume"),
        _first_present(payload, "expiry_date", "expiryDate"),
    )


def parse_usage(payload):
    if not isinstance(payload, dict):
        return None
    total = 0.0
    for s in payload.get("stats", []):
        if s.get("date") == "TOTAL":
            continue
        total += float(s.get("data", {}).get("volume", 0) or 0)
    return round(total, 2)


async def fetch_sim_row(session, limiter, sem, base_url, token, iccid, day, progress=None):
    headers = {"Authorization": f"Bearer {token}"}

    async def _get(url, params=None):
        # Per-SIM calls are best-effort (a failure lands in Usage_Fetch_Error,
        # not a crash), but they still get the same retry treatment so a
        # transient 502 doesn't blank out a SIM's usage for the day.
        async with limiter, sem:
            try:
                status, payload = await _nce_request(
                    session, "GET", url, headers=headers, params=params,
                    label=url.split("/management-api")[-1],
                )
                if status != 200:
                    return None, status
                return payload, 200
            except Exception as e:
                return None, f"exception:{type(e).__name__}"
            finally:
                if progress is not None:
                    progress["calls"] += 1

    usage_payload, usage_code = await _get(
        f"{base_url}/management-api/{ONE_NCE_API}/sims/{iccid}/usage",
        # 1NCE accepts dates only (YYYY-MM-DD). A time part returns HTTP 400,
        # which is what blanked the usage of every SIM from 10 Dec 2026.
        params={
            "start_dt": day.strftime("%Y-%m-%d"),
            "end_dt": day.strftime("%Y-%m-%d"),
        },
    )
    quota_payload, quota_code = await _get(f"{base_url}/management-api/{ONE_NCE_API}/sims/{iccid}/quota/data")
    plan_mb, remaining_mb, quota_expiry = parse_quota(quota_payload)
    return {
        "ICCID": iccid,
        "1NCE_MB_Usage": parse_usage(usage_payload) if usage_code == 200 else None,
        "Usage_Fetch_Error": None if usage_code == 200 else str(usage_code),
        "OneNCE_Plan_MB": plan_mb,
        "OneNCE_Remaining_MB": remaining_mb,
        "OneNCE_Quota_Expiry": quota_expiry,
    }


async def fetch_all_sim_data(targets, day):
    """`targets` is a list of (base_url, token, iccid) - each SIM is fetched
    with the login of the account it belongs to. One limiter and one
    semaphore cover every account."""
    targets = [t for t in targets if t[2]]
    timeout = ClientTimeout(sock_connect=20, sock_read=60)
    connector = TCPConnector(limit=CONCURRENT_REQUESTS)
    limiter = AsyncLimiter(MAX_RPS, 1)
    sem = Semaphore(CONCURRENT_REQUESTS)
    columns = ["ICCID", "1NCE_MB_Usage", "Usage_Fetch_Error",
               "OneNCE_Plan_MB", "OneNCE_Remaining_MB", "OneNCE_Quota_Expiry"]

    # Progress is counted in API CALLS and printed as ordinary log lines.
    # The old progress bar counted finished SIMs, and a SIM only finishes
    # after its second call - and every SIM's first call is queued ahead of
    # the second ones - so the bar sat at 0% for the first half of the run
    # and looked frozen. GitHub's live log also only shows completed lines,
    # which a self-redrawing bar never produces.
    total_calls = 2 * len(targets)
    progress = {"calls": 0}
    started = time.time()

    async def _report():
        while True:
            await asyncio.sleep(PROGRESS_EVERY_SECONDS)
            done = progress["calls"]
            elapsed = time.time() - started
            rate = done / elapsed if elapsed else 0
            left = (total_calls - done) / rate / 60 if rate else float("nan")
            print(f"  1NCE progress: {done:,} of {total_calls:,} calls "
                  f"({done / total_calls:.0%}) | {elapsed / 60:.1f} min elapsed, "
                  f"about {left:.0f} min left | {rate:.1f} calls/s", flush=True)

    async with aiohttp.ClientSession(timeout=timeout, connector=connector) as session:
        reporter = asyncio.create_task(_report())
        try:
            results = await asyncio.gather(*[
                fetch_sim_row(session, limiter, sem, base_url, token, iccid, day, progress)
                for base_url, token, iccid in targets
            ])
        finally:
            reporter.cancel()
    print(f"  1NCE fetch finished: {progress['calls']:,} calls in "
          f"{(time.time() - started) / 60:.1f} min", flush=True)
    return pd.DataFrame(results, columns=columns)


# ==========================================================
# ZOHO ANALYTICS — the ONLY source of Zenduit-side data (no calls to
# Zenduit's own website/API). Two views are used, identical to the
# Monogoto/Telenor/FloLive scripts:
#   1) "Zenduit Devices" view: ICCID, AccountId, Device_Serial,
#      Zenduit_Data_Plan, CompanyName, Zenduit_Usage_MB, Zenduit_BillingStatus
#   2) "Accounts" view:        AccountId -> Analytics_Customer_Name
# Kept synchronous, run via asyncio.to_thread from main().
# ==========================================================
ZOHO_ANALYTICS_DOMAIN = os.getenv("ZOHO_ANALYTICS_DOMAIN", "analyticsapi.zoho.com")
ZOHO_ACCOUNTS_DOMAIN = os.getenv("ZOHO_ACCOUNTS_DOMAIN", "accounts.zoho.com")
ZOHO_ANALYTICS_API = f"https://{ZOHO_ANALYTICS_DOMAIN}/restapi/v2"
# NOTE: os.getenv(name, default) only returns the default when the variable is
# UNSET. In GitHub Actions `ZOHO_ORG_ID: ${{ secrets.ZOHO_ORG_ID }}` sets the
# variable to an EMPTY STRING when that secret doesn't exist, so the default
# never kicks in and the ZANALYTICS-ORGID header goes out blank — which Zoho
# reports as ORGID_NOT_PRESENT_IN_THE_HEADER (errorCode 8083). Treating
# blank/whitespace as "unset" is what makes the fallback actually apply.
ZOHO_ORG_ID = (os.getenv("ZOHO_ORG_ID") or "").strip() or "67409019"
ZOHO_ANALYTICS_WORKSPACE_ID = "953790000013364003"
ZOHO_ANALYTICS_ZENDUIT_DEVICES_VIEW_ID = "953790000054827175"   # "Zenduit Devices" view
ZOHO_ANALYTICS_ACCOUNTS_VIEW_ID = "953790000013364024"          # "Accounts" view
ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS = int(os.getenv("ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS", "300"))


def _pick_env(*names):
    """
    Same first-match-wins fallback chain the Monogoto/Telenor/FloLive
    scripts use, but also reports WHICH env var actually supplied the value.

    This matters: the chain prefers ANALYTICS-specific vars and falls back
    to generic ZOHO_* ones. If the generic vars hold CRM credentials (a
    very common setup), the fallback silently produces a token that
    authenticates fine but lacks Analytics scopes - which surfaces later as
    the confusing "INVALID_OAUTHSCOPE / errorCode 8540" export failure
    rather than as an auth error. Printing the source name makes that
    visible instead of invisible.
    """
    for n in names:
        v = os.environ.get(n)
        if v:
            return v, n
    return None, None


ZOHO_ANALYTICS_CLIENT_ID, _ZOHO_CLIENT_ID_SRC = _pick_env(
    "ZOHO_CLIENT_ID_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_ID", "ZOHO_CLIENT_ID")
ZOHO_ANALYTICS_CLIENT_SECRET, _ZOHO_CLIENT_SECRET_SRC = _pick_env(
    "ZOHO_CLIENT_SECRET_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_SECRET", "ZOHO_CLIENT_SECRET")
ZOHO_ANALYTICS_REFRESH_TOKEN, _ZOHO_REFRESH_TOKEN_SRC = _pick_env(
    "ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS", "ZOHO_ANALYTICS_REFRESH_TOKEN", "ZOHO_REFRESH_TOKEN")

# Names that indicate we got Analytics-specific credentials rather than
# falling through to whatever generic ZOHO_* vars happen to be set.
_ZOHO_ANALYTICS_SPECIFIC = {
    "ZOHO_CLIENT_ID_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_ID",
    "ZOHO_CLIENT_SECRET_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_SECRET",
    "ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS", "ZOHO_ANALYTICS_REFRESH_TOKEN",
}


def _report_zoho_credential_sources():
    srcs = {
        "client_id": _ZOHO_CLIENT_ID_SRC,
        "client_secret": _ZOHO_CLIENT_SECRET_SRC,
        "refresh_token": _ZOHO_REFRESH_TOKEN_SRC,
    }
    print(f"Zoho credentials sourced from env vars: {srcs}")
    print(f"Zoho org id in use: {ZOHO_ORG_ID!r} "
          f"(env ZOHO_ORG_ID={os.environ.get('ZOHO_ORG_ID')!r})")

    unset = [k for k, v in srcs.items() if v is None]
    if unset:
        print(f"⚠️ No env var found at all for: {unset}. If you're running this from a "
              f"different PyCharm run configuration than the other SIM report scripts, "
              f"copy the Zoho env vars across - run configs don't share them.")
        return

    generic = {k: v for k, v in srcs.items() if v not in _ZOHO_ANALYTICS_SPECIFIC}
    if generic:
        print(f"⚠️ These fell back to GENERIC Zoho env vars rather than Analytics-specific "
              f"ones: {generic}. If those generic vars hold Zoho CRM credentials, the token "
              f"will authenticate but be rejected by Analytics with INVALID_OAUTHSCOPE "
              f"(errorCode 8540). Set ZOHO_CLIENT_ID_ANALYTICS / ZOHO_CLIENT_SECRET_ANALYTICS / "
              f"ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS to a token generated with the "
              f"ZohoAnalytics.data.read + ZohoAnalytics.metadata.read scopes.")


def get_zoho_analytics_token():
    _report_zoho_credential_sources()
    r = requests.post(
        f"https://{ZOHO_ACCOUNTS_DOMAIN}/oauth/v2/token",
        data={
            "refresh_token": ZOHO_ANALYTICS_REFRESH_TOKEN,
            "client_id": ZOHO_ANALYTICS_CLIENT_ID,
            "client_secret": ZOHO_ANALYTICS_CLIENT_SECRET,
            "grant_type": "refresh_token"
        },
        timeout=30
    )
    data = r.json()
    if r.status_code != 200 or "access_token" not in data:
        raise RuntimeError(f"Zoho Analytics OAuth failed | status={r.status_code} | response={data}")
    granted = data.get("scope")
    print(f"Zoho token acquired. Granted scope: {granted or '(not reported by Zoho)'}")
    if granted and "ZohoAnalytics" not in granted:
        print("⚠️ The granted scope contains no ZohoAnalytics.* entries — the Analytics "
              "exports below will fail with INVALID_OAUTHSCOPE. This is a credentials "
              "problem, not a script problem: the refresh token needs to be regenerated "
              "with Analytics scopes.")
    return data["access_token"]


def _zoho_headers(token):
    return {"Authorization": f"Zoho-oauthtoken {token}", "ZANALYTICS-ORGID": str(ZOHO_ORG_ID)}


def _zoho_create_job(token, view_id):
    url = f"{ZOHO_ANALYTICS_API}/bulk/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/views/{view_id}/data"
    # Org id is sent in the payload as well as the header — belt and braces
    # against the ORGID_NOT_PRESENT_IN_THE_HEADER (8083) rejection.
    params = {
        "CONFIG": json.dumps({"responseFormat": "csv"}, separators=(",", ":")),
        "ZANALYTICS-ORGID": str(ZOHO_ORG_ID),
    }
    resp = requests.get(url, params=params, headers=_zoho_headers(token), timeout=60)
    if resp.status_code >= 400:
        raise RuntimeError(f"Zoho Analytics create-export-job (view {view_id}) failed: "
                           f"{resp.status_code}: {resp.text[:500]}")
    job_id = (resp.json().get("data") or {}).get("jobId")
    if not job_id:
        raise RuntimeError(f"Zoho Analytics: no jobId returned for view {view_id}: {resp.text[:300]}")
    return job_id


def _zoho_wait(token, job_id, timeout_seconds=ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS):
    url = f"{ZOHO_ANALYTICS_API}/bulk/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/exportjobs/{job_id}"
    start = time.time()
    deadline = start + timeout_seconds
    last_log = start
    while time.time() < deadline:
        resp = requests.get(url, params={"responseFormat": "json"}, headers=_zoho_headers(token), timeout=60)
        resp.raise_for_status()
        info = resp.json().get("data") or {}
        if info.get("jobStatus") == "JOB COMPLETED" or str(info.get("jobCode")) == "1004":
            return info["downloadUrl"]
        if str(info.get("jobCode")) in ("1003", "1005"):
            raise RuntimeError(f"Zoho Analytics export job {job_id} failed: {info}")
        now = time.time()
        if now - last_log >= 30:
            print(f"  ...still waiting on Zoho Analytics export job {job_id} "
                  f"({now - start:.0f}s elapsed, timeout at {timeout_seconds}s)")
            last_log = now
        time.sleep(2)
    raise RuntimeError(f"Zoho Analytics export job {job_id} timed out after {timeout_seconds}s.")


def _zoho_download(token, url):
    resp = requests.get(url, headers={**_zoho_headers(token), "Accept-Encoding": "identity"}, timeout=180)
    resp.raise_for_status()
    text = resp.text
    return text[1:] if text and text[0] == "\ufeff" else text


def _flatten(obj, parent="", out=None):
    out = {} if out is None else out
    for k, v in obj.items():
        key = f"{parent}_{k}" if parent else k
        if isinstance(v, dict):
            _flatten(v, key, out)
        else:
            out[key] = v
    return out


def _parse_zoho_export(text):
    if text.lstrip()[:1] in ("{", "["):
        obj = json.loads(text)
        recs = obj.get("data") if isinstance(obj, dict) and "data" in obj else obj
        if isinstance(recs, dict):
            recs = [recs]
        return [_flatten(r) for r in recs if isinstance(r, dict)]
    return list(csv.DictReader(text.splitlines()))


def fetch_analytics_view(token, view_id, label, retries=3, timeout_seconds=ZOHO_ANALYTICS_EXPORT_TIMEOUT_SECONDS):
    """
    Runs a Zoho Analytics bulk export job and returns the parsed rows as a
    list of dicts (empty list on failure).

    Retries the whole job (create -> wait -> download) up to `retries`
    times instead of raising on the first stall/timeout, so a flaky
    Analytics export can't take down the whole run - the caller falls back
    to an empty lookup instead.
    """
    last_err = None
    for attempt in range(1, retries + 1):
        try:
            job_id = _zoho_create_job(token, view_id)
            print(f"  Zoho Analytics export job created for '{label}': {job_id} (attempt {attempt}/{retries})")
            download_url = _zoho_wait(token, job_id, timeout_seconds=timeout_seconds)
            rows = _parse_zoho_export(_zoho_download(token, download_url))
            print(f"--- {label}: {len(rows)} rows. Columns found: "
                  f"{list(rows[0].keys()) if rows else '(no rows returned)'} ---")
            return rows
        except Exception as e:
            last_err = e
            print(f"⚠️ Zoho Analytics export for '{label}' failed on attempt {attempt}/{retries}: {e}")
            if attempt < retries:
                time.sleep(20 * attempt)
    print(f"⚠️ Zoho Analytics export for '{label}' failed after {retries} attempt(s) — "
          f"giving up. Last error: {last_err}")
    return []


# ICCID_KEY is only used to match SIMs (see _iccid_key) and is dropped before
# the upload, so the Zoho table keeps exactly the columns it had.
_ZENDUIT_DEVICE_COLUMNS = ["ICCID_KEY", "AccountId", "Device_Serial", "Zenduit_Data_Plan",
                           "CompanyName", "Zenduit_Usage_MB", "Zenduit_BillingStatus"]


def fetch_zenduit_devices_analytics(token):
    """
    Pulls ALL Zenduit-side data needed for this report - ICCID, AccountId,
    Device_Serial, Zenduit_Data_Plan, CompanyName, Zenduit_Usage_MB, and
    Zenduit_BillingStatus - from the Zoho Analytics "Zenduit Devices" view.
    This is the ONLY source of Zenduit-side data; the script never talks to
    Zenduit's own website/API. Identical to the other scripts' version.

    Column names are auto-detected via _find_col(). Any field that can't be
    matched is left blank/0 for every row (report still gets written), and
    a warning listing exactly which fields weren't found is printed instead
    of guessing or crashing - check that warning and tell me the real
    column name(s) if something's missing.
    """
    rows = fetch_analytics_view(token, ZOHO_ANALYTICS_ZENDUIT_DEVICES_VIEW_ID, "Zenduit Devices (analytics)")
    if not rows:
        print("⚠️ Zenduit Devices (analytics) export returned no data — "
              "device/account info will be empty for every SIM this run.")
        return pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)

    df = pd.DataFrame(rows)

    col_map = {
        "ICCID": _find_col(df, ["ICCID", "SIM", "Sim", "SIM Number", "Iccid"]),
        "AccountId": _find_col(df, ["AccountId", "Account_Id", "AccountID", "Account Id",
                                     "CustomerId", "Customer_Id"]),
        "Device_Serial": _find_col(df, ["Device_Serial", "DeviceSerial", "Serial", "Device Serial"]),
        "Zenduit_Data_Plan": _find_col(df, ["Zenduit_Data_Plan", "DataPlan", "Data Plan",
                                             "Data_Plan", "Plan"]),
        "CompanyName": _find_col(df, ["CompanyName", "Company_Name", "Company Name", "Company"]),
        "Zenduit_Usage_MB": _find_col(df, ["Zenduit_Usage_MB", "Data_Usage", "Usage",
                                            "Zenduit_Usage", "Usage_MB", "Data Usage",
                                            "DataUsage"]),
        "Zenduit_BillingStatus": _find_col(df, ["Zenduit_BillingStatus", "BillingStatus",
                                                 "Billing_Status", "Billing Status", "Status"]),
    }
    print(f"Column match — Zenduit Devices (analytics): {col_map}")

    if not col_map["ICCID"]:
        print("⚠️ Couldn't find an ICCID/SIM column in the Zenduit Devices view — "
              "returning an empty lookup. See the column list printed just above "
              "(from fetch_analytics_view) and tell me the real column name.")
        return pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)

    missing = [k for k, v in col_map.items() if v is None and k != "ICCID"]
    if missing:
        print(f"⚠️ These fields weren't found in the Zenduit Devices view and will be "
              f"blank/0 for every SIM: {missing}. Tell me the real column name(s) if "
              f"they exist under a different name.")

    out = pd.DataFrame()
    out["ICCID"] = df[col_map["ICCID"]].astype(str).str.strip()
    out["AccountId"] = df[col_map["AccountId"]].astype(str).str.strip() if col_map["AccountId"] else None
    out["Device_Serial"] = df[col_map["Device_Serial"]].astype(str).str.strip() if col_map["Device_Serial"] else None
    out["Zenduit_Data_Plan"] = (
        pd.to_numeric(df[col_map["Zenduit_Data_Plan"]], errors="coerce").fillna(0)
        if col_map["Zenduit_Data_Plan"] else 0
    )
    out["CompanyName"] = df[col_map["CompanyName"]] if col_map["CompanyName"] else None
    out["Zenduit_Usage_MB"] = (
        pd.to_numeric(df[col_map["Zenduit_Usage_MB"]], errors="coerce").fillna(0)
        if col_map["Zenduit_Usage_MB"] else 0
    )
    out["Zenduit_BillingStatus"] = (
        df[col_map["Zenduit_BillingStatus"]] if col_map["Zenduit_BillingStatus"] else None
    )

    # Match on the 19-digit key, and where one SIM sits on several device
    # rows prefer an Active device, then the highest data plan.
    out["ICCID_KEY"] = out["ICCID"].map(_iccid_key)
    out = out[out["ICCID_KEY"].notna()].drop(columns=["ICCID"])
    total_rows, unique_sims = len(out), out["ICCID_KEY"].nunique()
    if total_rows != unique_sims:
        print(f"ℹ️ Zenduit Devices (analytics) has {total_rows} rows with a SIM for only "
              f"{unique_sims} unique SIMs — keeping an Active device first, then the "
              f"highest Zenduit_Data_Plan.")
    out["_active"] = out["Zenduit_BillingStatus"].astype(str).str.strip().str.lower().eq("active")
    out = (
        out.sort_values(["_active", "Zenduit_Data_Plan"], ascending=False)
           .drop_duplicates(subset=["ICCID_KEY"], keep="first")
           .drop(columns=["_active"])
    )
    return out[_ZENDUIT_DEVICE_COLUMNS]


def fetch_account_name_lookup(token):
    """
    AccountId -> Analytics_Customer_Name, sourced from the Zoho Analytics
    "Accounts" view (ZOHO_ANALYTICS_ACCOUNTS_VIEW_ID). AccountId itself
    comes from fetch_zenduit_devices_analytics() above. Identical to the
    other scripts' version.

    Returns an EMPTY lookup (with a warning printed) instead of raising if
    the export fails after retries, so the rest of the daily report still
    gets written - just with Analytics_Customer_Name blank for that run.
    """
    rows = fetch_analytics_view(token, ZOHO_ANALYTICS_ACCOUNTS_VIEW_ID, "Accounts (analytics)")
    if not rows:
        print("⚠️ Accounts (analytics) export returned no data — "
              "Analytics_Customer_Name will be empty for every SIM this run.")
        return pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])

    df_accounts = pd.DataFrame(rows)
    account_id_col = _find_col(df_accounts, ["Id", "AccountId", "Account_Id", "AccountID"])
    account_name_col = _find_col(df_accounts, ["Account Name", "AccountName", "Account_Name", "Name",
                                               "CustomerName", "Customer_Name"])
    print(f"Column match — accounts id: {account_id_col!r} | accounts name: {account_name_col!r}")
    if not (account_id_col and account_name_col):
        print("⚠️ Couldn't confidently identify the id/name columns in the Accounts view — "
              "returning an empty lookup. See columns printed above and tell me the real names.")
        return pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])

    df_lookup = df_accounts[[account_id_col, account_name_col]].rename(
        columns={account_id_col: "AccountId", account_name_col: "Analytics_Customer_Name"}
    )
    df_lookup["AccountId"] = df_lookup["AccountId"].astype(str).str.strip()
    return df_lookup.drop_duplicates(subset=["AccountId"], keep="first")


# ==========================================================
# ZOHO ANALYTICS — WRITE BACK (push the report INTO Analytics)
# ==========================================================
# NEW in this version — the original 1NCE script only READ from Zoho
# Analytics (device/account lookups) and wrote its combined report to a
# local Excel file. That local file can't run on a GitHub Actions runner, so
# this mirrors the Monogoto/Telenor/FloLive scripts' write-back: chunked
# CSV upload with importType=truncateadd on the first chunk and append on
# the rest, staying under Zoho's synchronous 20MB-per-request cap. See
# those scripts' header comments for the three deliberate differences from
# the Geotab ETL reference (separate write credentials, table looked up by
# name and created on demand, CONFIG sent as form data first / query string
# second). The empty-DataFrame guard is important: with truncateadd,
# uploading an empty frame would WIPE the table.
# ==========================================================
ZOHO_TARGET_TABLE_NAME = "OneNCE_daily_report"
ZOHO_MAX_BYTES_PER_IMPORT = 14 * 1024 * 1024   # well under Zoho's 20MB sync cap

ZOHO_WRITE_CLIENT_ID, _ZOHO_W_ID_SRC = _pick_env(
    "ZOHO_CLIENT_ID_UNI", "ZOHO_CLIENT_ID_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_ID", "ZOHO_CLIENT_ID")
ZOHO_WRITE_CLIENT_SECRET, _ZOHO_W_SECRET_SRC = _pick_env(
    "ZOHO_CLIENT_SECRET_UNI", "ZOHO_CLIENT_SECRET_ANALYTICS", "ZOHO_ANALYTICS_CLIENT_SECRET",
    "ZOHO_CLIENT_SECRET")
ZOHO_WRITE_REFRESH_TOKEN, _ZOHO_W_REFRESH_SRC = _pick_env(
    "ZOHO_REFRESH_TOKEN_UNI", "ZOHO_CLIENT_REFRESH_TOKEN_ANALYTICS",
    "ZOHO_ANALYTICS_REFRESH_TOKEN", "ZOHO_REFRESH_TOKEN")


def get_zoho_write_token():
    """
    Access token for WRITING. Prints which env vars supplied it and what
    scope came back, so a read-only token is caught here with a clear
    message instead of as an opaque failure mid-upload.
    """
    srcs = {"client_id": _ZOHO_W_ID_SRC, "client_secret": _ZOHO_W_SECRET_SRC,
            "refresh_token": _ZOHO_W_REFRESH_SRC}
    print(f"Zoho WRITE credentials sourced from env vars: {srcs}")
    missing = [k for k, v in srcs.items() if v is None]
    if missing:
        raise RuntimeError(
            f"No Zoho write credentials found for: {missing}. Set ZOHO_CLIENT_ID_UNI / "
            f"ZOHO_CLIENT_SECRET_UNI / ZOHO_REFRESH_TOKEN_UNI (the same trio the Geotab "
            f"ETL / Monogoto / Telenor / FloLive scripts use to write) in this run "
            f"configuration."
        )
    r = requests.post(
        f"https://{ZOHO_ACCOUNTS_DOMAIN}/oauth/v2/token",
        data={
            "refresh_token": ZOHO_WRITE_REFRESH_TOKEN,
            "client_id": ZOHO_WRITE_CLIENT_ID,
            "client_secret": ZOHO_WRITE_CLIENT_SECRET,
            "grant_type": "refresh_token",
        },
        timeout=30,
    )
    data = r.json()
    if r.status_code != 200 or "access_token" not in data:
        raise RuntimeError(f"Zoho write-token OAuth failed | status={r.status_code} | {data}")
    granted = data.get("scope") or ""
    print(f"Zoho write token acquired. Granted scope: {granted or '(not reported)'}")
    if granted and "ZohoAnalytics.data.create" not in granted \
            and "ZohoAnalytics.data.all" not in granted \
            and "ZohoAnalytics.fullaccess.all" not in granted:
        print(f"⚠️ This token's scope does not include ZohoAnalytics.data.create — the upload "
              f"will be rejected. Regenerate the refresh token with ZohoAnalytics.data.create "
              f"(plus ZohoAnalytics.metadata.read so the table can be looked up by name).")
    return data["access_token"]


def _zoho_write_headers(token):
    return {"Authorization": f"Zoho-oauthtoken {token}", "ZANALYTICS-ORGID": str(ZOHO_ORG_ID)}


def zoho_find_view_id(token, table_name):
    """Resolve a table NAME to its viewId. Returns None if it doesn't exist."""
    url = f"{ZOHO_ANALYTICS_API}/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/views"
    r = requests.get(url, params={"ZANALYTICS-ORGID": str(ZOHO_ORG_ID)},
                     headers=_zoho_write_headers(token), timeout=60)
    if r.status_code != 200:
        print(f"⚠️ Couldn't list Zoho views ({r.status_code}): {r.text[:300]} — "
              f"will attempt to create '{table_name}' as a new table.")
        return None
    views = (r.json().get("data") or {}).get("views") or []
    for v in views:
        if str(v.get("viewName", "")).strip().lower() == table_name.strip().lower():
            print(f"  Found existing Zoho table '{v.get('viewName')}' "
                  f"(viewId={v.get('viewId')}, type={v.get('viewType')})")
            return v.get("viewId")
    print(f"  No existing Zoho table named '{table_name}' — it will be created.")
    return None


def _zoho_post_import(url, config, csv_bytes, token, filename):
    """
    POSTs one CSV chunk. Tries CONFIG as a form field first (the way the
    Geotab ETL does it, proven working in this environment), then falls
    back to CONFIG in the query string (the way the v2 docs specify).
    """
    headers = _zoho_write_headers(token)
    files = {"FILE": (filename, csv_bytes, "text/csv")}
    config_json = json.dumps(config, separators=(",", ":"))

    # Org id rides along in the payload too (form field / query string), in
    # addition to the ZANALYTICS-ORGID header set by _zoho_write_headers.
    org_id = str(ZOHO_ORG_ID)
    attempts = [
        ("CONFIG as form field", {"url": url,
                                  "data": {"CONFIG": config_json,
                                           "ZANALYTICS-ORGID": org_id}}),
        ("CONFIG in query string", {"url": f"{url}?CONFIG={quote(config_json, safe='')}"
                                           f"&ZANALYTICS-ORGID={quote(org_id, safe='')}",
                                    "data": None}),
    ]
    last = None
    for label, kw in attempts:
        r = requests.post(kw["url"], headers=headers, data=kw["data"], files=files, timeout=300)
        if r.status_code == 200:
            return r.json()
        last = f"{label} -> {r.status_code}: {r.text[:400]}"
        print(f"  ⚠️ import attempt via {label} failed ({r.status_code}); "
              f"{'trying next form' if label != attempts[-1][0] else 'no more forms to try'}")
    raise RuntimeError(f"Zoho import failed. Last error: {last}")


def zoho_replace_table(df, table_name, token):
    """
    Replaces the whole table with `df`, chunked to stay under the import
    size cap. First chunk truncates (or creates the table if absent), the
    rest append.
    """
    if df is None or df.empty:
        print("⚠️ DataFrame is empty — SKIPPING the Zoho upload so the existing table "
              "isn't wiped by a truncateadd of nothing.")
        return
    view_id = zoho_find_view_id(token, table_name)
    header_bytes = len(df.iloc[0:0].to_csv(index=False).encode("utf-8"))
    full_bytes = len(df.to_csv(index=False).encode("utf-8"))
    avg_row = max(1, (full_bytes - header_bytes) // max(1, len(df)))
    rows_per_chunk = max(1, (ZOHO_MAX_BYTES_PER_IMPORT - header_bytes) // avg_row)
    total_rows = len(df)
    n_chunks = (total_rows + rows_per_chunk - 1) // rows_per_chunk
    print(f"🔹 Uploading {total_rows} rows ({full_bytes/1024/1024:.2f} MB) to Zoho table "
          f"'{table_name}' in {n_chunks} chunk(s) of ~{rows_per_chunk} rows...")
    sent = 0
    for idx, start in enumerate(range(0, total_rows, rows_per_chunk)):
        chunk = df.iloc[start:start + rows_per_chunk]
        csv_bytes = chunk.to_csv(index=False).encode("utf-8")   # header repeated per chunk
        first = (idx == 0)
        if first and view_id is None:
            url = f"{ZOHO_ANALYTICS_API}/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/data"
            config = {
                "tableName": table_name,
                "fileType": "csv",
                "autoIdentify": "true",
                "onError": "setcolumnempty",
            }
        else:
            target = view_id
            url = f"{ZOHO_ANALYTICS_API}/workspaces/{ZOHO_ANALYTICS_WORKSPACE_ID}/views/{target}/data"
            config = {
                "importType": "truncateadd" if first else "append",
                "fileType": "csv",
                "autoIdentify": "true",
                "onError": "setcolumnempty",
            }
        result = _zoho_post_import(url, config, csv_bytes, token,
                                   f"{table_name.lower()}.csv")
        data = result.get("data") or {}
        summary = data.get("importSummary") or {}
        if view_id is None:
            view_id = data.get("viewId")
            if view_id:
                print(f"  ✅ Created Zoho table '{table_name}' (viewId={view_id})")
            elif n_chunks > 1:
                raise RuntimeError(
                    "Zoho created the table but returned no viewId, so the remaining "
                    f"{n_chunks - 1} chunk(s) can't be appended. Response: {str(result)[:400]}")
        sent += len(chunk)
        print(f"  chunk {idx + 1}/{n_chunks}: sent {len(chunk)} rows "
              f"(Zoho reported {summary.get('successRowCount', summary.get('totalRowCount', '?'))}, "
              f"warnings={summary.get('warnings', 0)}) | cumulative {sent}/{total_rows}")
        if summary.get("importErrors"):
            print(f"    ⚠️ importErrors: {str(summary['importErrors'])[:300]}")
    print(f"✅ Zoho sync complete: {sent} rows loaded into '{table_name}'.")


def prepare_for_zoho(df, day):
    """
    Zoho-friendly copy of the report: stamp the report date, drop
    timezones (Zoho's CSV import chokes on tz-aware values) and flatten
    anything non-scalar.
    """
    out = df.copy()
    out.insert(0, "Report_Date", pd.Timestamp(day).strftime("%Y-%m-%d"))
    for col in out.columns:
        if isinstance(out[col].dtype, pd.DatetimeTZDtype):
            out[col] = out[col].dt.tz_convert("UTC").dt.tz_localize(None)
        elif out[col].dtype == object:
            out[col] = out[col].map(
                lambda v: json.dumps(v) if isinstance(v, (list, dict)) else v)
    return out


# ==========================================================
# MAIN
# ==========================================================
def _print_run_summary(df_base, df_no_customer_in_zenduone):
    unmapped_iccid_count = df_no_customer_in_zenduone.shape[0]
    print(f"📊 ICCIDs without a matching row in the Zenduit Devices (analytics) view: {unmapped_iccid_count}")
    fail_count = int(df_base["Usage_Fetch_Error"].notna().sum())
    print(f"📊 Total 1NCE usage: {pd.to_numeric(df_base['1NCE_MB_Usage'], errors='coerce').sum():,.2f} MB")
    if fail_count:
        print(f"⚠️ {fail_count} SIM(s) failed to return 1NCE usage — see Usage_Fetch_Error column (not counted as 0)")
    print(df_base["SIM_Status"].value_counts(dropna=False))
    print(df_base[ACCOUNT_COLUMN].value_counts(dropna=False))


async def main():
    accounts = _active_1nce_accounts()

    # One token + one SIM list per account. Any account that is configured
    # but fails here stops the run: the Zoho table is replaced wholesale, so
    # loading it without one account's SIMs would silently drop them.
    tokens, frames = {}, []
    for acct in accounts:
        name = acct["name"]
        print(f"🔹 [{name}] Getting 1NCE token...")
        tokens[name] = await get_1nce_token(acct)
        print(f"🔹 [{name}] Fetching all SIMs...")
        df_acct = await fetch_all_sims(acct, tokens[name])
        df_acct[ACCOUNT_COLUMN] = name
        print(f"✅ [{name}] SIMs fetched: {len(df_acct)}")
        if df_acct.empty:
            print(f"⚠️ [{name}] 1NCE returned no SIMs for this account.")
        frames.append(df_acct)
    df_base = pd.concat(frames, ignore_index=True)

    # A SIM should only ever sit on one account. If one shows up on two, keep
    # the first (accounts are in ONE_NCE_ACCOUNTS order) so the merges below
    # can't double its rows.
    dup = df_base["ICCID"].notna() & df_base.duplicated(subset=["ICCID"], keep="first")
    if dup.any():
        print(f"⚠️ {int(dup.sum())} ICCID(s) appear on more than one 1NCE account - keeping "
              f"the first: {df_base.loc[dup, 'ICCID'].head(10).tolist()}")
        df_base = df_base[~dup].reset_index(drop=True)
    print(f"✅ Total SIMs fetched: {len(df_base)} across {len(accounts)} account(s)")

    urls = {a["name"]: a["url"] for a in accounts}
    targets = [(urls[a], tokens[a], i)
               for a, i in zip(df_base[ACCOUNT_COLUMN], df_base["ICCID"]) if i]

    today = datetime.now(timezone.utc).date()
    day = today - timedelta(days=1)

    def zoho_analytics_chain():
        # Wraps both Zoho Analytics steps in try/except as a safety net —
        # even an unexpected error here (auth failure, network blip, etc.)
        # falls back to empty lookups instead of bubbling up and killing
        # the whole script.
        try:
            za_token = get_zoho_analytics_token()
            d_devices = fetch_zenduit_devices_analytics(za_token)
            d_account_name_lookup = fetch_account_name_lookup(za_token)
        except Exception as e:
            print(f"⚠️ Zoho Analytics lookups unavailable this run: {e}")
            d_devices = pd.DataFrame(columns=_ZENDUIT_DEVICE_COLUMNS)
            d_account_name_lookup = pd.DataFrame(columns=["AccountId", "Analytics_Customer_Name"])
        return d_devices, d_account_name_lookup

    print("🔹 Fetching 1NCE usage+plan, and Zoho Analytics device/account data, concurrently...")
    df_sim_data, (df_z_devices, df_account_name_lookup) = await asyncio.gather(
        fetch_all_sim_data(targets, day),
        asyncio.to_thread(zoho_analytics_chain),
    )

    df_base = df_base.merge(df_sim_data, on="ICCID", how="left")
    print(f"✅ Zenduit devices (analytics) fetched: {len(df_z_devices)}")

    # Step 1: 1NCE (ICCID) <-> Zoho Analytics "Zenduit Devices" view, which
    # supplies AccountId, Device_Serial, Zenduit_Data_Plan, CompanyName, and
    # Zenduit_Usage_MB / Zenduit_BillingStatus in one merge.
    # Matched on the first 19 digits of the ICCID (see _iccid_key).
    df_base["ICCID_KEY"] = df_base["ICCID"].map(_iccid_key)
    df_base = df_base.merge(df_z_devices, on="ICCID_KEY", how="left")
    device_keys = set(df_z_devices["ICCID_KEY"].dropna())
    matched = df_base["ICCID_KEY"].isin(device_keys)
    print(f"✅ SIMs matched to a Zenduit device: {int(matched.sum())} of {len(df_base)}")
    df_base["Zenduit_Usage_MB"] = _numeric_fillna(df_base["Zenduit_Usage_MB"])

    # Step 2: now that AccountId is filled in, look up the Account Name
    # from the Zoho Analytics Accounts table by AccountId.
    df_base = df_base.merge(df_account_name_lookup, on="AccountId", how="left")
    print(f"✅ Account Name lookup merged: "
          f"{df_base['Analytics_Customer_Name'].notna().sum()} / {len(df_base)} SIMs matched")

    # A SIM whose usage call failed keeps a BLANK usage, not 0, so a failure
    # can never be read as "used nothing". Usage_Fetch_Error says why.
    usage_failed = df_base["Usage_Fetch_Error"].notna() | df_base["1NCE_MB_Usage"].isna()
    df_base["1NCE_MB_Usage"] = pd.to_numeric(df_base["1NCE_MB_Usage"], errors="coerce")
    df_base.loc[usage_failed & df_base["Usage_Fetch_Error"].isna(), "Usage_Fetch_Error"] = "no usage returned"
    df_base["Zenduit_Data_Plan"] = _numeric_fillna(df_base["Zenduit_Data_Plan"])

    matched = df_base["ICCID_KEY"].isin(device_keys)
    df_no_customer_in_zenduone = df_base[df_base["ICCID"].notna() & ~matched]
    df_base = df_base.drop(columns=["ICCID_KEY"])
    df_no_customer_in_zenduone = df_no_customer_in_zenduone.drop(columns=["ICCID_KEY"])

    # Stop BEFORE the upload when a Zoho lookup came back empty: the upload
    # replaces the whole table, so going ahead would wipe every customer and
    # device name that yesterday's good run stored (this happened on
    # 23 Nov and 23 Dec 2026 while the run still showed green).
    lookup_problems = []
    if df_z_devices.empty:
        lookup_problems.append("Zenduit Devices")
    if df_account_name_lookup.empty:
        lookup_problems.append("Accounts")
    if lookup_problems:
        _print_run_summary(df_base, df_no_customer_in_zenduone)
        raise RuntimeError(
            f"Zoho Analytics lookup returned no rows for: {', '.join(lookup_problems)}. "
            f"Table '{ZOHO_TARGET_TABLE_NAME}' was NOT replaced, so yesterday's data is still there."
        )

    # ===== PUSH THE COMBINED TABLE INTO ZOHO ANALYTICS =====
    # Zoho is now the ONLY output (no Excel), which changes the failure
    # policy: an upload failure is no longer something to shrug off, because
    # nothing else is produced. It is therefore re-raised so the process
    # exits non-zero and the scheduled GitHub Actions run goes RED instead of
    # reporting success while having written nothing.
    print(f"🔹 Pushing base_combined to Zoho Analytics table '{ZOHO_TARGET_TABLE_NAME}'...")
    try:
        df_for_zoho = prepare_for_zoho(df_base, day)
        write_token = get_zoho_write_token()
        zoho_replace_table(df_for_zoho, ZOHO_TARGET_TABLE_NAME, write_token)
    except Exception as e:
        _print_run_summary(df_base, df_no_customer_in_zenduone)
        print(f"❌ Zoho Analytics upload FAILED: {e}")
        raise
    _print_run_summary(df_base, df_no_customer_in_zenduone)

    # The table is loaded either way (the SIM list and device mapping are
    # still valid), but a run where usage is largely missing must not be green.
    failed_share = float(usage_failed.mean()) if len(df_base) else 0.0
    if failed_share > MAX_USAGE_FAILED_SHARE:
        top = df_base.loc[usage_failed, "Usage_Fetch_Error"].astype(str).value_counts().head(3).to_dict()
        raise RuntimeError(
            f"1NCE usage failed for {int(usage_failed.sum())} of {len(df_base)} SIMs "
            f"({failed_share:.0%}); most common errors: {top}. The table was loaded with "
            f"those usage values left blank."
        )


if __name__ == "__main__":
    asyncio.run(main())
