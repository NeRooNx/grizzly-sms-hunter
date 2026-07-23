#!/usr/bin/env python3
"""
grizzly_apple_sms.py
--------------------
Hunt for an Apple SMS verification code on a Turkish virtual number using the
GrizzlySMS service (grizzlysms.com), which speaks the sms-activate compatible
handler_api.php protocol.

Read the module docstring at the bottom ("HOW TO RUN") for PowerShell usage.

The API key is read from the GRIZZLY_API_KEY environment variable and is never
stored in this file.
"""

import os
import sys
import time
import json
import random
import threading
from concurrent.futures import ThreadPoolExecutor, as_completed

import requests

# ---------------------------------------------------------------------------
# CONFIG  (tweak these — they are the only knobs you should normally touch)
# ---------------------------------------------------------------------------

API_URL = "https://api.grizzlysms.com/stubs/handler_api.php"

SERVICE = "wx"          # Apple (was "ot" = other)
COUNTRY = "62"          # Turkey

# Set True to ONLY print balance + the getPricesV3 provider breakdown, then
# exit WITHOUT hunting/buying. Use this when switching SERVICE to a new one:
# run once, read which providers have real in-band stock and at what price,
# then set PROVIDER_IDS / MIN_PRICE / MAX_PRICE and flip this back to False.
PRICES_ONLY = False

# Budget guardrails.
#   MAX_PRICE   -> the most we are willing to pay for ONE number (in $ / rubles
#                  as the account is denominated — GrizzlySMS uses the account
#                  currency; keep it comfortably below your balance).
#   MAX_ATTEMPTS-> hard cap on how many getNumber attempts we fire in total
#                  before giving up, so a bad night can't drain the balance or
#                  loop forever.
# NOTE: maxPrice MUST stay below your account balance, or every request comes
# back NO_BALANCE before stock is even checked. Balance now ~$9.01.
# Price BAND: catch anything from MIN_PRICE to MAX_PRICE, provider-agnostic.
#   MAX_PRICE -> API cap (must stay under balance). 9.0 covers the $8.86 fresh
#                tier but excludes the $10 one.
#   MIN_PRICE -> client-side floor (the API has no minPrice). Numbers caught
#                below this are cancelled/refunded and the hunt continues — this
#                skips the sub-$1 phantom/burned tiers ($0.35/$0.5625/$0.875)
#                while still accepting $1 (311), $3 (415), $8.86 (222), etc.
MIN_PRICE = 0           # 0 = no floor (accept whatever price the provider charges)
MAX_PRICE = 3           # 0 = no cap: omit maxPrice from the request so the
                        # provider charges its real price; your balance is the
                        # only limit. Set a number to re-enable the cap.
MAX_ATTEMPTS = 200

# Provider targeting (getNumberV2 supports these — comma-separated ids like
# "95,311"). This is the real lever within a tight budget: the cheap tiers
# ($0.35 / $0.5625) belong to phantom providers whose "stock" never sells, so
# targeting the providers that actually deliver skips the dead ones entirely.
#   PROVIDER_IDS         -> ONLY buy from these providers (whitelist). Empty = any.
#   EXCEPT_PROVIDER_IDS  -> never buy from these providers (blacklist). Empty = none.
# Provider 222 is the ONLY one with a genuine fresh tier ($8.8604) — the kind
# Apple reliably texts. Whitelisting it ALONE forces that fresh number; if you
# instead list cheap providers (95/311/415), the allocator hands you their $1-3
# recycled numbers first and you never reach 222.
# The API has NO minPrice, and with an empty whitelist it always hands you the
# CHEAPEST stock ($0.50 junk) — a software price-floor can't fix that cleanly
# (a just-bought number can't be cancelled for ~2 min, so it leaks & holds
# balance). So we control price by PROVIDER instead: whitelist the providers
# whose REAL number sits in the $1-9 band.
# BLACKLIST mode: no whitelist, exclude ALL the "usual" providers (none of them
# deliver the Apple SMS, 222 included). So the hunt only bites when a DIFFERENT
# provider shows up — 406, or any brand-new one. Add ids here as the usual list
# changes (check with grizzly_providers.py).
# PRIORITY provider(s): favored on most attempts (PRIORITY_WEIGHT). Confirmed to
# deliver the Apple SMS: 406 (Reddit) and 393 (caught & worked here). The
# fallback still catches other NEW providers in case more appear.
PRIORITY_PROVIDER_IDS = "406,393"

# FALLBACK (used only when the priority is out of stock). Empty whitelist +
# a blacklist of the known-burned providers = "grab any NEW/unknown provider,
# but skip the burned junk that never delivers an SMS". Set PROVIDER_IDS =
# "" and EXCEPT_PROVIDER_IDS = "" if you literally want ANY number as fallback.
PROVIDER_IDS = ""
EXCEPT_PROVIDER_IDS = "95,202,25,12,159,93,96,197,4,222,311,385,415"

# When the MAX_ATTEMPTS budget is exhausted without catching a number, restart
# the hunt automatically instead of giving up (useful for the scarce fresh
# tier: keep probing until stock appears). Set False to stop after one budget.
RESTART_ON_EXHAUST = True
RESTART_PAUSE = 30.0            # seconds to wait before each restart

# BATCH mode: buy AS MANY numbers as your balance allows (instead of catching
# one and cancelling the extras), keep them ALL, then poll them all at once for
# an SMS. You cancel the unused ones yourself from the website (or with
# grizzly_cancel_active.py). Lets you try many numbers in parallel.
#   MAX_NUMBERS -> stop after buying this many (0 = as many as balance/stock allow)
BUY_MULTIPLE = False
MAX_NUMBERS = 0

# Parallelism. GrizzlySMS starts throwing HTTP 429 around 8 concurrent
# requests, so we keep bursts small and sleep between cycles.
BURST = 4                       # requests fired in parallel per cycle
CYCLE_PAUSE = 8.0               # seconds between bursts

# Stock watch: every N cycles, check getPricesV3 for the whitelisted providers
# and announce when they appear in stock (with a beep the moment one shows up).
# The target provider (406) is out of stock on the website and only pops into
# the API briefly, so this tells you when it's actually catchable. 0 = off.
STOCK_WATCH_EVERY = 4

# CONTINUOUS hunting (inspired by ErwannCharlier/GrizzlySmsBot): instead of
# "burst then sleep 8s", run THREADS workers polling getNumber NON-STOP, paced
# by a global rate limiter so we never idle (the scarce 406 window is tiny) yet
# stay under the ~429 ceiling. Used for the single-number hunt (BUY_MULTIPLE off).
CONTINUOUS_HUNT = True
THREADS = 3                     # concurrent workers polling continuously
REQUESTS_PER_SECOND = 1.5       # global cap across all threads. getNumberV2's
                                # limit is low+variable; 1.5/s avoids 429 storms.
                                # A 429 auto-slows ALL workers (global backoff).
STATUS_EVERY = 60               # print a progress line every N requests
# Each attempt = exactly ONE HTTP call (getNumberV2) so REQUESTS_PER_SECOND
# equals the real HTTP rate. The old getNumber V1 fallback doubled calls (429
# storms) and is redundant — leave False unless V2 misbehaves.
USE_V1_FALLBACK = False
# Priority weighting: fraction of attempts that target PRIORITY_PROVIDER_IDS
# (406); the rest go to the fallback filter. Keeps priority WITHOUT a 2nd call.
PRIORITY_WEIGHT = 0.8

# UNATTENDED mode for 24/7 running: never block on the keyboard prompt. On a
# catch it alerts (loud beep + ntfy), holds the number and polls for the SMS up
# to UNATTENDED_HOLD_SECONDS; if no code by then (or the number expires), it
# auto-cancels/refunds and RESUMES hunting on its own. Leave a window open with
# the PC awake. Set False to go back to the interactive Enter/s/q prompt.
UNATTENDED = True
UNATTENDED_HOLD_SECONDS = 900   # 15 min: how long to hold a caught number for you
                                # to enter it in Apple before giving up on it

# ntfy phone push (optional): get the free "ntfy" app, subscribe to a topic you
# invent, and put it here. You'll get a push the instant a number is caught /
# a code arrives — no need to watch the console. Empty = disabled.
NTFY_TOPIC = "grizzlysms"                 # e.g. "grizzly-neroon-9f3a" (make it unguessable)
NTFY_SERVER = "https://ntfy.r0chat.ch"
NTFY_TOKEN = "tk_14txbnh9191swvakpocctslowqh4t"                 # Bearer token for ntfy auth (env: NTFY_TOKEN).
                                # Leave empty for unauthenticated public topics.

# SMS polling.
POLL_INTERVAL = 5.0             # seconds between getStatus checks
SMS_TIMEOUT = 120.0             # seconds to wait before asking what to do

# Network resilience.
HTTP_TIMEOUT = 20               # per-request timeout (seconds)
MAX_HTTP_RETRIES = 5            # retries on 429 / 5xx / network error
BACKOFF_BASE = 2.0              # exponential backoff base (seconds)

# A real browser User-Agent is REQUIRED — the API returns HTTP 403 without it.
USER_AGENT = (
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 "
    "(KHTML, like Gecko) Chrome/124.0.0.0 Safari/537.36"
)

# ---------------------------------------------------------------------------
# Windows beeps (loud, so you can hear it from another room)
# ---------------------------------------------------------------------------
try:
    import winsound

    def beep(pattern="catch"):
        """Play an attention-grabbing beep pattern. No-op if audio fails."""
        try:
            if pattern == "catch":
                for _ in range(3):
                    for freq in (1200, 1600, 2000):
                        winsound.Beep(freq, 180)
                    time.sleep(0.05)
            elif pattern == "code":
                # A distinct, celebratory rising run repeated.
                for _ in range(4):
                    for freq in (1000, 1400, 1800, 2200, 2600):
                        winsound.Beep(freq, 150)
                    time.sleep(0.08)
            else:
                winsound.Beep(1500, 300)
        except Exception:
            pass

except ImportError:  # non-Windows fallback
    def beep(pattern="catch"):
        # Terminal bell; better than nothing off-Windows.
        try:
            sys.stdout.write("\a")
            sys.stdout.flush()
        except Exception:
            pass


# ---------------------------------------------------------------------------
# Small helpers
# ---------------------------------------------------------------------------

def get_api_key():
    key = os.environ.get("GRIZZLY_API_KEY", "").strip()
    if not key:
        print("ERROR: GRIZZLY_API_KEY environment variable is not set.")
        print("In PowerShell:  $env:GRIZZLY_API_KEY = \"your_key_here\"")
        sys.exit(1)
    return key


def banner(text, ch="="):
    line = ch * max(40, len(text) + 4)
    print(line)
    print(text)
    print(line)


class ApiError(Exception):
    """A hard, non-retryable API error (e.g. BAD_KEY) that should stop us."""


class TransientError(Exception):
    """A soft error (429/5xx/network) that the caller may retry."""


# ---------------------------------------------------------------------------
# HTTP layer with automatic backoff/retry — never crashes on network trouble
# ---------------------------------------------------------------------------

_session = requests.Session()
_session.headers.update({"User-Agent": USER_AGENT, "Accept": "*/*"})

# Set by hunt_continuous so api_call can slow EVERY worker down on a 429.
_LIMITER = None


def api_call(api_key, action, extra=None, want_json=False):
    """
    Perform one API call with retry on 429 / 5xx / network errors.

    Returns the raw text (or parsed JSON if want_json=True).
    Raises TransientError only after exhausting retries; raises ApiError for
    hard protocol errors the caller must handle.
    """
    params = {"api_key": api_key, "action": action}
    if extra:
        params.update(extra)

    last_exc = None
    for attempt in range(1, MAX_HTTP_RETRIES + 1):
        try:
            resp = _session.get(API_URL, params=params, timeout=HTTP_TIMEOUT)
        except requests.RequestException as e:
            last_exc = e
            wait = _backoff(attempt)
            print(f"  [net] {action}: {e.__class__.__name__} — retry in {wait:.1f}s "
                  f"({attempt}/{MAX_HTTP_RETRIES})")
            time.sleep(wait)
            continue

        if resp.status_code == 429:
            wait = _backoff(attempt, jitter=True)
            # Slow down EVERY worker, not just this one — a 429 means the whole
            # account is over the limit, so global backoff is what actually helps.
            if _LIMITER is not None:
                _LIMITER.pause(wait)
            if attempt == 1:
                print(f"  [429] rate limited — global backoff {wait:.1f}s "
                      f"(lower REQUESTS_PER_SECOND if frequent)")
            time.sleep(wait)
            continue

        if 500 <= resp.status_code < 600:
            wait = _backoff(attempt)
            print(f"  [{resp.status_code}] {action}: server error — retry in "
                  f"{wait:.1f}s ({attempt}/{MAX_HTTP_RETRIES})")
            time.sleep(wait)
            continue

        if resp.status_code == 403:
            # Should not happen with a UA set, but be explicit.
            raise ApiError("HTTP 403 Forbidden — is the User-Agent header set?")

        if resp.status_code != 200:
            wait = _backoff(attempt)
            print(f"  [{resp.status_code}] {action}: unexpected — retry in "
                  f"{wait:.1f}s ({attempt}/{MAX_HTTP_RETRIES})")
            time.sleep(wait)
            continue

        text = resp.text.strip()

        if want_json:
            try:
                return json.loads(text)
            except json.JSONDecodeError:
                # Some endpoints return a bare status string even when JSON was
                # expected (e.g. an error). Hand the raw text back for parsing.
                return text
        return text

    raise TransientError(f"{action}: exhausted {MAX_HTTP_RETRIES} retries "
                         f"({last_exc})")


def _backoff(attempt, jitter=False):
    wait = BACKOFF_BASE ** attempt
    if jitter:
        wait += random.uniform(0, 1.5)
    return min(wait, 30.0)


# ---------------------------------------------------------------------------
# Balance / pricing
# ---------------------------------------------------------------------------

def get_balance(api_key):
    """Returns balance as float, or None if it can't be parsed."""
    try:
        text = api_call(api_key, "getBalance")
    except (TransientError, ApiError) as e:
        print(f"  could not read balance: {e}")
        return None
    # Format: ACCESS_BALANCE:123.45
    if text.startswith("ACCESS_BALANCE:"):
        try:
            return float(text.split(":", 1)[1])
        except ValueError:
            return None
    if text == "BAD_KEY":
        raise ApiError("BAD_KEY — your GRIZZLY_API_KEY is invalid.")
    print(f"  unexpected balance response: {text!r}")
    return None


def show_prices(api_key):
    """Print the standard getPrices summary for Apple/Turkey."""
    try:
        data = api_call(api_key, "getPrices",
                        {"service": SERVICE, "country": COUNTRY},
                        want_json=True)
    except (TransientError, ApiError) as e:
        print(f"  getPrices failed: {e}")
        return

    if not isinstance(data, dict):
        print(f"  getPrices returned: {data!r}")
        return

    # Structure: { "<country>": { "<service>": {"cost": .., "count": ..} } }
    entry = data.get(COUNTRY, {}).get(SERVICE)
    if not entry:
        print("  getPrices: no Apple/Turkey entry found.")
        return
    print(f"  getPrices  -> cost: {entry.get('cost')}   "
          f"stock: {entry.get('count')}")


def show_prices_v3(api_key):
    """
    Print the per-provider breakdown (getPricesV3). This is the one that tells
    the truth: cheap tiers are often phantom stock, and the expensive tier
    (fresher number ranges) is usually the only stock that actually sells and
    that Apple will send SMS to.
    """
    try:
        data = api_call(api_key, "getPricesV3",
                        {"service": SERVICE, "country": COUNTRY},
                        want_json=True)
    except (TransientError, ApiError) as e:
        print(f"  getPricesV3 failed: {e}")
        return

    if not isinstance(data, dict):
        print(f"  getPricesV3 returned: {data!r}")
        return

    # Structure varies a bit by deployment. GrizzlySMS returns:
    # { "<country>": { "<service>": { "price": .., "count": ..,
    #     "providers": { "<provider_id>": {"count":.., "price":[tiers..],
    #                                       "provider_id":..}, ... } } } }
    node = data.get(COUNTRY, {}).get(SERVICE)
    if node is None:
        # Some responses nest under a different shape — just dump what we got.
        print(f"  getPricesV3 (raw): {json.dumps(data)[:600]}")
        return

    providers = node.get("providers") if isinstance(node, dict) else None
    if providers:
        _show_v3_providers(providers)
        return

    # Older/simpler shapes: flat price->count tiers.
    print("  getPricesV3 per-tier breakdown (price -> stock):")
    tiers = _flatten_v3_tiers(node)
    if not tiers:
        print(f"    (unrecognized shape) {json.dumps(node)[:500]}")
        return
    for price, count in sorted(tiers, key=lambda t: t[0]):
        marker = "  (above MAX_PRICE — will be skipped)" if price > MAX_PRICE else ""
        print(f"    ${price:<8} stock: {count}{marker}")


def _show_v3_providers(providers):
    """
    Print the per-provider breakdown and, crucially, figure out what stock is
    actually *reachable* at our MAX_PRICE. The cheap tiers (e.g. 0.35 / 0.56)
    are usually phantom — plenty of 'stock' but getNumber returns NO_NUMBERS.
    Real stock tends to sit at the expensive tier of a single provider.
    """
    print("  getPricesV3 per-provider breakdown:")
    reachable = []   # (max_price_at_or_below_cap, count, provider_id)
    all_prices = []
    for pid, info in sorted(providers.items(),
                            key=lambda kv: -_to_int(kv[1].get("count"))):
        if not isinstance(info, dict):
            continue
        count = _to_int(info.get("count"))
        prices = info.get("price")
        if isinstance(prices, (int, float)):
            prices = [prices]
        prices = sorted(_to_float(p) for p in (prices or [])
                        if _to_float(p) is not None)
        all_prices.extend(prices)
        # The highest tier at or under MAX_PRICE is what this provider would
        # actually sell us (getNumberV2 fills up to maxPrice). MAX_PRICE 0 = no cap.
        cap = MAX_PRICE if (MAX_PRICE and MAX_PRICE > 0) else float("inf")
        affordable = [p for p in prices if p <= cap]
        # Tiers inside the [MIN_PRICE, cap] band we actually want.
        in_band = [p for p in prices if MIN_PRICE <= p <= cap]
        flag = ""
        if not affordable:
            flag = "  <- all tiers ABOVE MAX_PRICE"
        else:
            reachable.append((max(affordable), count, pid))
        if in_band:
            flag = f"  <- IN BAND (${in_band[0]}..${in_band[-1]})"
        pstr = ", ".join(f"${p}" for p in prices) if prices else "?"
        print(f"    provider {pid:<5} stock: {count:<6} price(s): {pstr}{flag}")

    print()
    # Are we whitelisting specific providers? If so, report only those.
    wl = {p.strip() for p in PROVIDER_IDS.split(",") if p.strip()}
    if wl:
        wl_reach = [(price, count, pid) for price, count, pid in reachable
                    if str(pid) in wl]
        if wl_reach:
            for price, count, pid in wl_reach:
                print(f"  TARGET provider {pid}: reachable at ${price}, "
                      f"{count} in stock -> hunting this now.")
            top = max(price for price, _, _ in wl_reach)
            if top >= 5.0:
                print("  This is the FRESH/expensive tier — the one Apple "
                      "actually texts. Nearly risk-free: no SMS -> refund on "
                      "cancel. Let it run.")
            else:
                print("  NOTE: this is a CHEAP tier — may be phantom/burned and "
                      "get no SMS. If so, target provider 222 ($8.86 fresh).")
        else:
            print(f"  Whitelisted providers ({PROVIDER_IDS}) have NOTHING "
                  f"reachable at MAX_PRICE=${MAX_PRICE} right now. The hunt will "
                  f"keep probing (auto-restart) until stock appears.")
        return

    # No whitelist. If a blacklist is set, we're in "any provider EXCEPT these"
    # mode — report what's left after excluding the blacklisted providers.
    bl = {p.strip() for p in EXCEPT_PROVIDER_IDS.split(",") if p.strip()}
    capstr = f"${MAX_PRICE}" if (MAX_PRICE and MAX_PRICE > 0) else "no cap"
    if bl:
        print(f"  BLACKLIST mode: hunting ANY provider EXCEPT {EXCEPT_PROVIDER_IDS} "
              f"(price floor ${MIN_PRICE}, cap {capstr}).")
        eligible = [(price, count, pid) for price, count, pid in reachable
                    if str(pid) not in bl and price >= MIN_PRICE]
        if eligible:
            print("  Currently in stock and NOT blacklisted (these would be "
                  "caught now):")
            for price, count, pid in sorted(eligible, key=lambda t: -t[0]):
                tag = " (pricier/fresher)" if price >= 5.0 else ""
                print(f"    -> provider {pid}: ${price}, {count} in stock{tag}")
        else:
            print("  Nothing non-blacklisted in stock right now — good: it'll "
                  "keep probing and only bite when a NEW provider (or 406) shows up.")
        return

    # Plain price-band mode (no whitelist, no blacklist).
    band = [(price, count, pid) for price, count, pid in reachable
            if price >= MIN_PRICE]
    print(f"  Price BAND: hunting ${MIN_PRICE}..{capstr} (any provider). "
          f"Sub-${MIN_PRICE} catches are auto-cancelled/refunded.")
    if band:
        for price, count, pid in sorted(band, key=lambda t: -t[0]):
            tag = " (pricier/fresher tier)" if price >= 5.0 else ""
            print(f"    -> provider {pid}: ${price}, {count} in stock{tag}")
    else:
        print(f"  Nothing in-band right now; the hunt will keep probing "
              f"(auto-restart) until stock appears.")


def _flatten_v3_tiers(node):
    """Best-effort extraction of (price, count) pairs from a V3 service node."""
    tiers = []
    if isinstance(node, dict):
        for k, v in node.items():
            # k might be a price string; v a dict with count.
            price = _to_float(k)
            if price is not None and isinstance(v, dict):
                count = v.get("count") or v.get("stock") or v.get("total")
                tiers.append((price, _to_int(count)))
            elif isinstance(v, dict) and ("cost" in v or "price" in v):
                price = _to_float(v.get("cost") or v.get("price"))
                count = v.get("count") or v.get("stock")
                if price is not None:
                    tiers.append((price, _to_int(count)))
    elif isinstance(node, list):
        for v in node:
            if isinstance(v, dict):
                price = _to_float(v.get("cost") or v.get("price"))
                count = v.get("count") or v.get("stock")
                if price is not None:
                    tiers.append((price, _to_int(count)))
    return tiers


def _to_float(x):
    try:
        return float(x)
    except (TypeError, ValueError):
        return None


def _to_int(x):
    try:
        return int(x)
    except (TypeError, ValueError):
        return 0


# ---------------------------------------------------------------------------
# Number acquisition
# ---------------------------------------------------------------------------

# Sentinel results returned by _try_get_number
class Caught:
    def __init__(self, activation_id, phone, cost=None, provider=None):
        self.id = str(activation_id)
        self.phone = str(phone)
        self.cost = cost
        self.provider = provider  # provider id if the API told us

    def __repr__(self):
        return (f"Caught(id={self.id}, phone={self.phone}, cost={self.cost}, "
                f"provider={self.provider})")


def _reject_below_min(api_key, caught):
    """
    Backstop MIN_PRICE floor (the API has no minPrice). If the caught number's
    cost is known and below MIN_PRICE, cancel it (status=8 -> refund) and report
    True so the caller keeps hunting. Unknown cost (V1 path) is accepted.

    NOTE: a just-bought number often can't be cancelled for ~2 min. If the
    cancel isn't confirmed we KEEP it registered so the exit-cleanup (and the
    grizzly_cancel_active.py helper) will release it later, instead of leaking.
    """
    c = _to_float(caught.cost)
    if c is None or c >= MIN_PRICE:
        return False
    print(f"  caught ${caught.cost} number (below MIN_PRICE ${MIN_PRICE}) — "
          f"cancelling/refunding and continuing to hunt.")
    register_active(caught.id)
    res = cancel_number(api_key, caught.id)
    if res and "ACCESS_CANCEL" in str(res).upper():
        unregister_active(caught.id)
    else:
        print(f"    cancel not confirmed ({res}) — too soon (<2 min). Kept "
              f"tracked; it'll be released on exit or by grizzly_cancel_active.py.")
    return True


def _number_params(providers, except_ids):
    """Base params for getNumber(V2) with the given provider white/blacklist."""
    params = {
        "service": SERVICE,
        "country": COUNTRY,
    }
    if MAX_PRICE and MAX_PRICE > 0:
        params["maxPrice"] = MAX_PRICE  # omitted when 0 -> provider's real price
    if providers and providers.strip():
        params["providerIds"] = providers.strip()
    if except_ids and except_ids.strip():
        params["exceptProviderIds"] = except_ids.strip()
    return params


def _request_number(api_key, providers, except_ids):
    """
    One getNumberV2 (JSON) attempt with a getNumber (text) fallback, for the
    given provider filter. Returns a Caught, None (nothing/keep hunting), or
    raises ApiError on a hard error.
    """
    params = _number_params(providers, except_ids)
    # --- V2 (JSON) ---
    try:
        data = api_call(api_key, "getNumberV2", params, want_json=True)
    except TransientError as e:
        print(f"  getNumberV2 transient: {e}")
        data = None

    if isinstance(data, dict):
        act_id = data.get("activationId") or data.get("id")
        phone = data.get("phoneNumber") or data.get("number")
        cost = data.get("activationCost") or data.get("cost")
        # Try every plausible key the API might use for the provider id.
        provider = (data.get("providerId") or data.get("provider_id")
                    or data.get("provider") or data.get("operator")
                    or data.get("activationOperator"))
        if act_id and phone:
            # (Confirmed: getNumberV2 does NOT return the provider id — it must
            # be read from the web purchase history. So caught.provider stays
            # None and provider_label() reports "unknown" for shared prices.)
            caught = Caught(act_id, phone, cost, provider)
            if _reject_below_min(api_key, caught):
                return None
            return caught
    elif isinstance(data, str):
        if _classify_string_result(data) == "hard":
            raise ApiError(f"getNumberV2: {data}")

    if not USE_V1_FALLBACK:
        return None  # one HTTP call per attempt -> stays under the 429 ceiling

    # --- optional V1 fallback (text) ---
    try:
        text = api_call(api_key, "getNumber", params)
    except TransientError as e:
        print(f"  getNumber transient: {e}")
        return None

    if text.startswith("ACCESS_NUMBER:"):
        parts = text.split(":")
        if len(parts) >= 3:
            return Caught(parts[1], parts[2])
    if _classify_string_result(text) == "hard":
        raise ApiError(f"getNumber: {text}")
    return None


def _try_get_number(api_key):
    """
    ONE request per attempt (keeps HTTP rate = REQUESTS_PER_SECOND). Priority is
    handled by WEIGHT: most attempts target PRIORITY_PROVIDER_IDS (406), the rest
    use the fallback PROVIDER_IDS / EXCEPT_PROVIDER_IDS filter. Returns a Caught,
    None, or raises ApiError on a hard error.
    """
    if PRIORITY_PROVIDER_IDS.strip() and random.random() < PRIORITY_WEIGHT:
        return _request_number(api_key, PRIORITY_PROVIDER_IDS, "")
    return _request_number(api_key, PROVIDER_IDS, EXCEPT_PROVIDER_IDS)


def _classify_string_result(text):
    """
    Decide whether a string API result is a soft 'keep hunting' condition or a
    hard stop.

    KEY LESSON: NO_BALANCE is misleading — it usually just means maxPrice
    exceeds the available balance for the currently listed stock, NOT that
    stock exists. So we treat NO_BALANCE exactly like NO_NUMBERS: keep hunting.
    Only genuinely fatal errors stop us.
    """
    t = text.strip().upper()
    soft = {"NO_NUMBERS", "NO_BALANCE", "NO_ACTIVATION"}
    hard = {"BAD_KEY", "ERROR_SQL", "BAD_ACTION", "BAD_SERVICE",
            "WRONG_SERVICE", "BANNED", "ACCOUNT_INACTIVE"}
    if t in soft:
        return "soft"
    if t in hard:
        return "hard"
    # Unknown string -> be conservative and treat as soft (keep hunting) unless
    # it clearly contains BAD_KEY.
    if "BAD_KEY" in t or "BANNED" in t:
        return "hard"
    return "soft"


def cancel_number(api_key, activation_id):
    """setStatus status=8 — cancel/release. Numbers with no SMS are refunded."""
    try:
        res = api_call(api_key, "setStatus",
                       {"id": activation_id, "status": 8})
        return res
    except (TransientError, ApiError) as e:
        print(f"  cancel {activation_id} failed: {e}")
        return None


def complete_number(api_key, activation_id):
    """setStatus status=6 — mark activation finished (code received)."""
    try:
        return api_call(api_key, "setStatus",
                        {"id": activation_id, "status": 6})
    except (TransientError, ApiError) as e:
        print(f"  complete {activation_id} failed: {e}")
        return None


# ---------------------------------------------------------------------------
# Continuous hunting + phone push (ntfy)
# ---------------------------------------------------------------------------

class RateLimiter:
    """Global token spacing: hands out at most `rate` permits/sec across threads."""
    def __init__(self, rate):
        self.interval = (1.0 / rate) if rate and rate > 0 else 0.0
        self._lock = threading.Lock()
        self._next = time.monotonic()

    def wait(self):
        with self._lock:
            now = time.monotonic()
            if self._next < now:
                self._next = now
            delay = self._next - now
            self._next += self.interval
        if delay > 0:
            time.sleep(delay)

    def pause(self, seconds):
        """Push the next-allowed time forward for ALL workers (global backoff)."""
        with self._lock:
            base = max(self._next, time.monotonic())
            self._next = base + seconds


def notify_push(title, message, priority="urgent"):
    """Send an ntfy phone push if NTFY_TOPIC is set. Best-effort, never raises."""
    topic = NTFY_TOPIC.strip()
    if not topic:
        return
    try:
        headers = {"Title": title, "Priority": priority, "Tags": "rotating_light"}
        # Bearer token auth: config constant > env var > unauthenticated.
        token = (NTFY_TOKEN.strip() or
                 os.environ.get("NTFY_TOKEN", "").strip())
        if token:
            headers["Authorization"] = f"Bearer {token}"
        _session.post(
            f"{NTFY_SERVER.rstrip('/')}/{topic}",
            data=message.encode("utf-8"),
            headers=headers,
            timeout=10,
        )
    except Exception as e:
        print(f"  (ntfy push failed: {e})")


def hunt_continuous(api_key):
    """
    Run THREADS workers polling getNumber NON-STOP, paced by a global
    RateLimiter (REQUESTS_PER_SECOND). Returns the first Caught, or raises
    ApiError on a hard error. Extra simultaneous catches are cancelled/refunded.
    """
    global _LIMITER
    limiter = RateLimiter(REQUESTS_PER_SECOND)
    _LIMITER = limiter          # let api_call apply global backoff on 429
    found = threading.Event()
    lock = threading.Lock()
    state = {"caught": None, "error": None, "req": 0, "no": 0}

    def worker():
        while not found.is_set():
            limiter.wait()
            if found.is_set():
                break
            try:
                c = _try_get_number(api_key)
            except ApiError as e:
                with lock:
                    state["error"] = e
                found.set()
                break
            except Exception:
                continue
            with lock:
                state["req"] += 1
                if c is None:
                    state["no"] += 1
                    if state["req"] % STATUS_EVERY == 0:
                        print(f"  ...{state['req']} requests, still hunting "
                              f"{PROVIDER_IDS or ('any but ' + EXCEPT_PROVIDER_IDS)} "
                              f"(no stock yet)")
                    continue
            if isinstance(c, Caught):
                # Atomically pick the winner so simultaneous catches can't both
                # think they won (that leaked a paid, unreported second number).
                with lock:
                    winner = state["caught"] is None
                    if winner:
                        state["caught"] = c
                if winner:
                    found.set()
                else:
                    # Extra simultaneous catch -> cancel/refund it. Track it so a
                    # failed early-cancel still gets cleaned up on exit.
                    register_active(c.id)
                    res = cancel_number(api_key, c.id)
                    if res and "ACCESS_CANCEL" in str(res).upper():
                        unregister_active(c.id)
                    print(f"  (extra simultaneous catch +{c.phone} id {c.id} "
                          f"-> cancelled/refunded)")

    threads = [threading.Thread(target=worker, daemon=True) for _ in range(THREADS)]
    for t in threads:
        t.start()
    while not found.is_set():
        time.sleep(0.2)
    for t in threads:
        t.join(timeout=2)

    if state["error"] is not None:
        raise state["error"]
    return state["caught"]


_last_in_stock = set()  # whitelisted providers seen in stock on the last check


def watch_provider_stock(api_key):
    """
    Check getPricesV3 and announce which whitelisted providers are in stock.
    Beeps the moment a whitelisted provider newly appears — that's the window
    to catch a scarce provider like 406.
    """
    global _last_in_stock
    wl = {p.strip() for p in PROVIDER_IDS.split(",") if p.strip()}
    bl = {p.strip() for p in EXCEPT_PROVIDER_IDS.split(",") if p.strip()}
    if not wl and not bl:
        return
    try:
        data = api_call(api_key, "getPricesV3",
                        {"service": SERVICE, "country": COUNTRY}, want_json=True)
    except (TransientError, ApiError):
        return
    node = data.get(COUNTRY, {}).get(SERVICE) if isinstance(data, dict) else None
    providers = node.get("providers") if isinstance(node, dict) else None
    if not providers:
        return

    now_in = {}
    if wl:
        # Whitelist mode: watch exactly the targeted providers.
        label = f"whitelisted ({PROVIDER_IDS})"
        for pid in wl:
            info = providers.get(str(pid))
            if isinstance(info, dict) and _to_int(info.get("count")) > 0:
                now_in[str(pid)] = (_to_int(info.get("count")), info.get("price"))
    else:
        # Blacklist mode: watch for ANY provider that is NOT blacklisted.
        label = f"any provider NOT in blacklist ({EXCEPT_PROVIDER_IDS})"
        for pid, info in providers.items():
            if str(pid) in bl:
                continue
            if isinstance(info, dict) and _to_int(info.get("count")) > 0:
                now_in[str(pid)] = (_to_int(info.get("count")), info.get("price"))

    # NOTE: getPricesV3 "stock" is often phantom — a provider can be listed here
    # yet getNumberV2 still returns NO_NUMBERS. So this is INFORMATIONAL ONLY and
    # does NOT beep. The beep fires only on a real caught number (see
    # print_caught_number), so a beep always means you actually have a number.
    if now_in:
        parts = ", ".join(f"{pid}={c}@{pr}" for pid, (c, pr) in now_in.items())
        newly = set(now_in) - _last_in_stock
        mark = "  (NEW - trying to buy; may still be phantom)" if newly else ""
        print(f"  [stock] listed (not yet bought) -> {parts}{mark}")
    else:
        print(f"  [stock] {label}: nothing listed right now.")
    _last_in_stock = set(now_in)


def hunt_for_number(api_key, attempts_used):
    """
    Fire parallel bursts of getNumber requests until one is caught or the
    attempt budget runs out.

    Returns (Caught_or_None, attempts_used).
    If a burst catches more than one number, keep the first and immediately
    cancel the rest so we don't pay for duplicates.
    """
    cycle = 0
    while attempts_used < MAX_ATTEMPTS:
        cycle += 1
        this_burst = min(BURST, MAX_ATTEMPTS - attempts_used)
        attempts_used += this_burst
        print(f"\n[cycle {cycle}] firing {this_burst} parallel requests "
              f"(attempts {attempts_used}/{MAX_ATTEMPTS})...")
        if STOCK_WATCH_EVERY and (cycle - 1) % STOCK_WATCH_EVERY == 0:
            watch_provider_stock(api_key)

        catches = []
        hard_error = None

        with ThreadPoolExecutor(max_workers=this_burst) as pool:
            futures = [pool.submit(_try_get_number, api_key)
                       for _ in range(this_burst)]
            for fut in as_completed(futures):
                try:
                    result = fut.result()
                except ApiError as e:
                    hard_error = e
                except Exception as e:  # defensive: never crash the hunt
                    print(f"  worker error: {e}")
                    result = None
                else:
                    if isinstance(result, Caught):
                        catches.append(result)

        if hard_error is not None:
            # Cancel anything we grabbed before bailing out.
            for c in catches:
                cancel_number(api_key, c.id)
            raise hard_error

        if catches:
            keep = catches[0]
            extras = catches[1:]
            if extras:
                print(f"  caught {len(catches)} numbers — keeping one, "
                      f"cancelling {len(extras)} extra(s) to avoid double pay.")
                for c in extras:
                    cancel_number(api_key, c.id)
            return keep, attempts_used

        print(f"  nothing this cycle (NO_NUMBERS / NO_BALANCE). "
              f"sleeping {CYCLE_PAUSE:.0f}s...")
        time.sleep(CYCLE_PAUSE)

    return None, attempts_used


# ---------------------------------------------------------------------------
# BATCH mode: buy many numbers, keep them all, poll them all at once
# ---------------------------------------------------------------------------

def _fire_burst(api_key):
    """Fire BURST parallel getNumber requests. Returns (catches, hard_error)."""
    catches = []
    hard_error = None
    try:
        with ThreadPoolExecutor(max_workers=BURST) as pool:
            futures = [pool.submit(_try_get_number, api_key) for _ in range(BURST)]
            for fut in as_completed(futures):
                try:
                    r = fut.result()
                except ApiError as e:
                    hard_error = e
                except Exception as e:
                    print(f"  worker error: {e}")
                else:
                    if isinstance(r, Caught):
                        catches.append(r)
    except Exception as e:
        print(f"  burst error: {e}")
    return catches, hard_error


def batch_run(api_key):
    """
    Keep buying numbers until the balance is (near) exhausted — never gives up on
    empty bursts — while simultaneously polling EVERY bought number for an Apple
    code. Unused numbers are NOT auto-cancelled: cancel them from the website or
    with grizzly_cancel_active.py. Ctrl+C stops.
    """
    bought = []
    codes = {}            # id -> code (real STATUS_OK)
    expired = set()       # id -> expired/cancelled (no SMS, refunded)
    can_buy = True
    last_bal_check = 0.0
    cheapest = 0.35       # below this you can't buy anything -> stop buying

    print("\nBATCH mode: buying until balance runs out, polling all numbers for "
          "a code.")
    print("Ctrl+C to stop (bought numbers stay active — cancel unused ones from "
          "the web / grizzly_cancel_active.py).\n")

    try:
        while True:
            # ---- BUY phase: keep buying while balance allows ----
            if can_buy and (not MAX_NUMBERS or len(bought) < MAX_NUMBERS):
                now = time.time()
                if now - last_bal_check > 20:      # re-check balance every ~20s
                    last_bal_check = now
                    bal = get_balance(api_key)
                    if bal is not None:
                        print(f"  [balance {bal}]  bought: {len(bought)}  "
                              f"CODES: {len(codes)}  expired/no-SMS: {len(expired)}")
                        if bal < cheapest:
                            print("  balance exhausted — no more buying, now just "
                                  "polling the numbers you have.")
                            can_buy = False
                if can_buy:
                    catches, hard = _fire_burst(api_key)
                    if hard is not None:
                        print(f"  hard API error while buying: {hard} — stop buying.")
                        can_buy = False
                    for c in catches:
                        bought.append(c)
                        local = (c.phone[2:] if c.phone.startswith("90")
                                 else c.phone)
                        print(f"  BOUGHT #{len(bought)}: +{c.phone}  "
                              f"(Apple: +90 {local})  id {c.id}  cost {c.cost}")

            # ---- POLL phase: watch every bought number for a code ----
            for c in bought:
                if c.id in codes or c.id in expired:
                    continue
                try:
                    st = api_call(api_key, "getStatus", {"id": c.id}).strip()
                except (TransientError, ApiError):
                    continue
                if st.startswith("STATUS_OK:"):
                    code = st.split(":", 1)[1].strip()
                    complete_number(api_key, c.id)
                    codes[c.id] = code
                    beep("code")
                    print("\n" + "#" * 52)
                    print(f"  *** REAL CODE on +{c.phone} (id {c.id})  ->  {code} ***")
                    print("#" * 52 + "\n")
                elif st == "STATUS_CANCEL":
                    # The number EXPIRED with no SMS (auto-refunded) or was
                    # cancelled from the web. This is NOT a code.
                    expired.add(c.id)
                    print(f"  number +{c.phone} (id {c.id}) expired/removed — "
                          f"no SMS, refunded. (burned range)")

            # If we've stopped buying and every number is resolved, we're done.
            done_count = len(codes) + len(expired)
            if not can_buy and bought and done_count >= len(bought):
                print("All bought numbers resolved (code or cancelled). Done.")
                break

            time.sleep(POLL_INTERVAL)
    except KeyboardInterrupt:
        print(f"\nStopped. Bought {len(bought)} number(s): {len(codes)} got a "
              f"REAL code, {len(expired)} expired with no SMS. Cancel any still-"
              f"active ones from the web or run grizzly_cancel_active.py.")
        if codes:
            for cid, code in codes.items():
                print(f"    code: id {cid} -> {code}")

    return bought


# ---------------------------------------------------------------------------
# SMS polling
# ---------------------------------------------------------------------------

def poll_for_code(api_key, caught):
    """
    Poll getStatus until the code arrives or SMS_TIMEOUT elapses.

    Returns:
      ("code", "<code>")  -> success
      ("timeout", None)   -> no SMS within SMS_TIMEOUT
      ("cancelled", None) -> activation was cancelled server-side
    """
    deadline = time.time() + SMS_TIMEOUT
    while time.time() < deadline:
        try:
            status = api_call(api_key, "getStatus", {"id": caught.id})
        except (TransientError, ApiError) as e:
            print(f"  getStatus error: {e} — retrying...")
            time.sleep(POLL_INTERVAL)
            continue

        s = status.strip()
        if s.startswith("STATUS_OK:"):
            code = s.split(":", 1)[1].strip()
            return "code", code
        if s.startswith("STATUS_WAIT_RETRY"):
            # A code was seen but Apple asked for another; keep waiting.
            print(f"  {s} (waiting for a fresh code)")
        elif s == "STATUS_CANCEL":
            return "cancelled", None
        elif s == "STATUS_WAIT_CODE":
            remaining = int(deadline - time.time())
            print(f"  waiting for SMS... ({remaining}s left before prompt)")
        else:
            print(f"  status: {s}")

        time.sleep(POLL_INTERVAL)

    return "timeout", None


# ---------------------------------------------------------------------------
# Interactive prompt on timeout
# ---------------------------------------------------------------------------

def ask_on_timeout():
    """
    Returns one of: "wait", "new", "quit".
    Enter = keep waiting, s = cancel + grab a new number, q = quit.
    """
    print()
    banner("NO SMS AFTER 2 MINUTES — what now?", "-")
    print("  [Enter] keep waiting on this number")
    print("  [s]     cancel this number (refunded) and grab a NEW one")
    print("  [q]     quit")
    try:
        choice = input("  > ").strip().lower()
    except (EOFError, KeyboardInterrupt):
        return "quit"
    if choice == "":
        return "wait"
    if choice == "s":
        return "new"
    if choice == "q":
        return "quit"
    print("  (unrecognized — keeping waiting)")
    return "wait"


# ---------------------------------------------------------------------------
# Main orchestration
# ---------------------------------------------------------------------------

def provider_label(caught):
    """Provider id from the API if present; else a UNIQUE-price inference; else
    'unknown' (shared prices like $0.5 can't tell 406 from 311)."""
    if caught.provider:
        return str(caught.provider)
    if caught.cost is not None:
        pid = _infer_provider_from_cost(caught.cost)
        if pid:
            return f"{pid} (inferred from unique price ${caught.cost})"
    return f"unknown (${caught.cost} is shared — check web history for real id)"


def print_caught_number(caught):
    beep("catch")
    prov = provider_label(caught)
    print()
    banner("  NUMBER CAUGHT — TYPE IT INTO APPLE NOW  ", "#")
    # Print it big and unmissable.
    print()
    print(f"        >>>   +{caught.phone}   <<<")
    print()
    print(f"        PROVIDER: {prov}     cost: {caught.cost}     id: {caught.id}")
    if prov.startswith("406"):
        print("        ^ 406 = the good one. If SMS arrives, reuse this provider.")
    elif prov.startswith("311"):
        print("        ^ 311 = often no SMS (burned). 406 is the one to want.")
    print("#" * 44)
    print()


# Price -> provider map for THIS account's Apple/Turkey stock (from getPricesV3).
# Cheap tiers are shared by several phantom providers, so a price only pins the
# provider when it's unique (e.g. 0.875 == provider 95).
# Only prices that are UNIQUE to one provider can be inferred. $0.5 / $0.5625
# are shared by several providers (incl. 311 and 406) so they can NOT be
# inferred from price — those show as "unknown".
_COST_TO_PROVIDER = {
    0.875: "95",
    8.8604: "222",
    10.0: "222",
}


def _infer_provider_from_cost(cost):
    c = _to_float(cost)
    if c is None:
        return None
    for price, pid in _COST_TO_PROVIDER.items():
        if abs(c - price) < 0.01:
            return pid
    return None


def print_code(code):
    beep("code")
    print()
    banner("  SMS CODE RECEIVED  ", "#")
    print()
    print(f"        >>>   {code}   <<<")
    print()
    print("#" * 44)


# ---------------------------------------------------------------------------
# Active-number registry — so Ctrl+C (or any exit) auto-cancels held numbers
# and refunds them, instead of leaking your balance.
# ---------------------------------------------------------------------------
_ACTIVE_LOCK = threading.Lock()
_ACTIVE_IDS = set()      # activation ids currently held/paid but not finished
_API_KEY = None          # set in main(), used by the interrupt handler


def register_active(activation_id):
    with _ACTIVE_LOCK:
        _ACTIVE_IDS.add(str(activation_id))


def unregister_active(activation_id):
    with _ACTIVE_LOCK:
        _ACTIVE_IDS.discard(str(activation_id))


def cancel_all_active(reason=""):
    """Cancel every still-held number (status=8 -> refund if no SMS)."""
    with _ACTIVE_LOCK:
        ids = list(_ACTIVE_IDS)
    if not ids:
        return
    if reason:
        print(f"\n{reason}")
    for aid in ids:
        print(f"  auto-cancelling held number id={aid} (refund if no SMS)...")
        res = cancel_number(_API_KEY, aid)
        print(f"    -> {res}")
        unregister_active(aid)


def main():
    global _API_KEY
    api_key = get_api_key()
    _API_KEY = api_key

    banner(f"GrizzlySMS — service '{SERVICE}' / country '{COUNTRY}' hunter")
    maxp = f"${MAX_PRICE}" if (MAX_PRICE and MAX_PRICE > 0) else "no cap (real price)"
    print(f"Config: MAX_PRICE={maxp}  MAX_ATTEMPTS={MAX_ATTEMPTS}  "
          f"BURST={BURST}  CYCLE_PAUSE={CYCLE_PAUSE}s")
    if PRIORITY_PROVIDER_IDS.strip():
        print(f"        PRIORITY providers (tried first): {PRIORITY_PROVIDER_IDS}")
    if PROVIDER_IDS.strip():
        print(f"        fallback providerIds (whitelist): {PROVIDER_IDS}")
    if EXCEPT_PROVIDER_IDS.strip():
        print(f"        exceptProviderIds (blacklist): {EXCEPT_PROVIDER_IDS}")
    print(f"        SMS_TIMEOUT={SMS_TIMEOUT:.0f}s  POLL_INTERVAL={POLL_INTERVAL:.0f}s")
    print()

    # --- Startup diagnostics ---
    print("Balance & pricing:")
    try:
        bal = get_balance(api_key)
    except ApiError as e:
        print(f"FATAL: {e}")
        sys.exit(1)
    if bal is not None:
        print(f"  balance: {bal}")
        if bal < MAX_PRICE:
            print(f"  WARNING: balance ({bal}) is below MAX_PRICE ({MAX_PRICE}). "
                  f"Expensive/fresh tiers may be unreachable, and NO_BALANCE "
                  f"errors are expected — the script will keep hunting anyway.")
    show_prices(api_key)
    show_prices_v3(api_key)

    if PRICES_ONLY:
        print("\nPRICES_ONLY is True — not hunting. Read the provider breakdown "
              "above, then set PROVIDER_IDS / MIN_PRICE / MAX_PRICE and set "
              "PRICES_ONLY = False to hunt.")
        return

    # --- BATCH mode: buy until balance is 0, poll all bought numbers ---
    if BUY_MULTIPLE:
        batch_run(api_key)
        return

    attempts_used = 0
    restarts = 0
    if CONTINUOUS_HUNT:
        print(f"\nCONTINUOUS hunt: {THREADS} workers @ {REQUESTS_PER_SECOND} req/s "
              f"total, non-stop until a number is caught (Ctrl+C to stop).")
        if NTFY_TOPIC.strip():
            print(f"ntfy push ON -> topic '{NTFY_TOPIC.strip()}' on {NTFY_SERVER}")

    # --- Hunt / poll loop ---
    while True:
        try:
            if CONTINUOUS_HUNT:
                caught = hunt_continuous(api_key)
            else:
                caught, attempts_used = hunt_for_number(api_key, attempts_used)
        except ApiError as e:
            print(f"\nFATAL API error: {e}")
            sys.exit(1)

        if caught is None:
            if RESTART_ON_EXHAUST:
                restarts += 1
                print(f"\nHit MAX_ATTEMPTS ({MAX_ATTEMPTS}) without a catch — "
                      f"restart #{restarts} in {RESTART_PAUSE:.0f}s (Ctrl+C to "
                      f"stop). Fresh stock (provider {PROVIDER_IDS or 'any'}) is "
                      f"scarce; still probing...")
                time.sleep(RESTART_PAUSE)
                attempts_used = 0
                continue
            print(f"\nGave up: hit MAX_ATTEMPTS ({MAX_ATTEMPTS}) without catching "
                  f"a number. Try again later or widen PROVIDER_IDS / MAX_PRICE.")
            break

        register_active(caught.id)  # now on the hook — auto-cancel on Ctrl+C
        notify_push("GRIZZLY NUMBER CAUGHT",
                    f"+{caught.phone} — provider {provider_label(caught)} — "
                    f"enter it in Apple now")
        print_caught_number(caught)

        # Poll for the SMS. In UNATTENDED mode we never block on the keyboard:
        # we hold the number and keep polling until the code arrives, the number
        # expires, or UNATTENDED_HOLD_SECONDS passes — then resume hunting.
        caught_at = time.time()
        keep_number = True
        while keep_number:
            outcome, payload = poll_for_code(api_key, caught)

            if outcome == "code":
                complete_number(api_key, caught.id)
                unregister_active(caught.id)
                notify_push("GRIZZLY CODE RECEIVED", f"Apple code: {payload}")
                print_code(payload)
                print("\nDone. Activation marked complete (status=6).")
                return

            if outcome == "cancelled":
                print("  number expired/cancelled (no SMS, refunded) — resuming "
                      "the hunt.")
                unregister_active(caught.id)
                keep_number = False  # break inner, hunt again
                break

            # outcome == "timeout"
            if UNATTENDED:
                held = time.time() - caught_at
                if held >= UNATTENDED_HOLD_SECONDS:
                    print(f"  (unattended) held {held/60:.0f} min with no SMS — "
                          f"cancelling/refunding and resuming the hunt.")
                    cancel_number(api_key, caught.id)
                    unregister_active(caught.id)
                    keep_number = False
                    break
                print(f"  (unattended) no SMS yet — holding the number and "
                      f"polling ({held/60:.0f}/{UNATTENDED_HOLD_SECONDS/60:.0f} "
                      f"min). Enter it in Apple!")
                continue

            decision = ask_on_timeout()
            if decision == "wait":
                continue
            if decision == "quit":
                print("  quitting — cancelling current number (refund if no SMS).")
                cancel_number(api_key, caught.id)
                unregister_active(caught.id)
                return
            if decision == "new":
                print("  cancelling current number (refunded) and hunting again.")
                cancel_number(api_key, caught.id)
                unregister_active(caught.id)
                keep_number = False
                break

        if attempts_used >= MAX_ATTEMPTS:
            if RESTART_ON_EXHAUST:
                print(f"\nBudget spent after that number — resetting counter and "
                      f"continuing to hunt.")
                attempts_used = 0
                continue
            print(f"\nReached MAX_ATTEMPTS ({MAX_ATTEMPTS}). Stopping.")
            break


if __name__ == "__main__":
    try:
        main()
    except KeyboardInterrupt:
        # Auto-cancel any held number so the balance is refunded. Note: the API
        # may refuse a cancel in the first ~2 min of an activation; if so it
        # stays open and you can run grizzly_cancel_active.py shortly after.
        cancel_all_active("Interrupted by user — cleaning up held numbers...")
        print("Done. If a cancel was refused (too soon after issue), wait ~2 "
              "min and run: py .\\grizzly_cancel_active.py")
        sys.exit(130)
    finally:
        # Belt-and-suspenders: catch any other exit with a number still held.
        cancel_all_active()


# ===========================================================================
# HOW TO RUN (Windows PowerShell)
# ===========================================================================
#
# 1. Install the one dependency:
#        py -m pip install requests
#
# 2. Set your API key for the current PowerShell session (NOT stored in file):
#        $env:GRIZZLY_API_KEY = "your_real_key_here"
#
#    To persist it across sessions (optional):
#        setx GRIZZLY_API_KEY "your_real_key_here"
#    ...then open a NEW PowerShell window so the change takes effect.
#
# 3. (Optional) adjust the budget from the shell without editing the file by
#    editing the constants at the top — MAX_PRICE is the main one.
#
# 4. Run it:
#        py .\grizzly_apple_sms.py
#
#    When a number appears, you'll hear loud beeps and see the number printed
#    big — type it into Apple. The script then polls for the SMS and beeps
#    again with the code. If no SMS arrives in 2 minutes, press Enter to keep
#    waiting, 's' to cancel (refunded) and hunt a fresh number, or 'q' to quit.
#
# TIP: if cheap numbers keep getting no SMS, they're likely "burned" recycled
# ranges Apple refuses. Raise MAX_PRICE toward the expensive tier shown by
# getPricesV3 (fresher ranges) — those actually deliver, and numbers that get
# no SMS are refunded on cancel, so it's nearly risk-free.
# ===========================================================================
