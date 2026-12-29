"""Trade Replicator Hub: central orchestrator.

Routes
------
POST /signal                         ← Watcher EA (main account)
POST /commands/<account_id>/pending  ← Executor EA checkin + fetch commands
POST /commands/<cmd_id>/result       ← Executor EA reports execution result
POST /control/kill                   ← enable kill switch
POST /control/resume                 ← disable kill switch
GET  /status                         ← system health / summary
GET  /reconcile                      ← trigger reconciliation report
GET  /news/status                    ← current news guard state

Run:  python -m hub.main
"""

import csv
import io
import hashlib
import hmac
import json
import logging
import os
import re
import sqlite3
import secrets
import threading
import time
from datetime import datetime, timedelta, timezone
from pathlib import Path
from typing import Optional

def _utcnow():
    """Naive UTC, matching SQLite's datetime('now')."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


from flask import (Flask, Response, jsonify, redirect, request, session)

from . import alerting, database, news_guard, reconciler
from .adapters import mt5_adapter
from . import config as config_module
from .config import (ConfigError, apply_account_override, get_account,
                     get_all_accounts, load_all, resolve_symbol)
from .models import TradeSignal

# ---------------------------------------------------------------------------
# Logging
# ---------------------------------------------------------------------------
logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s %(levelname)-8s %(name)s %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%S",
)
log = logging.getLogger("hub")

# ---------------------------------------------------------------------------
# Kill switch: file-based so any process can read/write it
# ---------------------------------------------------------------------------
KILL_SWITCH_PATH = Path(os.getenv("KILL_SWITCH_PATH", "data/KILL_SWITCH"))


def _kill_switch_active() -> bool:
    return KILL_SWITCH_PATH.exists()


def _enable_kill_switch():
    KILL_SWITCH_PATH.parent.mkdir(parents=True, exist_ok=True)
    KILL_SWITCH_PATH.touch()
    log.critical("KILL SWITCH ENABLED: all new signal execution halted")
    alerting.alert("KILL SWITCH ENABLED: trade replication halted", level="ERROR")


def _disable_kill_switch():
    KILL_SWITCH_PATH.unlink(missing_ok=True)
    log.info("Kill switch cleared: resuming normal operation")
    alerting.alert("Kill switch cleared: trade replication resumed", level="INFO")


# ---------------------------------------------------------------------------
# Signal processing
# ---------------------------------------------------------------------------

# Live picture of the MAIN account's open positions, keyed by position id.
# Seeded by the Watcher's RECONCILE snapshot (which starts with a
# RECONCILE_BEGIN marker that clears it) and kept current by OPEN / CLOSE.
# Previously this was an append-only list that was never cleared, so every
# Watcher restart piled duplicates and long-closed positions into it.
_main_positions: dict = {}
_have_snapshot = threading.Event()   # set once a full Watcher snapshot arrived
_reconcile_lock = threading.Lock()


def _track_main_position(signal: TradeSignal, order_type: str = "MARKET"):
    key = signal.position_id or signal.ticket_id
    if not key or key == "0":
        return
    with _reconcile_lock:
        if signal.event_type in ("OPEN", "RECONCILE"):
            if order_type and order_type != "MARKET":
                return   # a pending order, not a position
            _main_positions[key] = {
                "ticket_id": key,
                "symbol":    signal.symbol,
                "direction": signal.direction,
                "volume":    signal.volume,
            }
        elif signal.event_type == "CLOSE":
            _main_positions.pop(key, None)


_MAIN_LOGIN = os.getenv("MAIN_ACCOUNT_LOGIN", "").strip()


def _signal_login(raw: dict) -> str:
    """The Watcher stamps event_id as '<login>-<time>-<seq>'."""
    return str(raw.get("event_id") or "").split("-", 1)[0]


def _process_signal(raw: dict) -> dict:
    """Normalise, store, and fan-out one signal from the Watcher."""
    # Guard against a feedback loop: if WatcherEA ends up running on a CLONE
    # account (e.g. the terminal was switched to another login with the EA
    # still attached), every copied trade would come back as a "new main
    # trade" and be copied again, forever. Only the configured main login
    # may publish signals.
    if _MAIN_LOGIN:
        login = _signal_login(raw)
        if login != _MAIN_LOGIN:
            log.error("Signal from login %s ignored: only the main account %s may "
                      "publish. Is WatcherEA attached to the wrong account?",
                      login or "?", _MAIN_LOGIN)
            alerting.alert(f"WatcherEA is running on account {login or '?'} instead of "
                           f"the main account {_MAIN_LOGIN}. Its signals are ignored.",
                           level="ERROR")
            # 200 so the Watcher drops it instead of retrying forever.
            return {"status": "wrong_account", "commands": 0}

    # Idempotency. The Watcher retries failed sends, so the same event can
    # legitimately arrive more than once; without this, one network blip
    # becomes a duplicate position on every clone account.
    event_id = raw.get("event_id")
    if event_id:
        existing = database.find_signal_by_event_id(event_id)
        if existing:
            n = database.count_commands_for_signal(existing["id"])
            log.info(
                "Duplicate event_id=%s (already stored as signal %d): "
                "returning cached result, not re-dispatching",
                event_id, existing["id"],
            )
            return {"status": "duplicate", "commands": n}

    if _kill_switch_active():
        log.warning("Kill switch active: signal %s ignored", raw.get("event_type"))
        return {"status": "killed", "commands": 0}

    # Block new opens/pending during an active news window
    event_type = raw.get("event_type", "")
    if event_type in ("OPEN", "PENDING_PLACE"):
        symbol = raw.get("symbol", "")
        if news_guard.is_blocked(symbol):
            status = news_guard.get_status()
            msg = (
                f"News guard blocked {event_type} on {symbol} "
                f"(event: {status['event_name']}, "
                f"currencies: {', '.join(status['affected_currencies'])})"
            )
            log.warning(msg)
            alerting.alert(msg, level="WARN")
            return {"status": "news_blocked", "commands": 0}

    signal = TradeSignal(
        event_type=raw.get("event_type", ""),
        symbol=raw.get("symbol", ""),
        ticket_id=str(raw.get("ticket_id", "")),
        timestamp=raw.get("timestamp", ""),
        direction=raw.get("direction"),
        volume=raw.get("volume"),
        entry_price=raw.get("entry_price"),
        sl=raw.get("sl") or None,
        tp=raw.get("tp") or None,
        order_type=raw.get("order_type", "MARKET"),
        position_id=str(raw.get("position_id", "")) or None,
        close_volume=raw.get("close_volume"),
        close_price=raw.get("close_price"),
        stoplimit_price=raw.get("stoplimit_price"),
    )

    # Ignore zero SL field (MQL5 sends 0.0 when no SL is set)
    if signal.sl == 0.0:
        signal.sl = None
    if signal.tp == 0.0:
        signal.tp = None

    try:
        signal_id = database.insert_signal(raw)
    except sqlite3.IntegrityError:
        # Two identical POSTs raced past the check above; the UNIQUE index
        # on event_id is the authority.
        existing = database.find_signal_by_event_id(event_id) or {}
        n = database.count_commands_for_signal(existing.get("id", -1))
        log.info("Duplicate event_id=%s caught at insert, not re-dispatched", event_id)
        return {"status": "duplicate", "commands": n}

    log.info(
        "Signal %d: %s %s %s ticket=%s",
        signal_id, signal.event_type, signal.symbol,
        signal.direction or "", signal.ticket_id,
    )

    # Handle RECONCILE separately, not fanned out as commands
    if signal.event_type == "RECONCILE_BEGIN":
        with _reconcile_lock:
            _main_positions.clear()
        database.mark_signal_processed(signal_id)
        return {"status": "ok", "commands": 0}
    if signal.event_type == "RECONCILE_END":
        _have_snapshot.set()
        database.mark_signal_processed(signal_id)
        threading.Thread(target=_run_reconcile, daemon=True).start()
        return {"status": "ok", "commands": 0}
    if signal.event_type == "RECONCILE":
        _track_main_position(signal, signal.order_type)
        database.mark_signal_processed(signal_id)
        return {"status": "ok", "commands": 0}

    _track_main_position(signal, signal.order_type)

    accounts = get_all_accounts()
    dispatched = 0

    for account in accounts:
        if not account.enabled:
            continue

        # Refresh state from DB (balance, circuit breaker)
        state = database.get_account_state(account.id)
        if state:
            account.current_balance = state.get("balance")
            account.current_equity  = state.get("equity")
            account.circuit_broken  = bool(state.get("circuit_broken"))

        if account.circuit_broken:
            log.warning(
                "[%s] Circuit broken: skipping signal %d", account.id, signal_id
            )
            continue

        cmd_id = mt5_adapter.dispatch(signal, account, signal_id)

        if cmd_id is not None:
            dispatched += 1

    database.mark_signal_processed(signal_id)
    return {"status": "ok", "commands": dispatched}


# ---------------------------------------------------------------------------
# Background: check daily loss circuit breaker & stale accounts
# ---------------------------------------------------------------------------



def _run_reconcile():
    with _reconcile_lock:
        snapshot = list(_main_positions.values())
    account_ids = [a.id for a in get_all_accounts() if a.enabled]
    # Until the Watcher has sent a full snapshot, an empty map means "don't
    # know", not "main is flat": comparing would flag every clone position.
    if _have_snapshot.is_set():
        reconciler.run_reconciliation(snapshot, account_ids)
    reconciler.check_stale_accounts(account_ids)
    return snapshot




def _background_monitor():
    """Runs in a daemon thread: checks circuit breakers every 30 s."""
    last_reconcile = time.time()
    last_purge = 0.0
    while True:
        time.sleep(30)
        if time.time() - last_reconcile >= _env_int("RECONCILE_EVERY_SECONDS", 300):
            last_reconcile = time.time()
            try:
                _run_reconcile()
            except Exception as exc:
                log.error("Periodic reconcile error: %s", exc)
        if time.time() - last_purge >= 86400:
            last_purge = time.time()
            try:
                database.purge_old_equity_points(_env_int("EQUITY_KEEP_DAYS", 30))
            except Exception as exc:
                log.error("Equity purge error: %s", exc)

        try:
            accounts = get_all_accounts()
            for account in accounts:
                if not account.enabled:
                    continue
                # The daily-loss breaker is meant to last "for the rest of the
                # day". It used to stay tripped forever until reset by hand.
                state = database.get_account_state(account.id) or {}
                if state.get("circuit_broken") and str(
                    state.get("broken_reason") or ""
                ).startswith("Daily loss") and database.is_new_day_since_break(account.id):
                    database.set_circuit_broken(account.id, False, "")
                    log.info("[%s] New trading day: daily circuit breaker cleared", account.id)
                    alerting.alert(
                        f"Account {account.id}: new day, daily-loss circuit breaker cleared",
                        level="INFO",
                    )
                pnl = database.get_daily_pnl(account.id)
                if not pnl:
                    continue
                if pnl["circuit_broken"]:
                    continue
                pnl_pct = pnl.get("current_pnl_pct", 0.0)
                if pnl_pct < -account.daily_loss_limit_pct:
                    database.set_circuit_broken(
                        account.id, True,
                        f"Daily loss limit breached: {pnl_pct:.2f}% of the "
                        f"day's starting equity (limit: -{account.daily_loss_limit_pct}%)",
                    )
                    alerting.alert(
                        f"Account {account.id} circuit-broken: "
                        f"daily loss {pnl_pct:.2f}% exceeds limit "
                        f"{account.daily_loss_limit_pct}%",
                        level="ERROR",
                    )
        except Exception as exc:
            log.error("Background monitor error: %s", exc)


# ---------------------------------------------------------------------------
# Background: retry failed commands
# ---------------------------------------------------------------------------
_MAX_RETRIES = 3
_RETRY_BACKOFF = [15, 60, 300]   # seconds between retry attempts
# How long an Executor may hold a command before we assume it died.
def _env_int(key: str, default: int) -> int:
    """Read on use, so a change from the dashboard applies without a restart."""
    try:
        return int(float(os.getenv(key) or default))
    except (TypeError, ValueError):
        return default


def _sweep_stranded_commands():
    """Recover commands an Executor took but never acknowledged."""
    timeout = _env_int("DISPATCH_TIMEOUT_SECONDS", 120)
    stale = database.fetch_stale_dispatched(timeout)
    for cmd in stale:
        cmd_id  = cmd["id"]
        acct    = cmd["account_id"]
        tries   = cmd["retry_count"]

        if tries >= _MAX_RETRIES:
            msg = (
                f"Command {cmd_id} ({cmd['command_type']}) on {acct} was "
                f"dispatched but never acknowledged after {tries} attempts. "
                f"This trade did NOT copy."
            )
            database.fail_command(cmd_id, "Dispatched but never acknowledged")
            log.error(msg)
            alerting.alert(msg, level="ERROR")
        else:
            database.requeue_command(cmd_id)
            log.warning(
                "[%s] Command %d stranded in DISPATCHED for >%ds: requeued "
                "(attempt %d)", acct, cmd_id, timeout, tries + 1,
            )


# Executor failures that another attempt cannot fix.
_NON_RETRYABLE = (
    "below minimum", "Unknown command", "not found", "10016",  # invalid stops
    "10014",  # invalid volume
    "10019",  # no money
    "10044",  # close-only symbol
    "Insufficient free margin",   # retrying cannot conjure margin
    "min_lot",
)


def _is_retryable(cmd: dict) -> bool:
    result = str(cmd.get("result") or "")
    if any(tag in result for tag in _NON_RETRYABLE):
        return False
    if cmd["command_type"] in ("OPEN", "PENDING_PLACE"):
        # Don't open a copy of a trade the master has already closed.
        try:
            payload = json.loads(cmd["payload"])
        except (TypeError, json.JSONDecodeError):
            return False
        key = str(payload.get("position_id") or payload.get("main_ticket") or "")
        if (cmd["command_type"] == "OPEN" and _have_snapshot.is_set()
                and key not in _main_positions):
            return False
    return True


def _on_command_given_up(cmd: dict):
    """Final failure: stop tracking a clone position that never opened."""
    try:
        payload = json.loads(cmd["payload"])
    except (TypeError, json.JSONDecodeError):
        payload = {}
    key = str(payload.get("position_id") or payload.get("main_ticket") or "")
    if cmd["command_type"] == "OPEN" and key:
        database.mark_clone_position_failed(cmd["account_id"], key)
    msg = (
        f"Command {cmd['id']} ({cmd['command_type']} {payload.get('symbol','')}) on "
        f"{cmd['account_id']} FAILED and will not be retried: {cmd.get('result')}"
    )
    log.error(msg)
    alerting.alert(msg, level="ERROR")


def _background_retry():
    """Re-queue FAILED commands back to PENDING for re-dispatch (MT5 only)."""
    while True:
        time.sleep(20)
        try:
            _sweep_stranded_commands()
        except Exception as exc:
            log.error("Stranded-command sweep error: %s", exc)
        try:
            failed = database.fetch_failed_commands(max_retries=_MAX_RETRIES)
            for cmd in failed:
                account_id = cmd["account_id"]
                count = cmd["retry_count"]
                account = get_account(account_id)
                if not account:
                    continue
                if database.is_circuit_broken(account_id):
                    continue

                backoff = _RETRY_BACKOFF[min(count, len(_RETRY_BACKOFF) - 1)]
                if not database.failed_long_enough(cmd["id"], backoff):
                    continue   # backoff not elapsed yet

                if not _is_retryable(cmd):
                    # Give up now instead of hammering the broker 3 times with
                    # something that cannot succeed.
                    database.exhaust_retries(cmd["id"], _MAX_RETRIES)
                    _on_command_given_up(cmd)
                    continue

                if True:
                    # Only flip rows that are STILL failed: a command cancelled
                    # (or otherwise changed) since the fetch must stay as it is.
                    with database.get_db() as conn:
                        cur = conn.execute(
                            "UPDATE commands SET status='PENDING', "
                            "retry_count=retry_count+1 "
                            "WHERE id=? AND status='FAILED'",
                            (cmd["id"],),
                        )
                    if cur.rowcount == 0:
                        continue
                    log.warning(
                        "[%s] Retrying command %d (attempt %d)",
                        account_id, cmd["id"], count + 1,
                    )
        except Exception as exc:
            log.error("Background retry error: %s", exc)


# ---------------------------------------------------------------------------
# Flask app
# ---------------------------------------------------------------------------

app = Flask(__name__)
# The Executor EA parses JSON with plain string search ("key":"value"), so the
# wire format must stay compact regardless of debug mode.
app.json.compact = True
app.json.sort_keys = False

# Flask answers 404 for /signal/ when the rule is /signal. An EA's URL input is
# typed by a person, so the two spellings have to reach the same handler, not
# just pass the same authentication check.
app.url_map.strict_slashes = False

# The session cookie is what proves a person signed in, so it is signed with a
# key that survives restarts (otherwise every restart signs everyone out) and
# carries the flags that keep other sites from sending it.
def _session_key() -> str:
    """A signing key that outlives a restart, created once and kept in .env.

    Without a stable key every restart would invalidate every session, and
    people would learn to ignore being signed out.
    """
    key = os.getenv("HUB_SECRET_KEY", "").strip()
    if key:
        return key
    key = secrets.token_hex(32)
    try:
        config_module.set_internal("HUB_SECRET_KEY", key)
    except Exception as exc:              # read-only disk: sessions last until restart
        log.warning("Could not store the session key (%s): sessions will end "
                    "when the Hub restarts.", exc)
    return key


app.secret_key = _session_key()
app.config.update(
    SESSION_COOKIE_HTTPONLY=True,     # unreadable from JavaScript
    SESSION_COOKIE_SAMESITE="Strict", # never sent on a cross-site request
    SESSION_COOKIE_NAME="tr_session",
    PERMANENT_SESSION_LIFETIME=timedelta(days=int(os.getenv("HUB_SESSION_DAYS", "7"))),
)

# Shared-secret auth. Loopback callers (EAs and dashboard on the same machine)
# are always allowed; anything else must send the token. Without this, anyone
# who could reach the port could inject trades or flip the kill switch.
_AUTH_TOKEN = os.getenv("HUB_AUTH_TOKEN", "").strip()
_LOOPBACK = {"127.0.0.1", "::1", "localhost"}

# Loopback is not private. Any page the browser loads can POST to
# 127.0.0.1 without ever seeing the reply, which is enough to arm a live
# account or clear the kill switch. Two cheap headers stop that:
#   Origin / Sec-Fetch-Site  : present on every browser request, absent on the
#                              EAs' WebRequest calls, so a cross-site write is
#                              identifiable and refused.
#   Host                     : pinned to names that mean this machine, which
#                              stops DNS rebinding (a hostile domain pointed at
#                              127.0.0.1 so its page becomes same-origin).
_WRITE_METHODS = {"POST", "PUT", "PATCH", "DELETE"}

# Endpoints the EAs call. They authenticate by token or loopback, never by a
# session, so a dashboard password must not lock the copier out of its own Hub.
# Matched exactly: a prefix of "/commands/" would also have exempted
# /commands/ack-all and /commands/<id>/ack, which are things a person does.
_EA_ROUTES = re.compile(
    r"^/(signal|commands/[A-Za-z0-9_-]+/pending|commands/\d+/result)$")
# Reachable without being signed in, so there is a way to sign in at all.
_OPEN_PATHS = ("/auth/", "/favicon.ico")
# The sign-in form is a real HTML form, so it posts as a form. Nothing else may.
_FORM_ROUTES = {"/auth/login", "/auth/logout"}
_ALLOWED_HOSTS = {h.strip().lower() for h in
                  os.getenv("HUB_ALLOWED_HOSTS", "").split(",") if h.strip()}
# Bodies are small JSON documents; anything larger is a mistake or an attack.
_MAX_BODY = int(os.getenv("HUB_MAX_BODY_BYTES", "262144"))

# Requests per address per minute. An Executor polls a few times a second at
# worst; a loop hammering the Hub looks nothing like that.
_RATE_LIMIT = int(os.getenv("HUB_RATE_LIMIT_PER_MIN", "900"))
_rate: dict = {}
_rate_lock = threading.Lock()


def _rate_limited(addr: str) -> bool:
    if _RATE_LIMIT <= 0:
        return False
    now = time.time()
    with _rate_lock:
        hits = [t for t in _rate.get(addr, []) if now - t < 60]
        if len(hits) >= _RATE_LIMIT:
            _rate[addr] = hits
            return True
        hits.append(now)
        _rate[addr] = hits
        return False


# ---------------------------------------------------------------------------
# Who is allowed to drive the dashboard
# ---------------------------------------------------------------------------
# A password is optional: on a laptop the machine itself is the boundary. Once
# one is set, every dashboard route needs a signed session cookie, and the EA
# endpoints keep working on their token so the copier never locks itself out.
_PW_HASH_KEY = "HUB_PASSWORD_HASH"
_SCRYPT = dict(n=16384, r=8, p=1, dklen=32)


def _password_is_set() -> bool:
    return bool(os.getenv(_PW_HASH_KEY, "").strip())


def _hash_password(password: str, salt: bytes = b"") -> str:
    salt = salt or secrets.token_bytes(16)
    dk = hashlib.scrypt(password.encode("utf-8"), salt=salt, **_SCRYPT)
    return "scrypt$" + salt.hex() + "$" + dk.hex()


def _password_matches(password: str) -> bool:
    stored = os.getenv(_PW_HASH_KEY, "").strip()
    try:
        scheme, salt_hex, want = stored.split("$")
        if scheme != "scrypt":
            return False
        got = hashlib.scrypt(password.encode("utf-8"),
                             salt=bytes.fromhex(salt_hex), **_SCRYPT)
        return hmac.compare_digest(got.hex(), want)
    except (ValueError, AttributeError):
        return False


def _signed_in() -> bool:
    return bool(session.get("signed_in"))


def _host_allowed(host_header: str) -> bool:
    """True when the Host header names this machine, or an allowed name."""
    host = (host_header or "").strip().lower()
    if host.startswith("["):                       # [::1]:5001, an IPv6 literal
        host = host[1:host.find("]")] if "]" in host else host[1:]
    else:
        host = host.split(":")[0]
    if not host:
        return False
    if host in _LOOPBACK or host.endswith(".localhost"):
        return True
    return host in _ALLOWED_HOSTS


def _cross_site_write(req) -> bool:
    """True when a browser is making this write from another site."""
    if req.method not in _WRITE_METHODS:
        return False
    # Chrome, Firefox and Safari all send this, and no HTTP client the Hub
    # talks to does. "none" means the user typed the address.
    fetch_site = (req.headers.get("Sec-Fetch-Site") or "").lower()
    if fetch_site and fetch_site not in ("same-origin", "none"):
        return True
    origin = (req.headers.get("Origin") or "").strip()
    if origin and origin.rstrip("/") != req.host_url.rstrip("/"):
        return True
    return False


def _is_ea_path(path: str) -> bool:
    # A trailing slash is the easiest thing in the world to leave on the end of
    # a URL typed into an EA input box, and it used to put the request outside
    # this exemption, where the dashboard password answered 401. The EA then
    # retried, gave up, and reported the clones out of sync. Treat /signal/ and
    # /signal as the same endpoint.
    path = (path or "").rstrip("/") or "/"
    return bool(_EA_ROUTES.match(path))


@app.before_request
def _check_request():
    # These run before authentication, because they are what makes the
    # loopback exemption below safe to keep.
    if not _host_allowed(request.headers.get("Host", "")):
        log.warning("Refused a request for Host %r from %s",
                    request.headers.get("Host"), request.remote_addr)
        return jsonify({"error": "host not allowed"}), 400

    if (request.method in _WRITE_METHODS
            and request.path not in _FORM_ROUTES
            and not (request.content_type or "").startswith("application/json")):
        # Not a judgement about the sender: a browser physically cannot send
        # this content type to another origin without asking permission first,
        # so requiring it does not depend on any header being volunteered.
        log.warning("Refused %s %s with content type %r from %s",
                    request.method, request.path, request.content_type,
                    request.remote_addr)
        return jsonify({"error": "application/json required"}), 415

    if _cross_site_write(request):
        log.warning("Refused a cross-site %s %s from %s (origin %r)",
                    request.method, request.path, request.remote_addr,
                    request.headers.get("Origin"))
        return jsonify({"error": "cross-site request refused"}), 403

    length = request.content_length or 0
    if length > _MAX_BODY:
        return jsonify({"error": "request too large"}), 413

    if _rate_limited(request.remote_addr):
        return jsonify({"error": "too many requests"}), 429

    # A dashboard password, once set, guards everything a person can reach.
    if (_password_is_set() and not _signed_in()
            and not _is_ea_path(request.path)
            and not any(request.path.startswith(p) for p in _OPEN_PATHS)):
        if request.path == "/" and request.method == "GET":
            return _login_page()
        token = request.headers.get("X-Hub-Token") or request.args.get("token") or ""
        if not (_AUTH_TOKEN and hmac.compare_digest(token, _AUTH_TOKEN)):
            return jsonify({"error": "sign in required"}), 401

    if not _AUTH_TOKEN:
        return None
    if request.remote_addr in _LOOPBACK and not os.getenv("HUB_AUTH_LOOPBACK_TOO"):
        return None
    supplied = request.headers.get("X-Hub-Token") or ""
    if not supplied and request.args.get("token"):
        # Allowed only to open the dashboard the first time, which is the one
        # moment there is nowhere else to put it. The page then keeps it and
        # sends it as a header; anywhere else it is refused.
        if request.path == "/" and request.method == "GET":
            supplied = request.args["token"]
        else:
            return jsonify({"error": "send the token as the X-Hub-Token header"}), 401
    # Constant time, so the token cannot be guessed a character at a time.
    if not hmac.compare_digest(supplied, _AUTH_TOKEN):
        _note_auth_failure(request.remote_addr)
        return jsonify({"error": "unauthorized"}), 401
    return None


# A token is 32 hex characters; a few hundred wrong guesses a minute would
# still take forever, but a locked door is cheaper than arithmetic.
_auth_failures: dict = {}
_auth_lock = threading.Lock()


# Ten tries, then a quarter of an hour. Guessing a ten-character password at
# forty attempts an hour is not a plan, and scrypt makes each try cost CPU, so
# this also stops the sign-in form from being used to burn the machine down.
_LOGIN_TRIES = int(os.getenv("HUB_LOGIN_TRIES", "10"))
_LOGIN_LOCK_SECONDS = int(os.getenv("HUB_LOGIN_LOCK_SECONDS", "900"))


def _login_backoff(addr: str) -> int:
    """Seconds this address must wait, or 0 if it may try now."""
    now = time.time()
    with _auth_lock:
        hits = [t for t in _auth_failures.get(addr, []) if now - t < _LOGIN_LOCK_SECONDS]
        _auth_failures[addr] = hits
        if len(hits) < _LOGIN_TRIES:
            return 0
        return int(_LOGIN_LOCK_SECONDS - (now - hits[-_LOGIN_TRIES]))


def _clear_auth_failures(addr: str):
    with _auth_lock:
        _auth_failures.pop(addr, None)


def _note_auth_failure(addr: str):
    now = time.time()
    with _auth_lock:
        hits = [t for t in _auth_failures.get(addr, []) if now - t < 300]
        hits.append(now)
        _auth_failures[addr] = hits
        if len(hits) == 10:
            log.error("10 failed authentications from %s in 5 minutes", addr)
            alerting.alert(f"Repeated failed authentication from {addr}",
                           level="ERROR")


@app.route("/signal", methods=["POST"])
def receive_signal():
    raw = request.get_json(force=True, silent=True)
    if not raw:
        return jsonify({"error": "Invalid JSON"}), 400

    event_type = raw.get("event_type", "")
    if not event_type:
        return jsonify({"error": "event_type required"}), 400

    try:
        result = _process_signal(raw)
        return jsonify(result), 200
    except Exception as exc:
        log.exception("Error processing signal")
        return jsonify({"error": str(exc)}), 500


@app.route("/commands/<account_id>/pending", methods=["POST"])
def get_pending_commands(account_id: str):
    """Executor EA calls this to check in (reports balance) and receive commands."""
    body = request.get_json(force=True, silent=True) or {}
    balance = body.get("balance")
    equity  = body.get("equity")

    account = get_account(account_id)
    if not account:
        return jsonify({"error": f"Unknown account: {account_id}"}), 404

    # The Executor must be on the login configured for this account id, and
    # never on the main account (it would trade the account being copied).
    login = str(body.get("login") or "")
    expected = account.login
    if login and ((expected and login != expected) or (_MAIN_LOGIN and login == _MAIN_LOGIN)):
        log.error("[%s] Executor checked in from login %s (expected %s): refused",
                  account_id, login, expected or "not the main account")
        return jsonify([]), 200

    if balance is not None and equity is not None:
        database.upsert_account_state(
            account_id, float(balance), float(equity),
            body.get("currency"),
            dry_run=body.get("dry_run"),
            ea_version=body.get("ea_version"),
            server_offset_min=body.get("server_offset_min"),
        )
        database.record_equity_point(account_id, float(balance), float(equity))

    if database.is_circuit_broken(account_id):
        return jsonify([]), 200  # No commands for circuit-broken accounts

    if _kill_switch_active():
        return jsonify([]), 200

    commands = database.fetch_pending_commands(account_id)

    # Parse payload JSON strings back to dicts
    result = []
    for cmd in commands:
        entry = {
            "id":           cmd["id"],
            "type":         cmd["command_type"],
            "fallback_sized": bool(cmd.get("fallback_sized")),
        }
        try:
            entry.update(json.loads(cmd["payload"]))
        except (json.JSONDecodeError, TypeError):
            pass
        # Balance may have been unknown when the signal arrived (Executor not
        # yet checked in). It is known now: this very request carried it.
        if entry.get("risk_amount") is None and "sl_pips" in entry and balance:
            entry["risk_amount"] = float(balance) * account.risk_pct / 100.0
        result.append(entry)

    if result:
        log.info(
            "[%s] Dispatching %d command(s)", account_id, len(result)
        )

    return jsonify(result), 200


@app.route("/commands/<int:cmd_id>/result", methods=["POST"])
def command_result(cmd_id: int):
    """Executor EA reports execution outcome."""
    body = request.get_json(force=True, silent=True) or {}
    status       = body.get("status", "FAILED")
    clone_ticket = body.get("clone_ticket", "")
    account_id   = body.get("account_id", "")
    message      = body.get("message", "")
    # Actual lots the Executor filled. Previously never reported, which left
    # clone_positions.volume at 0 and broke every proportional partial close.
    filled_volume = body.get("volume")
    try:
        filled_volume = float(filled_volume) if filled_volume is not None else None
    except (TypeError, ValueError):
        filled_volume = None

    # A SYMBOL_CHECK carries no trade: its answer is a map of symbol to whether
    # the broker offers it, which the account card reads.
    if body.get("symbols") is not None and account_id:
        database.record_symbol_check(account_id, body.get("symbols") or {})

    database.update_command_result(cmd_id, status, clone_ticket or None, message)

    # Bookkeeping must not depend on the Executor echoing a ticket back. An
    # older EA, or a close of a position the broker had already taken out, can
    # report success with no ticket at all; the trade still happened, and a
    # copy left marked OPEN here would leak into the drift report and keep
    # counting against the concurrent-risk cap forever.
    if status == "SUCCESS" and account_id and not clone_ticket:
        log.warning("[%s] Command %d succeeded without a clone ticket. "
                    "Recording it from the command itself. Update ExecutorEA.",
                    account_id, cmd_id)

    if status == "SUCCESS" and account_id:
        # Update clone position tracking with the assigned ticket
        with database.get_db() as conn:
            cmd_row = conn.execute(
                "SELECT * FROM commands WHERE id=?", (cmd_id,)
            ).fetchone()
            if cmd_row:
                try:
                    payload = json.loads(cmd_row["payload"])
                    # position_id is the key clone_positions is stored under;
                    # main_ticket on an OPEN is the DEAL ticket, a different
                    # number, which used to create a second orphan row.
                    main_ticket = payload.get("position_id") or payload.get("main_ticket")
                    if main_ticket and cmd_row["command_type"] == "OPEN":
                        database.upsert_clone_position(
                            account_id=account_id,
                            main_ticket=main_ticket,
                            clone_ticket=clone_ticket,
                            symbol=payload.get("symbol", ""),
                            direction=payload.get("direction", ""),
                            # The command payload always carries volume=0 (the
                            # Executor sizes the trade itself), so the reported
                            # fill is the only real source for this.
                            volume=filled_volume or 0,
                            main_volume=payload.get("main_volume"),
                            entry_price=payload.get("entry_price"),
                            sl=payload.get("sl"),
                            tp=payload.get("tp"),
                        )
                        if not filled_volume:
                            log.warning(
                                "[%s] OPEN %s succeeded but reported no fill "
                                "volume: partial closes on this position "
                                "cannot be sized. Update ExecutorEA.",
                                account_id, main_ticket,
                            )
                    elif cmd_row["command_type"] == "PARTIAL_CLOSE" and main_ticket:
                        closed = filled_volume or payload.get("close_volume") or 0
                        if closed:
                            database.record_trade(account_id, cmd_id, payload, body,
                                                  partial=True)
                            database.reduce_clone_volume(
                                account_id, main_ticket, float(closed)
                            )
                    elif cmd_row["command_type"] == "CLOSE" and main_ticket:
                        database.record_trade(account_id, cmd_id, payload, body)
                        database.close_clone_position(account_id, main_ticket)
                    elif cmd_row["command_type"] == "MODIFY_SLTP" and main_ticket:
                        # Keep clone_positions SL/TP current so news guard sees live values
                        database.update_clone_position_sltp(
                            account_id=account_id,
                            main_ticket=main_ticket,
                            sl=payload.get("sl"),
                            tp=payload.get("tp"),
                        )
                except Exception as exc:
                    log.error("Position tracking update failed: %s", exc)

    if status == "FAILED":
        log.error(
            "Command %d FAILED on account %s: %s", cmd_id, account_id, message
        )
        retry_count = 0
        with database.get_db() as conn:
            row = conn.execute(
                "SELECT retry_count FROM commands WHERE id=?", (cmd_id,)
            ).fetchone()
            if row:
                retry_count = row["retry_count"]

        if retry_count >= _MAX_RETRIES:
            with database.get_db() as conn:
                row = conn.execute("SELECT * FROM commands WHERE id=?", (cmd_id,)).fetchone()
            if row:
                _on_command_given_up(dict(row))

    return jsonify({"ok": True}), 200


@app.route("/control/kill", methods=["POST"])
def kill():
    database.audit("kill switch on", address=request.remote_addr)
    _enable_kill_switch()
    return jsonify({"kill_switch": True}), 200


@app.route("/control/resume", methods=["POST"])
def resume():
    database.audit("kill switch off", address=request.remote_addr)
    _disable_kill_switch()
    return jsonify({"kill_switch": False}), 200


@app.route("/status", methods=["GET"])
def status():
    accounts = get_all_accounts()
    account_states = []
    for a in accounts:
        state = database.get_account_state(a.id) or {}
        pnl   = database.get_daily_pnl(a.id) or {}
        account_states.append({
            "id":             a.id,
            "platform":       a.platform.value,
            "enabled":        a.enabled,
            "inverse":        a.inverse,
            "risk_pct":       a.risk_pct,
            "daily_loss_limit_pct": a.daily_loss_limit_pct,
            "balance":        state.get("balance"),
            "currency":       state.get("currency"),
            "dry_run":        (None if state.get("dry_run") is None
                               else bool(state.get("dry_run"))),
            "ea_version":     state.get("ea_version"),
            "equity_open":    (None if state.get("equity") is None
                               or state.get("balance") is None
                               else round(state["equity"] - state["balance"], 2)),
            "equity":         state.get("equity"),
            "last_seen":      state.get("last_seen"),
            "circuit_broken": bool(state.get("circuit_broken")),
            "broken_reason":  state.get("broken_reason"),
            "daily_pnl_pct":  pnl.get("current_pnl_pct"),
            "live":           a.live,
            "armed":          database.armed_state(a.id)["armed"] if a.live else None,
            "trading_day":    database.trading_day(a.id),
        })

    health = database.get_copy_health()
    for entry in account_states:
        entry["health"] = health.get(entry["id"])

    recent_signals  = database.get_recent_signals(10)
    recent_commands = database.get_recent_commands(20)

    return jsonify({
        "kill_switch": _kill_switch_active(),
        "accounts":    account_states,
        "recent_signals":  recent_signals,
        "recent_commands": recent_commands,
    }), 200


@app.route("/accounts", methods=["GET"])
def list_accounts():
    """Config as stored, for the account editor. Secrets are never returned."""
    raw = {}
    for acct_id, cfg in config_module.all_accounts_raw().items():
        raw[acct_id] = dict(cfg)
    main_login = config_module.get_main_login()
    return jsonify({
        "accounts": raw,
        "main": {
            "login": main_login,
            "configured": bool(main_login),
            # The main account runs WatcherEA, which posts signals rather than
            # checking in, so its presence is judged by its last signal.
            "last_signal": (database.get_recent_signals(1) or [{}])[0].get("received_at"),
        },
        "kill_switch": _kill_switch_active(),
    }), 200


@app.route("/accounts", methods=["POST"])
def create_account():
    body = request.get_json(force=True, silent=True) or {}
    account_id = str(body.pop("id", "")).strip().lower()
    try:
        cfg = config_module.save_account(account_id, body)
    except ConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    database.audit("account added", target=account_id,
                   detail="login " + str(cfg.get("login", "")) +
                          (", LIVE" if cfg.get("live") else ""),
                   address=request.remote_addr)
    log.info("Account %s added from the dashboard", account_id)
    return jsonify({"ok": True, "id": account_id, "config": cfg}), 201


@app.route("/accounts/<account_id>", methods=["PUT"])
def update_account(account_id: str):
    body = request.get_json(force=True, silent=True) or {}
    body.pop("id", None)
    if not config_module.get_account_raw(account_id):
        return jsonify({"error": f"Unknown account: {account_id}"}), 404
    try:
        cfg = config_module.save_account(account_id, body)
    except ConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    database.audit("account edited", target=account_id,
                   detail="login " + str(cfg.get("login", "")) +
                          (", LIVE" if cfg.get("live") else ""),
                   address=request.remote_addr)
    log.info("Account %s edited from the dashboard", account_id)
    return jsonify({"ok": True, "id": account_id, "config": cfg}), 200


@app.route("/accounts/<account_id>", methods=["DELETE"])
def remove_account(account_id: str):
    if not config_module.get_account_raw(account_id):
        return jsonify({"error": f"Unknown account: {account_id}"}), 404
    # Removing an account with copies open would leave them untracked and
    # unmanaged on the broker. Pausing is almost always what is meant.
    open_positions = database.get_open_clone_positions(account_id)
    if open_positions and not request.args.get("force"):
        return jsonify({
            "error": f"{account_id} still has {len(open_positions)} open "
                     f"position(s). Close them, or pause the account instead.",
            "open_positions": len(open_positions),
        }), 409
    try:
        config_module.delete_account(account_id)
    except ConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    database.audit("account removed", target=account_id, address=request.remote_addr)
    log.warning("Account %s removed from the dashboard", account_id)
    return jsonify({"ok": True, "id": account_id}), 200


@app.route("/main-account", methods=["PATCH"])
def set_main_account():
    body = request.get_json(force=True, silent=True) or {}
    try:
        login = config_module.set_main_login(body.get("login", ""))
    except ConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    global _MAIN_LOGIN
    _MAIN_LOGIN = login
    with _reconcile_lock:
        _main_positions.clear()        # the old account's positions are not ours
    _have_snapshot.clear()
    database.audit("main account set", target=login or "(none)",
                   address=request.remote_addr)
    log.warning("Main account login set to %s from the dashboard", login or "(none)")
    return jsonify({"ok": True, "login": login}), 200


@app.route("/settings", methods=["GET"])
def get_settings_route():
    return jsonify({"settings": config_module.get_settings()}), 200


@app.route("/settings", methods=["PATCH"])
def patch_settings():
    body = request.get_json(force=True, silent=True) or {}
    try:
        changed = config_module.set_settings(body)
    except ConfigError as exc:
        return jsonify({"error": str(exc)}), 400
    needs_restart = [k for k in changed if not config_module.SETTINGS[k]["live"]]
    database.audit("settings changed", detail=", ".join(changed),
                   address=request.remote_addr)
    log.info("Settings changed from the dashboard: %s", ", ".join(changed))
    return jsonify({"ok": True, "changed": changed,
                    "needs_restart": needs_restart}), 200


@app.route("/accounts/<account_id>/check", methods=["GET"])
def check_account(account_id: str):
    """Is an Executor actually there, on the right login, and trading?

    Adding an account should end with proof rather than hope, so this reports
    what the Hub has actually heard from that account.
    """
    account = get_account(account_id)
    if not account:
        return jsonify({"error": f"Unknown account: {account_id}"}), 404

    state = database.get_account_state(account_id) or {}
    last_seen = state.get("last_seen")
    seconds = None
    if last_seen:
        try:
            seconds = max(0.0, (_utcnow() - datetime.strptime(
                last_seen, "%Y-%m-%d %H:%M:%S")).total_seconds())
        except (ValueError, TypeError):
            seconds = None

    checked_in = seconds is not None and seconds < 120
    health = database.get_copy_health().get(account_id, {})
    problems = []
    if not last_seen:
        problems.append("No Executor has ever checked in for this account. "
                        "Attach ExecutorEA with InpAccountID = " + account_id + ".")
    elif not checked_in:
        problems.append(f"Last check-in was {int(seconds)}s ago. The terminal is "
                        f"closed, offline, or Algo Trading is off.")
    if state.get("dry_run"):
        problems.append("Dry run is on: commands are logged, no orders are placed.")
    if not account.enabled:
        problems.append("Copying is paused for this account in the dashboard.")
    if state.get("circuit_broken"):
        problems.append("The circuit breaker has tripped: " +
                        str(state.get("broken_reason") or ""))
    if _kill_switch_active():
        problems.append("The kill switch is on, so no account is being copied to.")
    if health.get("failed"):
        problems.append(f"{health['failed']} command(s) failed in the last 7 days.")
    armed = database.armed_state(account_id)
    if account.live and not armed["armed"]:
        problems.append("This account is marked live and is not armed, so "
                        "nothing will be copied to it today.")

    symbols = database.get_symbol_check(account_id)
    missing = [s for s, ok in (symbols.get("symbols") or {}).items() if not ok]
    if missing:
        problems.append("Symbols the broker does not offer under these names: "
                        + ", ".join(sorted(missing)))

    return jsonify({
        "account_id":     account_id,
        "ok":             checked_in and not problems,
        "live":           account.live,
        "armed":          armed["armed"],
        "armed_at":       armed["armed_at"],
        "server_offset_min": state.get("server_offset_min"),
        "trading_day":    database.trading_day(account_id),
        "symbol_check":   symbols,
        "checked_in":     checked_in,
        "seconds_ago":    None if seconds is None else int(seconds),
        "expected_login": account.login,
        "ea_version":     state.get("ea_version"),
        "dry_run":        (None if state.get("dry_run") is None
                           else bool(state.get("dry_run"))),
        "balance":        state.get("balance"),
        "currency":       state.get("currency"),
        "health":         health,
        "problems":       problems,
    }), 200


@app.route("/accounts/<account_id>/arm", methods=["POST"])
def arm_account_route(account_id: str):
    """Arm a live account for the broker's current trading day.

    The login has to be typed back, so arming is a deliberate act and not a
    button that can be hit by accident. Arming lapses with the trading day.
    """
    account = get_account(account_id)
    if not account:
        return jsonify({"error": f"Unknown account: {account_id}"}), 404

    body = request.get_json(force=True, silent=True) or {}
    if body.get("disarm"):
        database.arm_account(account_id, False)
        database.audit("disarmed", target=account_id, address=request.remote_addr)
        log.warning("[%s] Disarmed by the dashboard.", account_id)
        return jsonify({"ok": True, **database.armed_state(account_id)}), 200

    typed = str(body.get("confirm_login", "")).strip()
    if not typed or typed != str(account.login):
        return jsonify({"error": "Type this account's login exactly to arm it."}), 400

    database.arm_account(account_id, True)
    database.audit("ARMED for live copying", target=account_id,
                   detail="login " + str(account.login), address=request.remote_addr)
    log.warning("[%s] ARMED for %s (login %s).",
                account_id, database.trading_day(account_id), account.login)
    alerting.alert(f"{account_id} armed for live copying ({database.trading_day(account_id)}).",
                   level="WARN")
    return jsonify({"ok": True, **database.armed_state(account_id)}), 200


@app.route("/accounts/<account_id>/preflight", methods=["POST"])
def preflight(account_id: str):
    """Ask the Executor whether it can trade the symbols the main account uses.

    A broker that calls it EURUSD.pro will fail every copy of EURUSD, and the
    cheapest time to find that out is before the first trade rather than after.
    """
    account = get_account(account_id)
    if not account:
        return jsonify({"error": f"Unknown account: {account_id}"}), 404

    body = request.get_json(force=True, silent=True) or {}
    symbols = body.get("symbols") or database.recent_main_symbols()
    if not symbols:
        return jsonify({"error": "No symbols to check yet. Name them, or let "
                                 "the main account trade once."}), 400

    mapped = sorted({resolve_symbol(s, account) for s in symbols})
    cmd_id = database.insert_command(
        signal_id=None,
        account_id=account_id,
        platform="MT5",
        command_type="SYMBOL_CHECK",
        payload={"symbols": mapped},
    )
    return jsonify({"ok": True, "command_id": cmd_id, "symbols": mapped,
                    "note": "The Executor answers on its next poll."}), 202


@app.route("/accounts/<account_id>", methods=["PATCH"])
def patch_account(account_id: str):
    """Update runtime account config from the dashboard."""
    body = request.get_json(force=True, silent=True) or {}
    allowed = {"enabled", "inverse", "risk_pct", "daily_loss_limit_pct",
               "max_concurrent_risk_pct"}
    patch = {k: v for k, v in body.items() if k in allowed}
    if not patch:
        return jsonify({"error": "No valid fields provided"}), 400

    # Server-side bounds. The dashboard enforces min/max in the browser only,
    # so nothing stopped a caller setting risk_pct to 100.
    for field, lo, hi in (("risk_pct", 0.01, 10.0),
                          ("daily_loss_limit_pct", 0.1, 50.0),
                          ("max_concurrent_risk_pct", 0.01, 50.0)):
        if field in patch:
            try:
                val = float(patch[field])
            except (TypeError, ValueError):
                return jsonify({"error": f"{field} must be a number"}), 400
            if not (lo <= val <= hi):
                return jsonify(
                    {"error": f"{field} must be between {lo} and {hi}"}
                ), 400
            patch[field] = val
    if not apply_account_override(account_id, patch):
        return jsonify({"error": f"Unknown account: {account_id}"}), 404
    database.audit("account setting changed", target=account_id,
                   detail=str(patch), address=request.remote_addr)
    log.info("Account %s updated via dashboard: %s", account_id, patch)
    return jsonify({"ok": True, "account_id": account_id, "applied": patch}), 200


@app.route("/accounts/<account_id>/reset-circuit", methods=["POST"])
def reset_circuit(account_id: str):
    """Manually reset a circuit-broken account."""
    database.set_circuit_broken(account_id, False, "")
    database.audit("breaker reset", target=account_id, address=request.remote_addr)
    log.info("Circuit breaker reset for %s via dashboard", account_id)
    return jsonify({"ok": True}), 200


def _summarise(trades: list) -> dict:
    """Headline numbers for a set of realised trades."""
    nets = [t["net"] or 0.0 for t in trades]
    wins = [v for v in nets if v > 0]
    losses = [v for v in nets if v < 0]
    gross_win, gross_loss = sum(wins), abs(sum(losses))
    rs = [(t["net"] or 0.0) / t["risk_amount"]
          for t in trades if t.get("risk_amount")]
    return {
        "trades":       len(trades),
        "net":          round(sum(nets), 2),
        "gross_profit": round(gross_win, 2),
        "gross_loss":   round(gross_loss, 2),
        "wins":         len(wins),
        "losses":       len(losses),
        "win_rate":     round(100 * len(wins) / len(trades), 1) if trades else None,
        # Profit factor is undefined with no losing trade; say so rather than
        # printing an infinity that looks like a number.
        "profit_factor": round(gross_win / gross_loss, 2) if gross_loss else None,
        "avg_win":      round(gross_win / len(wins), 2) if wins else None,
        "avg_loss":     round(-gross_loss / len(losses), 2) if losses else None,
        "expectancy":   round(sum(nets) / len(trades), 2) if trades else None,
        "best":         round(max(nets), 2) if nets else None,
        "worst":        round(min(nets), 2) if nets else None,
        "avg_r":        round(sum(rs) / len(rs), 2) if rs else None,
        "total_r":      round(sum(rs), 2) if rs else None,
    }


def _curve_and_drawdown(daily: list) -> dict:
    """Cumulative realised P&L and the deepest fall from a peak."""
    cum, peak, dd = 0.0, 0.0, 0.0
    points = []
    for row in daily:
        cum += row["net"] or 0.0
        peak = max(peak, cum)
        dd = min(dd, cum - peak)
        points.append({"day": row["day"], "cum": round(cum, 2),
                       "net": round(row["net"] or 0.0, 2), "trades": row["trades"]})
    return {"points": points, "max_drawdown": round(dd, 2)}


@app.route("/performance", methods=["GET"])
def performance():
    """The track record: realised results by period, account and month."""
    account = request.args.get("account") or None
    if account and not get_account(account):
        return jsonify({"error": f"Unknown account: {account}"}), 404

    all_trades = database.get_trades(account, "all")
    periods = {p: _summarise(database.get_trades(account, p))
               for p in ("today", "7d", "30d", "90d", "ytd", "all")}

    by_account: dict = {}
    for t in all_trades:
        by_account.setdefault(t["account_id"], []).append(t)
    accounts = {aid: _summarise(ts) for aid, ts in by_account.items()}

    by_month: dict = {}
    for t in all_trades:
        key = str(t["closed_at"])[:7]
        by_month.setdefault(key, []).append(t)
    months = [{"month": m, **_summarise(ts)} for m, ts in sorted(by_month.items())]

    # Percentages need a base. Use each account's starting balance for today,
    # which the Executor reports, rather than inventing one.
    bases = {}
    for aid in (by_account or {account: []} if account else by_account):
        state = database.get_account_state(aid) or {}
        bases[aid] = state.get("balance")

    return jsonify({
        "account":   account,
        "periods":   periods,
        "accounts":  accounts,
        "months":    months,
        "curve":     _curve_and_drawdown(database.get_daily_net(account)),
        "balances":  bases,
        "currencies": database.get_account_currencies(),
        "generated_at": _utcnow().isoformat(timespec="seconds") + "Z",
    }), 200


# A symbol or a ticket is whatever the broker calls it, and this file is meant
# to be opened in Excel and shown to someone. A cell beginning with one of
# these is a formula there, so it is quoted into being text.
_CSV_TRIGGERS = ("=", "+", "-", "@", "\t", "\r")


def _csv_safe(value):
    if isinstance(value, str) and value.startswith(_CSV_TRIGGERS):
        return "'" + value
    return value


@app.route("/export/trades.csv", methods=["GET"])
def export_trades():
    account = request.args.get("account") or None
    period = request.args.get("period", "all")
    rows = database.get_trades(account, period)
    cols = ["closed_at", "account_id", "symbol", "direction", "volume",
            "opened_at", "entry_price", "close_price", "profit", "swap",
            "commission", "net", "risk_amount", "currency", "main_ticket",
            "clone_ticket", "partial"]
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=cols, extrasaction="ignore")
    writer.writeheader()
    for r in rows:
        writer.writerow({k: _csv_safe(v) for k, v in dict(r).items()})
    stamp = _utcnow().strftime("%Y%m%d")
    name = f"trades-{account or 'all'}-{period}-{stamp}.csv"
    return Response(out.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{name}"'})


@app.route("/export/audit.csv", methods=["GET"])
def export_audit():
    """The audit trail as a file, for keeping outside this machine."""
    rows = database.get_audit(5000)
    cols = ["at", "address", "action", "target", "detail"]
    out = io.StringIO()
    writer = csv.DictWriter(out, fieldnames=cols, extrasaction="ignore")
    writer.writeheader()
    for r in rows:
        writer.writerow({k: _csv_safe(v) for k, v in dict(r).items()})
    name = f"audit-{_utcnow().strftime('%Y%m%d')}.csv"
    return Response(out.getvalue(), mimetype="text/csv",
                    headers={"Content-Disposition": f'attachment; filename="{name}"'})


@app.route("/export/performance.json", methods=["GET"])
def export_performance():
    data = performance()[0].get_json()
    stamp = _utcnow().strftime("%Y%m%d")
    name = f"performance-{data.get('account') or 'all'}-{stamp}.json"
    return Response(json.dumps(data, indent=2), mimetype="application/json",
                    headers={"Content-Disposition": f'attachment; filename="{name}"'})


@app.route("/positions", methods=["GET"])
def positions():
    """What is mirrored right now: each main position with its copies.

    This is the system's state. The signal and command feeds are only its
    history, and until now the dashboard showed nothing else.
    """
    with _reconcile_lock:
        main = {k: dict(v) for k, v in _main_positions.items()}

    accounts = [a for a in get_all_accounts() if a.enabled]
    account_ids = [a.id for a in accounts]

    by_main: dict = {}
    for row in database.get_open_clone_positions_all():
        if row["account_id"] not in account_ids:
            continue
        # A row exists from the moment the command is queued; it is only a
        # real position once the Executor has reported a fill.
        filled = bool(row["clone_ticket"]) and (row["volume"] or 0) > 0
        by_main.setdefault(str(row["main_ticket"]), []).append({
            "account_id":   row["account_id"],
            "symbol":       row["symbol"],
            "clone_ticket": row["clone_ticket"],
            "direction":    row["direction"],
            "volume":       row["volume"],
            "sl":           row["sl"],
            "tp":           row["tp"],
            "opened_at":    row["opened_at"],
            "state":        "open" if filled else "pending",
        })

    rows = []
    for ticket, m in main.items():
        copies = by_main.pop(ticket, [])
        covered = {c["account_id"] for c in copies}
        rows.append({
            "main_ticket": ticket,
            "symbol":      m.get("symbol"),
            "direction":   m.get("direction"),
            "volume":      m.get("volume"),
            "copies":      copies,
            # An enabled account with no copy of an open main trade is drift -
            # unless the Executor simply has not filled it yet.
            "missing":     sorted(a for a in account_ids if a not in covered),
        })
    rows.sort(key=lambda r: str(r["main_ticket"]))

    # Clone positions with no master behind them any more.
    orphans = [{"main_ticket": t, "symbol": (c[0] or {}).get("symbol"), "copies": c}
               for t, c in sorted(by_main.items())]

    return jsonify({
        "have_snapshot": _have_snapshot.is_set(),
        "positions":     rows,
        "orphans":       orphans,
    }), 200


@app.route("/activity", methods=["GET"])
def activity():
    """Signals with their commands, plus how long each copy took."""
    try:
        limit = min(int(request.args.get("limit", 30)), 200)
    except ValueError:
        limit = 30
    items = database.get_activity(limit)
    for item in items:
        for cmd in item["commands"]:
            cmd["latency_s"] = _latency_seconds(item.get("received_at"),
                                                cmd.get("completed_at"))
            try:
                cmd["payload"] = json.loads(cmd.get("payload") or "{}")
            except (TypeError, json.JSONDecodeError):
                cmd["payload"] = {}
    return jsonify({
        "items": items,
        "unacknowledged": database.get_unacknowledged_failures(),
    }), 200


def _latency_seconds(start: Optional[str], end: Optional[str]) -> Optional[float]:
    """Seconds between a signal arriving and a clone confirming execution."""
    if not start or not end:
        return None
    try:
        t0 = datetime.strptime(start, "%Y-%m-%d %H:%M:%S")
        t1 = datetime.strptime(end, "%Y-%m-%d %H:%M:%S")
    except (ValueError, TypeError):
        return None
    delta = (t1 - t0).total_seconds()
    return round(delta, 1) if 0 <= delta < 86400 else None


@app.route("/commands/<int:cmd_id>/ack", methods=["POST"])
def acknowledge(cmd_id: int):
    return jsonify({"ok": database.acknowledge_command(cmd_id)}), 200


@app.route("/commands/ack-all", methods=["POST"])
def acknowledge_all():
    return jsonify({"ok": True, "cleared": database.acknowledge_all_failures()}), 200


@app.route("/history/<account_id>", methods=["GET"])
def history(account_id: str):
    """Equity samples behind the dashboard's equity curve."""
    if not get_account(account_id):
        return jsonify({"error": f"Unknown account: {account_id}"}), 404
    try:
        hours = int(request.args.get("hours", 24))
    except ValueError:
        hours = 24
    return jsonify({"account_id": account_id,
                    "points": database.get_equity_points(account_id, hours)}), 200


@app.route("/news/upcoming", methods=["GET"])
def news_upcoming():
    """Economic calendar entries for the ticker."""
    try:
        hours = int(request.args.get("hours", 30))
    except ValueError:
        hours = 30
    return jsonify({"events": news_guard.get_upcoming(hours)}), 200


@app.route("/news/status", methods=["GET"])
def news_status():
    return jsonify(news_guard.get_status()), 200


# The guides live in the repo next to the Hub, so they are readable from the
# dashboard whether or not this machine has the repo on GitHub, or any network
# at all. Only this fixed list is served, by name, never a path from the URL.
_DOCS = {
    "readme":   ("README.md",              "README"),
    "windows":  ("docs/windows-setup.md",  "Windows setup"),
    "security": ("docs/security.md",       "Security notes"),
}

_DOC_PAGE = """<!doctype html><html><head><meta charset="utf-8"><title>%(title)s</title>
<meta name="viewport" content="width=device-width,initial-scale=1">
<style>
 body{font:14px/1.65 -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#f6f7f9;
      color:#15181d;margin:0;padding:40px 20px}
 main{max-width:820px;margin:0 auto;background:#fff;border:1px solid #e3e6ea;
      border-radius:16px;padding:32px 36px}
 a.back{display:inline-block;margin-bottom:18px;color:#2a5db0;text-decoration:none;font-size:13px}
 pre{white-space:pre-wrap;word-wrap:break-word;font:13px/1.7 ui-monospace,SFMono-Regular,
     Menlo,Consolas,monospace;margin:0}
</style></head><body><main><a class="back" href="/#settings">Back to the dashboard</a>
<pre>%(body)s</pre></main></body></html>"""


@app.route("/doc/<name>", methods=["GET"])
def serve_doc(name: str):
    """Serve one of the project's own guides, read from disk."""
    entry = _DOCS.get(name)
    if not entry:
        return jsonify({"error": "unknown document"}), 404
    path = Path(__file__).resolve().parent.parent / entry[0]
    if not path.exists():
        return jsonify({"error": f"{entry[0]} is not next to the Hub"}), 404
    body = path.read_text(encoding="utf-8", errors="replace")
    body = body.replace("&", "&amp;").replace("<", "&lt;").replace(">", "&gt;")
    return (_DOC_PAGE % {"title": entry[1], "body": body}, 200,
            {"Content-Type": "text/html; charset=utf-8"})


@app.route("/", methods=["GET"])
def dashboard():
    """Serve the web dashboard."""
    from pathlib import Path
    html_path = Path(__file__).parent / "dashboard.html"
    if html_path.exists():
        return html_path.read_text(), 200, {"Content-Type": "text/html"}
    return "<h1>Dashboard not found</h1><p>Place dashboard.html in hub/</p>", 404


_LOGIN_HTML = """<!doctype html><html><head><meta charset="utf-8">
<title>Trade Replicator</title><meta name="viewport" content="width=device-width,initial-scale=1">
<style>
 body{font:14px -apple-system,BlinkMacSystemFont,"Segoe UI",sans-serif;background:#f6f7f9;
      color:#15171a;display:flex;min-height:100vh;align-items:center;justify-content:center;margin:0}
 form{background:#fff;border:1px solid #e3e5e8;border-radius:10px;padding:28px;width:300px}
 h1{font-size:15px;margin:0 0 4px}p{color:#6b7177;font-size:12px;margin:0 0 18px}
 input{width:100%%;box-sizing:border-box;padding:9px 10px;border:1px solid #d6d9dd;
       border-radius:6px;font-size:14px}
 button{width:100%%;margin-top:12px;padding:9px;border:0;border-radius:6px;
        background:#15171a;color:#fff;font-size:13px;cursor:pointer}
 .err{color:#b4291f;font-size:12px;margin-top:10px}
</style></head><body>
<form method="post" action="/auth/login">
  <h1>Trade Replicator</h1><p>%(sub)s</p>
  <input type="password" name="password" placeholder="Password" autofocus
         autocomplete="current-password">
  <button type="submit">Sign in</button>
  <div class="err">%(err)s</div>
</form></body></html>"""


def _login_page(error: str = "", code: int = 200):
    body = _LOGIN_HTML % {"sub": "Sign in to manage copying.", "err": error}
    return body, code, {"Content-Type": "text/html"}


@app.route("/auth/login", methods=["GET", "POST"])
def auth_login():
    if not _password_is_set():
        return jsonify({"error": "No password is set on this Hub."}), 400
    if request.method == "GET":
        return _login_page()

    wait = _login_backoff(request.remote_addr)
    if wait:
        log.warning("Sign-in from %s throttled for %ds", request.remote_addr, wait)
        if request.is_json:
            return jsonify({"error": f"Too many attempts. Try again in {wait}s."}), 429
        return _login_page(f"Too many attempts. Try again in {wait} seconds.", 429)

    supplied = (request.form.get("password")
                or (request.get_json(silent=True) or {}).get("password") or "")
    if not _password_matches(supplied):
        _note_auth_failure(request.remote_addr)
        database.audit("sign-in refused", address=request.remote_addr)
        log.warning("Failed dashboard sign-in from %s", request.remote_addr)
        return _login_page("That password was not accepted.", 401)

    _clear_auth_failures(request.remote_addr)
    session.clear()                       # a fresh session id, never a reused one
    session["signed_in"] = True
    session.permanent = True
    database.audit("signed in", address=request.remote_addr)
    if request.is_json:
        return jsonify({"ok": True}), 200
    return redirect("/")


@app.route("/auth/logout", methods=["POST", "GET"])
def auth_logout():
    session.clear()
    if request.method == "GET":
        return redirect("/")
    return jsonify({"ok": True}), 200


@app.route("/auth/status", methods=["GET"])
def auth_status():
    return jsonify({"password_set": _password_is_set(),
                    "signed_in": _signed_in()}), 200


@app.route("/auth/password", methods=["POST"])
def auth_set_password():
    """Set or change the dashboard password.

    Changing one needs the old password. Setting the first one is allowed from
    this machine only, which is the same trust the Hub already extends to
    anything on loopback.
    """
    body = request.get_json(force=True, silent=True) or {}
    new = str(body.get("password") or "")
    if len(new) < 10:
        return jsonify({"error": "Use at least 10 characters."}), 400

    if _password_is_set():
        if not (_signed_in() or _password_matches(str(body.get("current") or ""))):
            return jsonify({"error": "The current password is required."}), 403
    elif request.remote_addr not in _LOOPBACK:
        return jsonify({"error": "The first password must be set from this machine."}), 403

    config_module.set_internal(_PW_HASH_KEY, _hash_password(new))
    session.clear()
    session["signed_in"] = True
    session.permanent = True
    database.audit("password changed", address=request.remote_addr)
    log.warning("Dashboard password changed from %s", request.remote_addr)
    return jsonify({"ok": True}), 200


@app.route("/audit", methods=["GET"])
def audit_log():
    return jsonify({"entries": database.get_audit(
        min(int(request.args.get("limit", 200)), 1000))}), 200


@app.route("/favicon.ico")
def favicon():
    return ("", 204)


@app.route("/reconcile", methods=["GET"])
def trigger_reconcile():
    snapshot = _run_reconcile()
    return jsonify({"status": "reconciliation triggered", "main_positions": len(snapshot),
                    "positions": snapshot}), 200


# ---------------------------------------------------------------------------
# Entry point
# ---------------------------------------------------------------------------

def create_app() -> Flask:
    # Report .env status loudly. This was previously never loaded at all, so
    # every configured value silently fell back to its default.
    from . import ENV_ERROR, ENV_LOADED, ENV_PATH
    if ENV_LOADED:
        log.info("Loaded environment from %s", ENV_PATH)
    else:
        log.warning(
            "No environment loaded (%s): using defaults for DB_PATH, "
            "alerting, host and port.", ENV_ERROR or "unknown reason",
        )

    if not os.getenv("ALERT_TELEGRAM_TOKEN") and not os.getenv("ALERT_WEBHOOK_URL"):
        log.warning(
            "No alert transport configured: circuit breakers, failed "
            "commands and stale accounts will NOT notify you."
        )

    tightened = config_module.secure_existing_files()
    if tightened:
        log.warning("Made owner-only (they were readable by other users): %s",
                    ", ".join(tightened))

    database.init_db()
    load_all()

    threading.Thread(target=_background_monitor, daemon=True, name="monitor").start()
    threading.Thread(target=_background_retry,   daemon=True, name="retry").start()
    news_guard.start()

    log.info("Hub started. Kill-switch path: %s", KILL_SWITCH_PATH)
    return app


def _refuse_unsafe_bind(host: str):
    """Binding to anything but loopback puts the Hub on a network.

    Trade data and the token would then cross it in clear text, and the
    loopback exemption would no longer be the only way in. Allowed, but only
    deliberately: a token, an allowed Host, and an explicit acknowledgement.
    """
    if host in ("127.0.0.1", "::1", "localhost"):
        return
    problems = []
    if not _AUTH_TOKEN:
        problems.append("HUB_AUTH_TOKEN is not set")
    if not _ALLOWED_HOSTS:
        problems.append("HUB_ALLOWED_HOSTS does not name the address it is reached on")
    if not os.getenv("HUB_ALLOW_INSECURE"):
        problems.append("HUB_ALLOW_INSECURE is not set, and there is no TLS here: "
                        "put the Hub behind an SSH tunnel, a VPN or a TLS proxy")
    if problems:
        log.critical("Refusing to listen on %s: %s", host, "; ".join(problems))
        raise SystemExit(1)
    log.warning("Listening on %s, not loopback. Everything on the wire is in "
                "clear text unless a TLS proxy is in front.", host)


if __name__ == "__main__":
    port = int(os.getenv("HUB_PORT", "5000"))
    host = os.getenv("HUB_HOST", "127.0.0.1")
    _refuse_unsafe_bind(host)
    flask_app = create_app()
    flask_app.config["MAX_CONTENT_LENGTH"] = _MAX_BODY

    # The Flask development server is not meant to face anything. waitress is
    # pure Python, installs on Windows, and is what the VPS instructions use.
    try:
        from waitress import serve
        log.info("Serving with waitress on http://%s:%d", host, port)
        serve(flask_app, host=host, port=port, threads=8, ident="")
    except ImportError:
        log.warning("waitress is not installed: falling back to the Flask "
                    "development server. Fine locally, not for a VPS. "
                    "Install it with: pip install waitress")
        flask_app.run(host=host, port=port, threaded=True)
