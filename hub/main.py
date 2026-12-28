"""Trade Replicator Hub — central orchestrator.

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

import json
import logging
import os
import sqlite3
import threading
import time
from pathlib import Path

from flask import Flask, jsonify, request

from . import alerting, database, news_guard, reconciler
from .adapters import matchtrade_adapter, mt5_adapter
from .config import apply_account_override, get_all_accounts, get_account, load_all
from .models import AccountConfig, TradeSignal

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
# Kill switch — file-based so any process can read/write it
# ---------------------------------------------------------------------------
KILL_SWITCH_PATH = Path(os.getenv("KILL_SWITCH_PATH", "data/KILL_SWITCH"))


def _kill_switch_active() -> bool:
    return KILL_SWITCH_PATH.exists()


def _enable_kill_switch():
    KILL_SWITCH_PATH.parent.mkdir(parents=True, exist_ok=True)
    KILL_SWITCH_PATH.touch()
    log.critical("KILL SWITCH ENABLED — all new signal execution halted")
    alerting.alert("KILL SWITCH ENABLED — trade replication halted", level="ERROR")


def _disable_kill_switch():
    KILL_SWITCH_PATH.unlink(missing_ok=True)
    log.info("Kill switch cleared — resuming normal operation")
    alerting.alert("Kill switch cleared — trade replication resumed", level="INFO")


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
            log.error("Signal from login %s ignored — only the main account %s may "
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
                "Duplicate event_id=%s (already stored as signal %d) — "
                "returning cached result, not re-dispatching",
                event_id, existing["id"],
            )
            return {"status": "duplicate", "commands": n}

    if _kill_switch_active():
        log.warning("Kill switch active — signal %s ignored", raw.get("event_type"))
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
        log.info("Duplicate event_id=%s caught at insert — not re-dispatched", event_id)
        return {"status": "duplicate", "commands": n}

    log.info(
        "Signal %d: %s %s %s ticket=%s",
        signal_id, signal.event_type, signal.symbol,
        signal.direction or "", signal.ticket_id,
    )

    # Handle RECONCILE separately — not fanned out as commands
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
                "[%s] Circuit broken — skipping signal %d", account.id, signal_id
            )
            continue

        if account.platform.value == "MT5":
            cmd_id = mt5_adapter.dispatch(signal, account, signal_id)
        elif account.platform.value == "MATCHTRADE":
            cmd_id = matchtrade_adapter.dispatch(signal, account, signal_id)
        else:
            log.error("[%s] Unknown platform '%s'", account.id, account.platform)
            continue

        if cmd_id is not None:
            dispatched += 1

    database.mark_signal_processed(signal_id)
    return {"status": "ok", "commands": dispatched}


# ---------------------------------------------------------------------------
# Background: check daily loss circuit breaker & stale accounts
# ---------------------------------------------------------------------------

_RECONCILE_EVERY = int(os.getenv("RECONCILE_EVERY_SECONDS", "300"))


def _run_reconcile():
    with _reconcile_lock:
        snapshot = list(_main_positions.values())
    account_ids = [a.id for a in get_all_accounts() if a.enabled]
    # Until the Watcher has sent a full snapshot, an empty map means "don't
    # know", not "main is flat" — comparing would flag every clone position.
    if _have_snapshot.is_set():
        reconciler.run_reconciliation(snapshot, account_ids)
    reconciler.check_stale_accounts(account_ids)
    return snapshot


_EQUITY_KEEP_DAYS = int(os.getenv("EQUITY_KEEP_DAYS", "30"))


def _background_monitor():
    """Runs in a daemon thread — checks circuit breakers every 30 s."""
    last_reconcile = time.time()
    last_purge = 0.0
    while True:
        time.sleep(30)
        if time.time() - last_reconcile >= _RECONCILE_EVERY:
            last_reconcile = time.time()
            try:
                _run_reconcile()
            except Exception as exc:
                log.error("Periodic reconcile error: %s", exc)
        if time.time() - last_purge >= 86400:
            last_purge = time.time()
            try:
                database.purge_old_equity_points(_EQUITY_KEEP_DAYS)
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
                    log.info("[%s] New trading day — daily circuit breaker cleared", account.id)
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
                        f"Daily loss limit breached: {pnl_pct:.2f}% "
                        f"(limit: -{account.daily_loss_limit_pct}%)",
                    )
                    alerting.alert(
                        f"⚠️ Account {account.id} circuit-broken: "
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
_DISPATCH_TIMEOUT = int(os.getenv("DISPATCH_TIMEOUT_SECONDS", "120"))


def _sweep_stranded_commands():
    """Recover commands an Executor took but never acknowledged."""
    stale = database.fetch_stale_dispatched(_DISPATCH_TIMEOUT)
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
                "[%s] Command %d stranded in DISPATCHED for >%ds — requeued "
                "(attempt %d)", acct, cmd_id, _DISPATCH_TIMEOUT, tries + 1,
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

                if account.platform.value == "MT5":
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
                else:
                    # MatchTrader retry: adapter not yet implemented
                    pass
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

# Shared-secret auth. Loopback callers (EAs and dashboard on the same machine)
# are always allowed; anything else must send the token. Without this, anyone
# who could reach the port could inject trades or flip the kill switch.
_AUTH_TOKEN = os.getenv("HUB_AUTH_TOKEN", "").strip()
_LOOPBACK = {"127.0.0.1", "::1", "localhost"}


@app.before_request
def _check_auth():
    if not _AUTH_TOKEN:
        return None
    if request.remote_addr in _LOOPBACK and not os.getenv("HUB_AUTH_LOOPBACK_TOO"):
        return None
    supplied = (
        request.headers.get("X-Hub-Token")
        or request.args.get("token")
        or ""
    )
    if supplied != _AUTH_TOKEN:
        return jsonify({"error": "unauthorized"}), 401
    return None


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
        log.error("[%s] Executor checked in from login %s (expected %s) — refused",
                  account_id, login, expected or "not the main account")
        return jsonify([]), 200

    if balance is not None and equity is not None:
        database.upsert_account_state(account_id, float(balance), float(equity),
                                      body.get("currency"))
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
        # yet checked in). It is known now — this very request carried it.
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

    database.update_command_result(cmd_id, status, clone_ticket or None, message)

    if status == "SUCCESS" and clone_ticket and account_id:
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
                                "volume — partial closes on this position "
                                "cannot be sized. Update ExecutorEA.",
                                account_id, main_ticket,
                            )
                    elif cmd_row["command_type"] == "PARTIAL_CLOSE" and main_ticket:
                        closed = filled_volume or payload.get("close_volume") or 0
                        if closed:
                            database.reduce_clone_volume(
                                account_id, main_ticket, float(closed)
                            )
                    elif cmd_row["command_type"] == "CLOSE" and main_ticket:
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
        account = get_account(account_id)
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
    _enable_kill_switch()
    return jsonify({"kill_switch": True}), 200


@app.route("/control/resume", methods=["POST"])
def resume():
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
            "equity":         state.get("equity"),
            "last_seen":      state.get("last_seen"),
            "circuit_broken": bool(state.get("circuit_broken")),
            "broken_reason":  state.get("broken_reason"),
            "daily_pnl_pct":  pnl.get("current_pnl_pct"),
        })

    recent_signals  = database.get_recent_signals(10)
    recent_commands = database.get_recent_commands(20)

    return jsonify({
        "kill_switch": _kill_switch_active(),
        "accounts":    account_states,
        "recent_signals":  recent_signals,
        "recent_commands": recent_commands,
    }), 200


@app.route("/accounts/<account_id>", methods=["PATCH"])
def patch_account(account_id: str):
    """Update runtime account config from the dashboard."""
    body = request.get_json(force=True, silent=True) or {}
    allowed = {"enabled", "inverse", "risk_pct", "daily_loss_limit_pct"}
    patch = {k: v for k, v in body.items() if k in allowed}
    if not patch:
        return jsonify({"error": "No valid fields provided"}), 400

    # Server-side bounds. The dashboard enforces min/max in the browser only,
    # so nothing stopped a caller setting risk_pct to 100.
    for field, lo, hi in (("risk_pct", 0.01, 10.0),
                          ("daily_loss_limit_pct", 0.1, 50.0)):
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
    log.info("Account %s updated via dashboard: %s", account_id, patch)
    return jsonify({"ok": True, "account_id": account_id, "applied": patch}), 200


@app.route("/accounts/<account_id>/reset-circuit", methods=["POST"])
def reset_circuit(account_id: str):
    """Manually reset a circuit-broken account."""
    database.set_circuit_broken(account_id, False, "")
    log.info("Circuit breaker reset for %s via dashboard", account_id)
    return jsonify({"ok": True}), 200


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


@app.route("/", methods=["GET"])
def dashboard():
    """Serve the web dashboard."""
    from pathlib import Path
    html_path = Path(__file__).parent / "dashboard.html"
    if html_path.exists():
        return html_path.read_text(), 200, {"Content-Type": "text/html"}
    return "<h1>Dashboard not found</h1><p>Place dashboard.html in hub/</p>", 404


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
            "No environment loaded (%s) — using defaults for DB_PATH, "
            "alerting, host and port.", ENV_ERROR or "unknown reason",
        )

    if not os.getenv("ALERT_TELEGRAM_TOKEN") and not os.getenv("ALERT_WEBHOOK_URL"):
        log.warning(
            "No alert transport configured — circuit breakers, failed "
            "commands and stale accounts will NOT notify you."
        )

    database.init_db()
    load_all()

    threading.Thread(target=_background_monitor, daemon=True, name="monitor").start()
    threading.Thread(target=_background_retry,   daemon=True, name="retry").start()
    news_guard.start()

    log.info("Hub started. Kill-switch path: %s", KILL_SWITCH_PATH)
    return app


if __name__ == "__main__":
    port = int(os.getenv("HUB_PORT", "5000"))
    host = os.getenv("HUB_HOST", "127.0.0.1")
    flask_app = create_app()
    flask_app.run(host=host, port=port, threaded=True)
