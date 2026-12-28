"""News Event Guard.

Fetches the high-impact ("red") economic calendar from ForexFactory,
monitors it every 30 seconds, and around each event:

  Window = 5 minutes BEFORE  →  5 minutes AFTER

  On window OPEN:
    - Backs up TP on every affected open clone position
    - Queues MODIFY_SLTP commands with tp=0 for those positions
    - Sets a block flag so new OPEN/PENDING_PLACE signals are rejected

  On window CLOSE:
    - Queues MODIFY_SLTP commands restoring each original TP
    - Clears the block flag

"Affected" = the symbol's base or quote currency matches the event currency
(e.g. a USD event affects EURUSD, USDJPY, USDCAD … but not EURGBP).
"""

import logging
import os
import threading
import time
from datetime import datetime, timedelta, timezone
from typing import Dict, List, Optional, Set

import requests

from . import alerting, database
from .config import get_account, get_all_accounts

log = logging.getLogger(__name__)

# ---------------------------------------------------------------------------
# Tunables
# ---------------------------------------------------------------------------
def _window() -> timedelta:
    """Minutes either side of an event, read on use so the dashboard can change it."""
    try:
        minutes = float(os.getenv("NEWS_WINDOW_MINUTES") or 5)
    except (TypeError, ValueError):
        minutes = 5
    return timedelta(minutes=max(0.0, minutes))
_POLL_SECONDS   = 30      # how often to check the clock against events
_REFRESH_HOURS  = 6       # how often to re-fetch the calendar

_CALENDAR_URLS = [
    "https://nfs.faireconomy.media/ff_calendar_thisweek.json",
    "https://nfs.faireconomy.media/ff_calendar_nextweek.json",
]

# ---------------------------------------------------------------------------
# Shared state  (all access protected by _state_lock)
# ---------------------------------------------------------------------------
_events:            List[Dict] = []   # high impact only: drives the trade block
_all_events:        List[Dict] = []   # every impact: drives the dashboard ticker
_last_refresh:      Optional[datetime] = None
_last_attempt:      Optional[datetime] = None
_fail_alerted:      bool = False
_RETRY_FAILED_MIN = 10   # the feed rate-limits aggressive clients; don't hammer it

_window_active:     bool      = False
_window_event_name: str       = ""
_window_currencies: Set[str]  = set()
_window_open_time:  Optional[datetime] = None

_state_lock = threading.Lock()


# ---------------------------------------------------------------------------
# Public API
# ---------------------------------------------------------------------------

def start():
    """Fetch calendar and launch background guard thread. Call once at startup."""
    database.init_db()   # ensures news_tp_backup table exists
    _fetch_calendar()
    t = threading.Thread(target=_loop, daemon=True, name="news_guard")
    t.start()
    log.info(
        "NewsGuard started: ±%d min window around ForexFactory red events",
        int(_window().total_seconds() // 60),
    )


def is_blocked(symbol: str) -> bool:
    """Return True if the symbol is affected by an active news window."""
    with _state_lock:
        if not _window_active:
            return False
        return _symbol_affected(symbol, _window_currencies)


def get_upcoming(hours: int = 30, limit: int = 40) -> List[Dict]:
    """Calendar entries from the last hour to `hours` ahead, for the ticker.

    All impact levels, not just the high-impact ones the trade block uses -
    the ticker is informational.
    """
    now = datetime.now(timezone.utc)
    with _state_lock:
        snapshot = list(_all_events) or list(_events)

    out: List[Dict] = []
    for event in snapshot:
        when = _parse_event_time(event.get("date", ""))
        if when is None:
            continue
        minutes = (when - now).total_seconds() / 60.0
        if not (-60 <= minutes <= hours * 60):
            continue
        out.append({
            "time":     when.isoformat(),
            "minutes":  round(minutes),
            "currency": str(event.get("country", "")).strip().upper(),
            "title":    event.get("title", ""),
            "impact":   str(event.get("impact", "")).lower(),
            "forecast": event.get("forecast") or "",
            "previous": event.get("previous") or "",
            "blocked":  is_blocked_currency(str(event.get("country", "")).strip().upper()),
        })
    out.sort(key=lambda e: e["minutes"])
    return out[:limit]


def is_blocked_currency(currency: str) -> bool:
    with _state_lock:
        return bool(_window_active and currency in _window_currencies)


def get_status() -> Dict:
    """Return current guard state for the /news/status endpoint."""
    with _state_lock:
        return {
            "window_active":     _window_active,
            "event_name":        _window_event_name,
            "affected_currencies": sorted(_window_currencies),
            "window_opened_at":  _window_open_time.isoformat() if _window_open_time else None,
            "events_loaded":     len(_events),
            "last_calendar_fetch": _last_refresh.isoformat() if _last_refresh else None,
        }


# ---------------------------------------------------------------------------
# Background loop
# ---------------------------------------------------------------------------

def _loop():
    while True:
        try:
            _maybe_refresh_calendar()
            _check_windows()
        except Exception as exc:
            log.error("NewsGuard loop error: %s", exc)
        time.sleep(_POLL_SECONDS)


def _maybe_refresh_calendar():
    now = datetime.now(timezone.utc)
    if _last_attempt and (now - _last_attempt).total_seconds() < _RETRY_FAILED_MIN * 60:
        return
    if _last_refresh is None or (now - _last_refresh).total_seconds() > _REFRESH_HOURS * 3600:
        _fetch_calendar()


def _fetch_calendar():
    global _last_refresh, _last_attempt, _fail_alerted
    _last_attempt = datetime.now(timezone.utc)
    fetched: List[Dict] = []

    every: List[Dict] = []

    for url in _CALENDAR_URLS:
        try:
            resp = requests.get(url, timeout=15,
                                headers={"User-Agent": "TradeReplicator/1.0"})
            resp.raise_for_status()
            data = resp.json()
            every.extend(data)
            high = [e for e in data if str(e.get("impact", "")).lower() == "high"]
            fetched.extend(high)
            log.debug("NewsGuard: fetched %d high-impact events from %s", len(high), url)
        except Exception as exc:
            log.warning("NewsGuard: calendar fetch failed (%s): %s", url, exc)

    if fetched or every:
        with _state_lock:
            _events.clear()
            _events.extend(fetched)
            _all_events.clear()
            _all_events.extend(every)
            _last_refresh = datetime.now(timezone.utc)
        log.info("NewsGuard: calendar updated: %d high-impact events loaded", len(fetched))
        if _fail_alerted:
            _fail_alerted = False
            alerting.alert("News calendar reachable again: news guard active", level="INFO")
    else:
        log.warning("NewsGuard: all calendar fetches failed: using cached events (%d); "
                    "retrying in %d min", len(_events), _RETRY_FAILED_MIN)
        if not _events and not _fail_alerted:
            _fail_alerted = True
            alerting.alert("News calendar could not be downloaded: the news guard is "
                           "NOT protecting trades until it can.", level="WARN")


# ---------------------------------------------------------------------------
# Window detection
# ---------------------------------------------------------------------------

def _check_windows():
    global _window_active, _window_event_name, _window_currencies, _window_open_time

    now = datetime.now(timezone.utc)

    # Collect ALL events whose window covers right now (there can be multiple)
    active_name:       str      = ""
    active_currencies: Set[str] = set()

    with _state_lock:
        events_snapshot = list(_events)

    for event in events_snapshot:
        event_time = _parse_event_time(event.get("date", ""))
        if event_time is None:
            continue
        if (event_time - _window()) <= now <= (event_time + _window()):
            currency = event.get("country", "").strip().upper()
            if currency:
                active_currencies.add(currency)
            if not active_name:
                active_name = event.get("title", "High-Impact Event")
            elif currency and currency not in _window_currencies:
                active_name += f" + {event.get('title', '')}"

    with _state_lock:
        was_active = _window_active

        if active_currencies and not was_active:
            # Window just opened
            _window_active     = True
            _window_event_name = active_name
            _window_currencies = active_currencies
            _window_open_time  = now
            _on_window_open(active_name, active_currencies)

        elif not active_currencies and was_active:
            # Window just closed
            prev_name       = _window_event_name
            prev_currencies = set(_window_currencies)
            _window_active     = False
            _window_event_name = ""
            _window_currencies = set()
            _window_open_time  = None
            _on_window_close(prev_name, prev_currencies)

        elif active_currencies and was_active and active_currencies != _window_currencies:
            # Additional event started while one was already active: merge currencies
            new_ones = active_currencies - _window_currencies
            if new_ones:
                _window_currencies |= new_ones
                log.info("NewsGuard: window extended to include %s", new_ones)


# ---------------------------------------------------------------------------
# Window open: remove TPs
# ---------------------------------------------------------------------------

def _on_window_open(event_name: str, currencies: Set[str]):
    log.warning("NewsGuard OPEN: %s (%s)", event_name, ", ".join(sorted(currencies)))

    accounts     = get_all_accounts()
    removed_count = 0

    for account in accounts:
        if not account.enabled:
            continue

        positions = database.get_open_clone_positions(account.id)
        for pos in positions:
            symbol = pos.get("symbol", "")
            if not _symbol_affected(symbol, currencies):
                continue

            tp = pos.get("tp") or 0.0
            if tp == 0.0:
                continue   # Already has no TP: nothing to remove

            sl          = pos.get("sl") or 0.0
            main_ticket = pos.get("main_ticket", "")
            clone_ticket = pos.get("clone_ticket")

            # Save the original TP
            database.backup_news_tp(
                account_id=account.id,
                main_ticket=main_ticket,
                clone_ticket=clone_ticket,
                symbol=symbol,
                original_tp=tp,
                original_sl=sl if sl else None,
                event_name=event_name,
            )

            # Queue the TP-removal command
            database.insert_command(
                signal_id=None,
                account_id=account.id,
                platform=account.platform.value,
                command_type="MODIFY_SLTP",
                payload={
                    "symbol":      symbol,
                    "main_ticket": main_ticket,
                    "sl":          sl,
                    "tp":          0.0,
                    "_source":     "news_guard",
                },
            )
            removed_count += 1

    msg = (
        f"NEWS WINDOW OPEN: {event_name}\n"
        f"Currencies: {', '.join(sorted(currencies))}\n"
        f"TP removed on {removed_count} position(s). New opens BLOCKED."
    )
    log.warning(msg)
    alerting.alert(msg, level="WARN")


# ---------------------------------------------------------------------------
# Window close: restore TPs
# ---------------------------------------------------------------------------

def _on_window_close(event_name: str, currencies: Set[str]):
    log.info("NewsGuard CLOSED: %s", event_name)

    backups        = database.get_active_news_tp_backups()
    restored_count = 0

    for backup in backups:
        account_id  = backup["account_id"]
        main_ticket = backup["main_ticket"]
        symbol      = backup["symbol"]
        original_tp = backup["original_tp"]
        original_sl = backup.get("original_sl")
        backup_id   = backup["id"]

        # Skip if position was closed during the window
        pos = database.get_clone_position(account_id, main_ticket)
        if not pos or pos.get("status") != "OPEN":
            database.mark_news_tp_restored(backup_id)
            continue

        account = get_account(account_id)
        if not account:
            database.mark_news_tp_restored(backup_id)
            continue

        # Use stored SL; fall back to what's in clone_positions
        sl = original_sl if original_sl is not None else (pos.get("sl") or 0.0)

        database.insert_command(
            signal_id=None,
            account_id=account_id,
            platform=account.platform.value,
            command_type="MODIFY_SLTP",
            payload={
                "symbol":      symbol,
                "main_ticket": main_ticket,
                "sl":          sl,
                "tp":          original_tp,
                "_source":     "news_guard_restore",
            },
        )
        database.mark_news_tp_restored(backup_id)
        restored_count += 1

    msg = (
        f"NEWS WINDOW CLOSED: {event_name}\n"
        f"Original TP restored on {restored_count} position(s)."
    )
    log.info(msg)
    alerting.alert(msg, level="INFO")


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

def _symbol_affected(symbol: str, currencies: Set[str]) -> bool:
    """True if the symbol's base or quote currency is in the event currencies."""
    # Extract only alpha characters, take first 6
    alpha = "".join(ch for ch in symbol if ch.isalpha()).upper()
    if len(alpha) < 6:
        return False
    base  = alpha[:3]
    quote = alpha[3:6]
    return base in currencies or quote in currencies


def _parse_event_time(date_str: str) -> Optional[datetime]:
    """Parse ForexFactory ISO date string to UTC datetime.
    Expected format: '2026-06-18T18:00:00-0400'
    """
    if not date_str:
        return None
    try:
        dt = datetime.fromisoformat(date_str)
        if dt.tzinfo is None:
            dt = dt.replace(tzinfo=timezone.utc)
        return dt.astimezone(timezone.utc)
    except ValueError:
        return None
