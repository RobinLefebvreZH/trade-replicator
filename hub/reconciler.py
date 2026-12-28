"""Periodic reconciliation: compare main-account open positions (sent as
RECONCILE signals) against each clone account's tracked positions in the DB.
Flags drift accounts via alerting; does not auto-correct (trader decides).

The main account sends a RECONCILE snapshot on Watcher startup.
Additionally the Hub can trigger a reconcile on demand via GET /reconcile.
"""

import logging
from datetime import datetime, timedelta, timezone
from typing import Any, Dict, List, Set

def _utcnow():
    """Naive UTC, matching SQLite's datetime('now')."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


from . import alerting, database

log = logging.getLogger(__name__)

# How old a clone position's last-seen must be before we flag it as stale
_STALE_MINUTES = 10

# Last drift seen per account, so repeated passes don't repeat the same alert.
_last_drift: Dict[str, Any] = {}
_stale_alerted: Set[str] = set()


def run_reconciliation(main_positions: List[Dict[str, Any]], account_ids: List[str]):
    """
    Compare main account open positions against each clone's tracked positions.
    main_positions: list of dicts with keys symbol, direction, volume, ticket_id
    """
    main_tickets: Set[str] = {str(p["ticket_id"]) for p in main_positions}

    for account_id in account_ids:
        clone_positions = database.get_open_clone_positions(account_id)
        clone_main_tickets: Set[str] = {p["main_ticket"] for p in clone_positions}

        missing = main_tickets - clone_main_tickets
        extra   = clone_main_tickets - main_tickets

        issues = []
        if missing:
            issues.append(f"MISSING positions (main open, clone absent): {missing}")
        if extra:
            issues.append(f"EXTRA positions (clone open, main closed): {extra}")

        signature = (frozenset(missing), frozenset(extra))
        previous = _last_drift.get(account_id)
        _last_drift[account_id] = signature
        if issues:
            msg = f"Reconciliation drift on account {account_id}:\n" + "\n".join(issues)
            log.warning(msg)
            # Reconcile now runs every few minutes; only alert when the drift
            # actually changes, not on every pass.
            if signature != previous:
                alerting.alert(msg, level="WARN")
        else:
            if previous and (previous[0] or previous[1]):
                alerting.alert(f"Account {account_id}: back in sync with main", level="INFO")
            log.debug("[%s] Reconcile OK: %d positions match", account_id, len(main_tickets))


def check_stale_accounts(account_ids: List[str]):
    """Alert if any account hasn't checked in recently."""
    cutoff = _utcnow() - timedelta(minutes=_STALE_MINUTES)
    for account_id in account_ids:
        state = database.get_account_state(account_id)
        if not state:
            log.warning("[%s] Account has never checked in", account_id)
            continue
        last_seen_str = state.get("last_seen")
        if not last_seen_str:
            continue
        try:
            last_seen = datetime.fromisoformat(last_seen_str)
            if last_seen < cutoff:
                if account_id in _stale_alerted:
                    continue
                _stale_alerted.add(account_id)
                alerting.alert(
                    f"Account {account_id} last seen {last_seen_str}: "
                    f"Executor may be down.",
                    level="WARN",
                )
            else:
                if account_id in _stale_alerted:
                    _stale_alerted.discard(account_id)
                    alerting.alert(f"Account {account_id} is checking in again", level="INFO")
        except ValueError:
            pass
