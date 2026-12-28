"""MT5 clone adapter.

MT5 clones use Executor EAs that PULL commands from the Hub.
This module builds the command payload that the Executor will consume.

Inverse accounts: direction is flipped, SL/TP are mirrored symmetrically
around the entry price (same pip distances, opposite side).

Proportional partial close: when the main account partially closes X% of its
position, each clone closes X% of its own position (clone volumes differ due
to risk-% sizing, so raw volume cannot be copied directly).
"""

import logging
from typing import Any, Dict, Optional, Tuple

from .. import alerting, database, news_guard
from ..config import get_instrument, resolve_symbol
from ..database import (get_clone_position, insert_command, open_risk_total,
                         upsert_clone_position, armed_state)
from ..models import AccountConfig, TradeSignal
from ..sizing import calculate_risk_amount, get_sl_pips

log = logging.getLogger(__name__)


def dispatch(
    signal: TradeSignal,
    account: AccountConfig,
    signal_id: int,
) -> Optional[int]:
    """Create a PENDING command for this MT5 clone. Returns command id or None."""
    try:
        cmd_type, payload, fallback = _build_payload(signal, account)
    except Exception as exc:
        log.error("[%s] Failed to build MT5 command: %s", account.id, exc)
        return None

    if payload is None:
        return None

    refusal = _arming_refusal(account)
    if refusal:
        log.warning("[%s] %s", account.id, refusal)
        alerting.alert(f"{account.id}: copy not taken. {refusal}", level="WARN")
        return None

    if cmd_type == "OPEN":
        refusal = _concurrent_risk_refusal(account, payload.get("risk_amount"))
        if refusal:
            log.warning("[%s] %s", account.id, refusal)
            alerting.alert(f"{account.id}: copy not taken. {refusal}", level="WARN")
            return None

    cmd_id = insert_command(
        signal_id=signal_id,
        account_id=account.id,
        platform="MT5",
        command_type=cmd_type,
        payload=payload,
        fallback_sized=fallback,
    )

    if fallback:
        log.warning(
            "[%s] Command %d FALLBACK-SIZED (no SL on main trade, symbol=%s)",
            account.id, cmd_id, signal.symbol,
        )

    _update_position_tracking(signal, account)
    return cmd_id


# ---------------------------------------------------------------------------
# Payload builder
# ---------------------------------------------------------------------------

def _build_payload(
    signal: TradeSignal,
    account: AccountConfig,
) -> Tuple[str, Optional[Dict[str, Any]], bool]:
    """Returns (command_type, payload_dict, fallback_sized)."""
    mapped_symbol = resolve_symbol(signal.symbol, account)
    fallback = False

    if signal.event_type == "OPEN":
        direction, sl, tp = _maybe_invert(
            account, signal.direction, signal.entry_price, signal.sl, signal.tp
        )
        sl_pips, fallback = get_sl_pips(signal.symbol, signal.entry_price, sl)
        risk_amount = calculate_risk_amount(account)

        payload: Dict[str, Any] = {
            "sl_distance":  _sl_distance(signal.symbol, sl_pips),
            "symbol":       mapped_symbol,
            "direction":    direction,
            "volume":       0,           # Executor calculates from risk_amount + sl_pips
            "risk_amount":  risk_amount,
            "sl_pips":      sl_pips,
            "sl":           sl or 0,
            "tp":           tp or 0,
            "entry_price":  signal.entry_price or 0,
            "order_type":   signal.order_type,
            "main_ticket":  signal.ticket_id,
            "position_id":  signal.position_id or signal.ticket_id,
            "main_volume":  signal.volume or 0,
            # Account-level caps: SnapLots() in the Executor only ever applied
            # the broker's symbol limits, so these were silently unenforced.
            "max_lot":      account.max_lot,
            "min_lot":      account.min_lot,
        }
        return ("OPEN", payload, fallback)

    if signal.event_type == "CLOSE":
        main_ticket = signal.position_id or signal.ticket_id
        return ("CLOSE", {
            "symbol":       mapped_symbol,
            "main_ticket":  main_ticket,
            "clone_ticket": _clone_ticket(account.id, main_ticket),
        }, False)

    if signal.event_type == "PARTIAL_CLOSE":
        main_ticket   = signal.position_id or signal.ticket_id
        close_volume  = _proportional_close_volume(
            account.id, main_ticket, signal.close_volume, signal.volume
        )
        if close_volume is None:
            log.warning(
                "[%s] Cannot compute proportional close for %s: skipping",
                account.id, main_ticket,
            )
            return ("PARTIAL_CLOSE", None, False)
        return ("PARTIAL_CLOSE", {
            "symbol":       mapped_symbol,
            "main_ticket":  main_ticket,
            "clone_ticket": _clone_ticket(account.id, main_ticket),
            "close_volume": close_volume,
        }, False)

    if signal.event_type == "MODIFY_SLTP":
        # For inverse accounts: re-invert using the stored entry price
        sl, tp = signal.sl, signal.tp
        pos = get_clone_position(account.id, signal.ticket_id)
        # Follow how THIS position was opened, not the current toggle: flipping
        # "inverse" while trades are open used to mirror stops onto positions
        # opened same-side (and vice versa), putting SL on the wrong side.
        inverted = _was_inverted(account, signal.direction, pos.get("direction") if pos else None)
        if inverted:
            entry = pos.get("entry_price") if pos else None
            if entry:
                _, sl, tp = _maybe_invert(account, signal.direction, entry, sl, tp, force=True)
            else:
                log.warning(
                    "[%s] MODIFY_SLTP: no entry_price in DB for %s, "
                    "sending raw SL/TP to inverse account",
                    account.id, signal.ticket_id,
                )
        # During a news window the clone's TP is deliberately removed. A master
        # SL move (e.g. trailing stop) used to put the TP straight back.
        if tp and news_guard.is_blocked(signal.symbol):
            database.update_news_tp_backup(
                account.id, signal.ticket_id, tp, mapped_symbol, sl or None)
            tp = 0
        return ("MODIFY_SLTP", {
            "symbol":       mapped_symbol,
            "main_ticket":  signal.ticket_id,
            "clone_ticket": _clone_ticket(account.id, signal.ticket_id),
            "sl":           sl or 0,
            "tp":           tp or 0,
        }, False)

    if signal.event_type == "PENDING_PLACE":
        direction, sl, tp = _maybe_invert(
            account, signal.direction, signal.entry_price, signal.sl, signal.tp
        )
        sl_pips, fallback = get_sl_pips(signal.symbol, signal.entry_price, sl)
        risk_amount = calculate_risk_amount(account)
        order_type = signal.order_type
        if account.inverse:
            # A BUY LIMIT below price flipped to SELL must become a SELL STOP
            # at the same level: a SELL LIMIT below price is rejected.
            order_type = {"LIMIT": "STOP", "STOP": "LIMIT"}.get(order_type, order_type)
            if order_type == "STOP_LIMIT":
                log.warning("[%s] Inverse STOP_LIMIT not supported: skipped", account.id)
                return ("PENDING_PLACE", None, False)
        return ("PENDING_PLACE", {
            "sl_distance":  _sl_distance(signal.symbol, sl_pips),
            "stoplimit_price": signal.stoplimit_price or 0,
            "max_lot":      account.max_lot,
            "min_lot":      account.min_lot,
            "symbol":       mapped_symbol,
            "direction":    direction,
            "volume":       0,
            "risk_amount":  risk_amount,
            "sl_pips":      sl_pips,
            "entry_price":  signal.entry_price or 0,
            "sl":           sl or 0,
            "tp":           tp or 0,
            "order_type":   order_type,
            "main_ticket":  signal.ticket_id,
        }, fallback)

    if signal.event_type == "PENDING_MODIFY":
        sl, tp = signal.sl, signal.tp
        placed = database.find_command_payload(account.id, "PENDING_PLACE", signal.ticket_id)
        if placed is None:
            log.info("[%s] PENDING_MODIFY for %s: order was never copied, skipped",
                     account.id, signal.ticket_id)
            return ("PENDING_MODIFY", None, False)
        if _was_inverted(account, signal.direction, placed.get("direction")):
            # A pending order's SL/TP are mirrored around its (new) entry price.
            _, sl, tp = _maybe_invert(account, signal.direction, signal.entry_price,
                                      sl, tp, force=True)
        return ("PENDING_MODIFY", {
            "symbol":       mapped_symbol,
            "main_ticket":  signal.ticket_id,
            "clone_ticket": _clone_ticket(account.id, signal.ticket_id),
            "entry_price":  signal.entry_price or 0,
            "sl":           sl or 0,
            "tp":           tp or 0,
        }, False)

    if signal.event_type == "PENDING_CANCEL":
        return ("PENDING_CANCEL", {
            "symbol":       mapped_symbol,
            "main_ticket":  signal.ticket_id,
            "clone_ticket": _clone_ticket(account.id, signal.ticket_id),
        }, False)

    log.warning("Unknown event_type '%s' for MT5 adapter", signal.event_type)
    return (signal.event_type, None, False)


def _clone_ticket(account_id: str, main_ticket: str) -> str:
    """The clone's own MT5 ticket for this master position, if we know it.

    The Executor finds its positions by this first. Searching by the order
    comment is the fallback, and only works on brokers that keep comments
    intact: plenty of live brokers rewrite or strip them.
    """
    pos = get_clone_position(account_id, str(main_ticket))
    return str(pos.get("clone_ticket") or "") if pos else ""


def _was_inverted(account: AccountConfig, main_dir: Optional[str],
                  clone_dir: Optional[str]) -> bool:
    if main_dir and clone_dir:
        return main_dir != clone_dir
    return account.inverse


def _sl_distance(symbol: str, sl_pips: Optional[float]) -> float:
    """Stop distance in PRICE units. The Executor sizes from this directly,
    instead of converting pips back with point*10, which is wrong for any
    symbol that isn't a 5/3-digit FX pair (metals, indices, 4-digit feeds)."""
    if not sl_pips:
        return 0.0
    pip_size = get_instrument(symbol).get("pip_size", 0.0001)
    return round(sl_pips * pip_size, 10)


# ---------------------------------------------------------------------------
# Inversion logic
# ---------------------------------------------------------------------------

def _arming_refusal(account: AccountConfig) -> Optional[str]:
    """A live account copies nothing until a human arms it for today.

    Demo accounts are unaffected. This is the last thing standing between a
    mistyped login and a real order, so it is checked for every command type,
    not just opens.
    """
    if not account.live:
        return None
    state = armed_state(account.id)
    if state["armed"]:
        return None
    if state["expired"]:
        return ("this account is live and was armed on an earlier trading day. "
                "Arm it again in the dashboard to resume copying.")
    return ("this account is marked live and has not been armed. "
            "Arm it in the dashboard to let copies through.")


def _concurrent_risk_refusal(account: AccountConfig,
                             new_risk: Optional[float]) -> Optional[str]:
    """Why this copy must not be opened, if total open risk would be too high.

    risk_pct caps one trade. Without this, five copies at 0.5 percent put 2.5
    percent at risk at once, and the daily loss limit only notices afterwards.
    """
    cap_pct = account.max_concurrent_risk_pct
    if not cap_pct or not account.current_balance:
        return None
    cap = account.current_balance * cap_pct / 100.0
    already = open_risk_total(account.id)
    if already + (new_risk or 0.0) <= cap:
        return None
    return (f"open risk would reach {already + (new_risk or 0.0):.2f} of a "
            f"{cap:.2f} cap ({cap_pct}% of balance); {already:.2f} is already at "
            f"risk on open copies")


def _maybe_invert(
    account: AccountConfig,
    direction: Optional[str],
    entry: Optional[float],
    sl: Optional[float],
    tp: Optional[float],
    force: bool = False,
) -> Tuple[Optional[str], Optional[float], Optional[float]]:
    """
    If account.inverse is True, flip direction and mirror SL/TP around entry.

    Mirroring: preserve pip distance, flip side.
      BUY  entry=1.0875, SL=1.0845 (30 pip below), TP=1.0935 (60 pip above)
      →
      SELL entry=1.0875, SL=1.0905 (30 pip above), TP=1.0815 (60 pip below)
    """
    if not (account.inverse or force):
        return direction, sl, tp

    inv_direction = "SELL" if direction == "BUY" else "BUY" if direction == "SELL" else direction

    if not entry:
        return inv_direction, sl, tp   # can't mirror without entry: leave as-is

    inv_sl: Optional[float] = None
    inv_tp: Optional[float] = None

    if sl:
        dist = abs(entry - sl)
        inv_sl = entry + dist if inv_direction == "SELL" else entry - dist

    if tp:
        dist = abs(tp - entry)
        inv_tp = entry - dist if inv_direction == "SELL" else entry + dist

    return inv_direction, inv_sl, inv_tp


# ---------------------------------------------------------------------------
# Proportional partial close
# ---------------------------------------------------------------------------

def _proportional_close_volume(
    account_id: str,
    main_ticket: str,
    close_volume_main: Optional[float],
    main_total_volume: Optional[float],
) -> Optional[float]:
    """
    Scale the partial close volume from main-account units to clone-account units.

    close_ratio = close_volume_main / main_total_volume
    clone_close  = close_ratio * clone_current_volume

    Both inputs used to be unavailable in practice: the Watcher never sent the
    master's total volume, and the clone's own volume was overwritten with 0.
    Both are now supplied, with the stored main_volume as a fallback for
    signals emitted by an older Watcher build.
    """
    if not close_volume_main or close_volume_main <= 0:
        log.warning(
            "[%s] Partial close for %s carried no close_volume", account_id, main_ticket
        )
        return None

    pos = get_clone_position(account_id, main_ticket)
    if not pos:
        log.warning(
            "[%s] Partial close for %s: no tracked clone position",
            account_id, main_ticket,
        )
        return None

    # Prefer the volume on the signal; fall back to what was recorded at open.
    total = main_total_volume or pos.get("main_volume")
    if not total or total <= 0:
        log.error(
            "[%s] Partial close for %s: master total volume unknown "
            "(signal=%s, stored=%s): cannot compute ratio",
            account_id, main_ticket, main_total_volume, pos.get("main_volume"),
        )
        return None

    clone_volume = pos.get("volume") or 0
    if clone_volume <= 0:
        log.error(
            "[%s] Partial close for %s: clone volume unknown: the Executor "
            "never reported a fill size for this position",
            account_id, main_ticket,
        )
        return None

    ratio = min(close_volume_main / total, 1.0)
    return round(ratio * clone_volume, 2)


# ---------------------------------------------------------------------------
# Position tracking
# ---------------------------------------------------------------------------

def _update_position_tracking(signal: TradeSignal, account: AccountConfig):
    mapped_symbol = resolve_symbol(signal.symbol, account)
    main_ticket   = signal.position_id or signal.ticket_id

    if signal.event_type in ("OPEN", "RECONCILE"):
        direction, sl, tp = _maybe_invert(
            account, signal.direction, signal.entry_price, signal.sl, signal.tp
        )
        upsert_clone_position(
            account_id=account.id,
            main_ticket=main_ticket,
            clone_ticket=None,
            risk_amount=calculate_risk_amount(account),
            # The clone's own size is not known until the Executor reports a
            # fill. This used to be seeded with the MASTER's volume, which is
            # a different number entirely, and was then overwritten with 0.
            volume=0,
            main_volume=signal.volume or 0,
            symbol=mapped_symbol,
            direction=direction or "",
            entry_price=signal.entry_price,
            sl=sl,
            tp=tp,
        )
