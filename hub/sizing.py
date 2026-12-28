"""Position sizing.

The Hub sends a risk amount and the stop distance; the Executor turns that into
lots using MT5's live tick values, which react to the current exchange rate.
Nothing here guesses a pip value.
"""

from typing import Optional, Tuple

from .config import get_instrument
from .models import AccountConfig


def get_sl_pips(
    symbol: str,
    entry_price: Optional[float],
    sl_price: Optional[float],
) -> Tuple[Optional[float], bool]:
    """
    Returns (sl_pips, fallback_used).
    Returns (None, False) if neither SL nor fallback is configured: caller must skip.
    """
    if entry_price and sl_price and sl_price != 0:
        instr = get_instrument(symbol)
        pip_size = instr.get("pip_size", 0.0001)
        # Round: float division of prices yields artefacts such as
        # 29.999999999998916 for a clean 30-pip stop, which is noise in logs
        # and compounds once the Executor reconstructs a price from this.
        pips = round(abs(entry_price - sl_price) / pip_size, 2)
        return (pips, False)

    # No SL: use configured fallback
    instr = get_instrument(symbol)
    fallback = instr.get("fallback_sl_pips")
    if fallback:
        return (float(fallback), True)

    return (None, False)


def calculate_risk_amount(account: AccountConfig) -> Optional[float]:
    """Dollar risk for this account based on its last-known balance."""
    balance = account.current_balance
    if not balance:
        return None
    return balance * account.risk_pct / 100.0


def _clamp_lots(lots: float, account: AccountConfig) -> float:
    step = account.lot_step or 0.01
    lots = (lots // step) * step   # floor to step
    lots = round(lots, 2)
    if lots < account.min_lot:
        return 0.0   # below minimum: caller should flag
    return min(lots, account.max_lot)
