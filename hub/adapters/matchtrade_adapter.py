"""MatchTrader clone adapter — STUB.

Build status: blocked pending broker-issued per-account API credentials
and broker-specific MatchTrader API documentation (auth flow, order
endpoints, rate limits, partial-close and pending-order support).

Once the broker provides those, implement:
  - OAuth / token refresh for each account credential set
  - POST /orders  (open market / pending)
  - PATCH /orders/{id}  (modify SL/TP)
  - DELETE /orders/{id}  (cancel pending)
  - POST /positions/{id}/close  (full or partial close)

Lots are calculated Hub-side using instruments.yaml pip_value_per_lot_usd
since there is no Executor EA on MatchTrader accounts.
"""

import logging
from typing import Any, Dict, Optional

from ..models import AccountConfig, TradeSignal

log = logging.getLogger(__name__)

_NOT_IMPLEMENTED_MSG = (
    "MatchTrader adapter is a stub. "
    "Provide broker API docs and credentials to complete this adapter."
)


def dispatch(
    signal: TradeSignal,
    account: AccountConfig,
    signal_id: int,
) -> Optional[int]:
    log.warning(
        "[%s] MatchTrader dispatch skipped: %s", account.id, _NOT_IMPLEMENTED_MSG
    )
    # Return None — no command created. When the adapter is implemented,
    # it will either call the API directly (returning a command id after
    # recording the result) or store a PENDING command and execute it here.
    return None


# ---------------------------------------------------------------------------
# Placeholder for future implementation
# ---------------------------------------------------------------------------

def _get_token(account: AccountConfig) -> str:
    """Obtain a valid Bearer token for this account's credentials."""
    raise NotImplementedError(_NOT_IMPLEMENTED_MSG)


def _open_order(token: str, payload: Dict[str, Any], base_url: str) -> Dict[str, Any]:
    raise NotImplementedError(_NOT_IMPLEMENTED_MSG)


def _modify_order(token: str, order_id: str, sl: float, tp: float, base_url: str):
    raise NotImplementedError(_NOT_IMPLEMENTED_MSG)


def _close_position(
    token: str, position_id: str, volume: Optional[float], base_url: str
):
    raise NotImplementedError(_NOT_IMPLEMENTED_MSG)
