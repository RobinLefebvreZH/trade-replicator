from dataclasses import dataclass, field
from enum import Enum
from typing import Optional, Dict, Any


class EventType(str, Enum):
    OPEN = "OPEN"
    CLOSE = "CLOSE"
    PARTIAL_CLOSE = "PARTIAL_CLOSE"
    MODIFY_SLTP = "MODIFY_SLTP"
    PENDING_PLACE = "PENDING_PLACE"
    PENDING_MODIFY = "PENDING_MODIFY"
    PENDING_CANCEL = "PENDING_CANCEL"
    RECONCILE = "RECONCILE"


class Platform(str, Enum):
    MT5 = "MT5"


class CommandStatus(str, Enum):
    PENDING = "PENDING"
    DISPATCHED = "DISPATCHED"
    SUCCESS = "SUCCESS"
    FAILED = "FAILED"
    CANCELLED = "CANCELLED"
    SKIPPED = "SKIPPED"


@dataclass
class TradeSignal:
    event_type: EventType
    symbol: str
    ticket_id: str
    timestamp: str
    direction: Optional[str] = None       # "BUY" | "SELL"
    volume: Optional[float] = None
    entry_price: Optional[float] = None
    sl: Optional[float] = None
    tp: Optional[float] = None
    order_type: str = "MARKET"
    position_id: Optional[str] = None
    close_volume: Optional[float] = None  # partial close only
    close_price: Optional[float] = None
    stoplimit_price: Optional[float] = None


@dataclass
class AccountConfig:
    id: str
    platform: Platform
    enabled: bool = True
    risk_pct: float = 1.0
    max_lot: float = 10.0
    min_lot: float = 0.01
    lot_step: float = 0.01
    daily_loss_limit_pct: float = 5.0
    # Refuse a copy that would push total risk on open copies past this.
    max_concurrent_risk_pct: Optional[float] = None
    credentials: Optional[Dict[str, Any]] = None
    terminal_path: Optional[str] = None
    symbol_prefix: str = ""
    symbol_suffix: str = ""
    symbol_mappings: Dict[str, str] = field(default_factory=dict)
    inverse: bool = False          # take the opposite side of every main trade
    # A live account carries real money. It copies nothing until a human arms
    # it for the current trading day by typing its login in the dashboard.
    live: bool = False
    login: str = ""                # MT5 login number this clone must run on
    # Runtime state: filled from DB
    current_balance: Optional[float] = None
    current_equity: Optional[float] = None
    circuit_broken: bool = False


@dataclass
class Command:
    id: int
    signal_id: int
    account_id: str
    platform: str
    command_type: str
    payload: Dict[str, Any]
    status: CommandStatus = CommandStatus.PENDING
    retry_count: int = 0
    fallback_sized: bool = False
