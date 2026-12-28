import os
import yaml
from pathlib import Path
from typing import Dict, Any, List, Optional

from . import database
from .models import AccountConfig, Platform

_CONFIG_DIR = Path(os.getenv("CONFIG_DIR", "config"))
_accounts: Dict[str, AccountConfig] = {}
_instruments: Dict[str, Any] = {}

# Runtime overrides applied on top of YAML (written by the dashboard)
_runtime_overrides: Dict[str, Dict[str, Any]] = {}


def load_all():
    """Load accounts and instruments from YAML, then re-apply saved overrides.

    Overrides are read back from SQLite so that a toggle flipped in the
    dashboard survives a restart. Previously they lived only in memory, so a
    disabled account quietly came back enabled on the next start.
    """
    global _accounts, _instruments
    _accounts = _load_accounts()
    _instruments = _load_instruments()
    try:
        _runtime_overrides.update(database.load_all_account_overrides())
    except Exception:
        pass
    _apply_runtime_overrides()


def _load_accounts() -> Dict[str, AccountConfig]:
    path = _CONFIG_DIR / "accounts.yaml"
    with open(path) as f:
        raw = yaml.safe_load(f) or {}

    accounts: Dict[str, AccountConfig] = {}
    for acct_id, cfg in raw.get("accounts", {}).items():
        accounts[acct_id] = AccountConfig(
            id=acct_id,
            platform=Platform(cfg.get("platform", "MT5").upper()),
            enabled=cfg.get("enabled", True),
            risk_pct=float(cfg.get("risk_pct", 1.0)),
            max_lot=float(cfg.get("max_lot", 10.0)),
            min_lot=float(cfg.get("min_lot", 0.01)),
            lot_step=float(cfg.get("lot_step", 0.01)),
            daily_loss_limit_pct=float(cfg.get("daily_loss_limit_pct", 5.0)),
            credentials=cfg.get("credentials"),
            terminal_path=cfg.get("terminal_path"),
            symbol_prefix=cfg.get("symbol_prefix", ""),
            symbol_suffix=cfg.get("symbol_suffix", ""),
            symbol_mappings=cfg.get("symbol_mappings", {}),
            inverse=cfg.get("inverse", False),
            login=str(cfg.get("login", "") or ""),
        )
    return accounts


def _load_instruments() -> Dict[str, Any]:
    path = _CONFIG_DIR / "instruments.yaml"
    with open(path) as f:
        raw = yaml.safe_load(f) or {}
    return raw.get("instruments", {})


def _apply_runtime_overrides():
    """Merge DB-stored runtime overrides (set via dashboard) into _accounts."""
    for acct_id, overrides in _runtime_overrides.items():
        if acct_id in _accounts:
            acct = _accounts[acct_id]
            if "enabled"              in overrides: acct.enabled              = overrides["enabled"]
            if "inverse"              in overrides: acct.inverse              = overrides["inverse"]
            if "risk_pct"             in overrides: acct.risk_pct             = overrides["risk_pct"]
            if "daily_loss_limit_pct" in overrides: acct.daily_loss_limit_pct = overrides["daily_loss_limit_pct"]


def apply_account_override(account_id: str, patch: Dict[str, Any]):
    """Apply a runtime override for one account (called by dashboard PATCH route)."""
    if account_id not in _accounts:
        return False
    _runtime_overrides.setdefault(account_id, {}).update(patch)
    _apply_runtime_overrides()
    database.save_account_overrides(account_id, _runtime_overrides[account_id])
    return True


def get_all_accounts() -> List[AccountConfig]:
    return list(_accounts.values())


def get_account(account_id: str) -> Optional[AccountConfig]:
    return _accounts.get(account_id)


def get_instrument(symbol: str) -> Dict[str, Any]:
    """Return instrument config, stripping broker suffix for lookup."""
    # Try exact match first, then strip known suffixes
    if symbol in _instruments:
        return _instruments[symbol]
    base = symbol.rstrip(".abcdefghijklmnopqrstuvwxyz")
    return _instruments.get(base, _instruments.get("DEFAULT", {}))


def resolve_symbol(main_symbol: str, account: AccountConfig) -> str:
    """Apply per-account symbol mapping / prefix / suffix."""
    if main_symbol in account.symbol_mappings:
        return account.symbol_mappings[main_symbol]
    return account.symbol_prefix + main_symbol + account.symbol_suffix
