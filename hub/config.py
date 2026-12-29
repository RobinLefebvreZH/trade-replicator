import logging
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
            max_concurrent_risk_pct=(
                float(cfg["max_concurrent_risk_pct"])
                if cfg.get("max_concurrent_risk_pct") else None),
            credentials=cfg.get("credentials"),
            terminal_path=cfg.get("terminal_path"),
            symbol_prefix=cfg.get("symbol_prefix", ""),
            symbol_suffix=cfg.get("symbol_suffix", ""),
            symbol_mappings=cfg.get("symbol_mappings", {}),
            inverse=cfg.get("inverse", False),
            live=bool(cfg.get("live", False)),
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
            if "live"                 in overrides: acct.live                 = overrides["live"]
            if "risk_pct"             in overrides: acct.risk_pct             = overrides["risk_pct"]
            if "daily_loss_limit_pct" in overrides: acct.daily_loss_limit_pct = overrides["daily_loss_limit_pct"]
            if "max_concurrent_risk_pct" in overrides: acct.max_concurrent_risk_pct = overrides["max_concurrent_risk_pct"]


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


# ---------------------------------------------------------------------------
# Writing accounts.yaml from the dashboard
# ---------------------------------------------------------------------------

import re
import shutil

_ID_RE = re.compile(r"^[a-z0-9][a-z0-9_-]{1,39}$")

_HEADER = """# Clone accounts for the Trade Replicator Hub.
#
# The MAIN account is NOT listed here: it runs WatcherEA and nothing is copied
# to it. Name its login in .env as MAIN_ACCOUNT_LOGIN.
#
# This file is written by the dashboard when accounts are added, edited or
# removed. The previous version is kept as accounts.yaml.bak on every write,
# and comments you add by hand are not preserved.
"""

_WRITABLE = {
    "platform", "login", "enabled", "inverse", "live", "risk_pct", "max_lot", "min_lot",
    "lot_step", "daily_loss_limit_pct", "max_concurrent_risk_pct",
    "symbol_prefix", "symbol_suffix", "symbol_mappings", "terminal_path",
}

_NUMERIC = {
    "risk_pct": (0.01, 10.0), "max_lot": (0.01, 1000.0), "min_lot": (0.01, 1000.0),
    "lot_step": (0.001, 10.0), "daily_loss_limit_pct": (0.1, 50.0),
    "max_concurrent_risk_pct": (0.01, 50.0),
}


class ConfigError(ValueError):
    """A rejected change to accounts.yaml, with a message meant for a person."""


def _accounts_path() -> Path:
    return _CONFIG_DIR / "accounts.yaml"


def _read_raw() -> Dict[str, Any]:
    path = _accounts_path()
    if not path.exists():
        return {"accounts": {}}
    with open(path) as f:
        raw = yaml.safe_load(f) or {}
    raw.setdefault("accounts", {})
    return raw


def _private(path) -> None:
    """Owner-only. accounts.yaml and .env hold logins and secrets, and the
    default umask would leave them readable by every user on a shared box."""
    try:
        os.chmod(path, 0o600)
    except OSError:                        # Windows, or a filesystem without modes
        pass


def secure_existing_files() -> list:
    """Tighten files that already exist, not only the ones we write.

    A config copied in by hand, or created before this existed, would keep the
    umask's permissions forever otherwise.
    """
    fixed = []
    for path in (_accounts_path(), _accounts_path().with_suffix(".yaml.bak"),
                 _env_path()):
        try:
            if path.exists() and (path.stat().st_mode & 0o077):
                _private(path)
                fixed.append(str(path))
        except OSError:
            pass
    return fixed


def _write_raw(raw: Dict[str, Any]):
    """Write accounts.yaml, keeping the previous version beside it."""
    path = _accounts_path()
    path.parent.mkdir(parents=True, exist_ok=True)
    if path.exists():
        shutil.copyfile(path, path.with_suffix(".yaml.bak"))
        _private(path.with_suffix(".yaml.bak"))
    body = yaml.safe_dump(raw, sort_keys=False, default_flow_style=False,
                          allow_unicode=True)
    tmp = path.with_suffix(".yaml.tmp")
    tmp.write_text(_HEADER + "\n" + body)
    _private(tmp)
    tmp.replace(path)                     # replace in one step, never half a file
    _private(path)
    load_all()


def validate_account(account_id: str, cfg: Dict[str, Any],
                     existing: bool = False) -> Dict[str, Any]:
    if not _ID_RE.match(account_id or ""):
        raise ConfigError(
            "The name may use lower-case letters, digits, dash and underscore, "
            "2 to 40 characters. It is what ExecutorEA's InpAccountID must match.")

    clean: Dict[str, Any] = {k: v for k, v in (cfg or {}).items() if k in _WRITABLE}
    clean["platform"] = str(clean.get("platform", "MT5")).upper()
    if clean["platform"] != "MT5":
        raise ConfigError("Only MT5 accounts are supported.")

    login = str(clean.get("login", "") or "").strip()
    if not login.isdigit():
        raise ConfigError("Login must be the MT5 account number, digits only.")
    clean["login"] = login

    for field, (lo, hi) in _NUMERIC.items():
        if field in clean and clean[field] is not None:
            try:
                value = float(clean[field])
            except (TypeError, ValueError):
                raise ConfigError(f"{field} must be a number.")
            if not (lo <= value <= hi):
                raise ConfigError(f"{field} must be between {lo} and {hi}.")
            clean[field] = value

    if float(clean.get("min_lot", 0.01)) > float(clean.get("max_lot", 10.0)):
        raise ConfigError("min_lot cannot be larger than max_lot.")

    clean["enabled"] = bool(clean.get("enabled", True))
    clean["inverse"] = bool(clean.get("inverse", False))
    clean["live"] = bool(clean.get("live", False))
    for field, default in (("symbol_prefix", ""), ("symbol_suffix", "")):
        clean[field] = str(clean.get(field, default) or "")
    if not isinstance(clean.get("symbol_mappings", {}), dict):
        raise ConfigError("symbol_mappings must be a mapping of symbol to symbol.")

    main = os.getenv("MAIN_ACCOUNT_LOGIN", "").strip()
    if main and login and login == main:
        raise ConfigError(
            "That is the main account's login. The main account is watched, "
            "never copied to, so it cannot also be a clone.")

    others = {aid: c for aid, c in _read_raw()["accounts"].items() if aid != account_id}
    for other_id, other in others.items():
        if login and str(other.get("login", "")) == login:
            raise ConfigError(f"Login {login} is already used by {other_id}.")
    if not existing and account_id in _read_raw()["accounts"]:
        raise ConfigError(f"An account named {account_id} already exists.")
    return clean


def save_account(account_id: str, cfg: Dict[str, Any]) -> Dict[str, Any]:
    raw = _read_raw()
    clean = validate_account(account_id, cfg, existing=account_id in raw["accounts"])
    raw["accounts"][account_id] = clean
    _write_raw(raw)
    return clean


def delete_account(account_id: str):
    raw = _read_raw()
    if account_id not in raw["accounts"]:
        raise ConfigError(f"No account named {account_id}.")
    del raw["accounts"][account_id]
    _runtime_overrides.pop(account_id, None)
    _write_raw(raw)


def get_account_raw(account_id: str) -> Optional[Dict[str, Any]]:
    return _read_raw()["accounts"].get(account_id)


def all_accounts_raw() -> Dict[str, Any]:
    return _read_raw()["accounts"]


# ---------------------------------------------------------------------------
# The main account's login lives in .env, not in accounts.yaml
# ---------------------------------------------------------------------------

def _env_path() -> Path:
    return Path(os.getenv("ENV_FILE")
                or Path(__file__).resolve().parent.parent / ".env")


def get_main_login() -> str:
    return os.getenv("MAIN_ACCOUNT_LOGIN", "").strip()


def set_main_login(login: str) -> str:
    """Rewrite only MAIN_ACCOUNT_LOGIN in .env, leaving every other line alone."""
    login = str(login or "").strip()
    if login and not login.isdigit():
        raise ConfigError("The main login must be the MT5 account number, digits only.")
    for acct_id, cfg in all_accounts_raw().items():
        if login and str(cfg.get("login", "")) == login:
            raise ConfigError(
                f"{acct_id} already copies to that login. An account cannot be "
                f"both the main account and a clone.")

    _write_env("MAIN_ACCOUNT_LOGIN", login)
    return login


# ---------------------------------------------------------------------------
# Settings the dashboard may change, written into .env
# ---------------------------------------------------------------------------
# live: takes effect on the next signal. restart: read once at startup.
SETTINGS = {
    "ALERT_TELEGRAM_TOKEN":      {"label": "Telegram bot token", "live": True, "secret": True},
    "ALERT_TELEGRAM_CHAT_ID":    {"label": "Telegram chat ID", "live": True},
    "ALERT_WEBHOOK_URL":         {"label": "Webhook URL", "live": True, "secret": True},
    "NEWS_WINDOW_MINUTES":       {"label": "News guard window, minutes either side",
                                  "live": True, "number": (0, 120), "default": "5"},
    "DISPATCH_TIMEOUT_SECONDS":  {"label": "Re-send a command after, seconds",
                                  "live": True, "number": (30, 3600), "default": "120"},
    "RECONCILE_EVERY_SECONDS":   {"label": "Compare main and clones every, seconds",
                                  "live": True, "number": (60, 86400), "default": "300"},
    "EQUITY_KEEP_DAYS":          {"label": "Keep equity samples for, days",
                                  "live": True, "number": (1, 3650), "default": "30"},
    "HUB_HOST":                  {"label": "Listen on", "live": False,
                                  "default": "127.0.0.1"},
    "HUB_PORT":                  {"label": "Port", "live": False, "number": (1, 65535),
                                  "default": "5001"},
    "HUB_AUTH_TOKEN":            {"label": "Token for access from other machines",
                                  "live": False, "secret": True},
}


def get_settings() -> Dict[str, Any]:
    """Current values. Secrets are reported as set or not set, never returned."""
    out = {}
    for key, meta in SETTINGS.items():
        # Show what is actually in force, not a blank box, when a value has
        # never been written and the code is using its default.
        value = os.getenv(key) or meta.get("default", "")
        out[key] = {
            "label": meta["label"],
            "live": meta["live"],
            "secret": bool(meta.get("secret")),
            "value": ("" if meta.get("secret") else value),
            "is_set": bool(value),
            "number": meta.get("number"),
        }
    return out


# Written by the Hub itself, never offered in the settings form: a password
# hash and a cookie signing key are not things to type into a text box.
INTERNAL_SETTINGS = ("HUB_PASSWORD_HASH", "HUB_SECRET_KEY")


def set_internal(key: str, value: str):
    if key not in INTERNAL_SETTINGS:
        raise ConfigError(f"{key} is not an internal setting.")
    _write_env(key, value)


def set_settings(values: Dict[str, Any]) -> List[str]:
    """Write the given settings into .env. Returns the keys that changed."""
    changed = []
    for key, value in (values or {}).items():
        meta = SETTINGS.get(key)
        if not meta:
            raise ConfigError(f"{key} is not a setting this app can change.")
        value = "" if value is None else str(value).strip()
        bounds = meta.get("number")
        if bounds and value:
            try:
                number = float(value)
            except ValueError:
                raise ConfigError(f"{meta['label']} must be a number.")
            if not (bounds[0] <= number <= bounds[1]):
                raise ConfigError(
                    f"{meta['label']} must be between {bounds[0]} and {bounds[1]}.")
        changed.append(key)
        _write_env(key, value)
    return changed


def _write_env(key: str, value: str):
    path = _env_path()
    # Writing settings is normal; writing them into a checkout that happens to
    # be on the path is not. Say which file is being changed, every time, so a
    # stray write is visible in the log instead of being discovered weeks later.
    logging.getLogger("hub.config").info("Writing %s to %s", key, path)
    lines = path.read_text().splitlines() if path.exists() else []
    out, written = [], False
    for line in lines:
        if line.startswith(f"{key}="):
            out.append(f"{key}={value}")
            written = True
        else:
            out.append(line)
    if not written:
        out.append(f"{key}={value}")
    path.write_text("\n".join(out) + "\n")
    _private(path)
    os.environ[key] = value
