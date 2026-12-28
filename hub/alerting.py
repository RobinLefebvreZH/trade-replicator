"""Alert dispatch — Telegram bot and/or generic webhook.

Configure via environment variables:
  ALERT_TELEGRAM_TOKEN   — bot token
  ALERT_TELEGRAM_CHAT_ID — chat/group ID (can be a negative number for groups)
  ALERT_WEBHOOK_URL      — generic POST webhook (optional, fires alongside Telegram)
"""

import logging
import os
import threading
from typing import Optional

import requests

log = logging.getLogger(__name__)

_TELEGRAM_TOKEN = os.getenv("ALERT_TELEGRAM_TOKEN", "")
_TELEGRAM_CHAT  = os.getenv("ALERT_TELEGRAM_CHAT_ID", "")
_WEBHOOK_URL    = os.getenv("ALERT_WEBHOOK_URL", "")


def alert(message: str, level: str = "ERROR"):
    """Fire an alert asynchronously so it never blocks the main thread."""
    threading.Thread(target=_dispatch, args=(message, level), daemon=True).start()


def _dispatch(message: str, level: str):
    prefix = {"ERROR": "🔴", "WARN": "🟡", "INFO": "🟢"}.get(level, "❗")
    full = f"{prefix} Trade Replicator [{level}]\n{message}"

    if _TELEGRAM_TOKEN and _TELEGRAM_CHAT:
        _send_telegram(full)
    if _WEBHOOK_URL:
        _send_webhook(full, level)

    if not _TELEGRAM_TOKEN and not _WEBHOOK_URL:
        log.warning("Alert fired but no transport configured: %s", message)


def _send_telegram(text: str):
    url = f"https://api.telegram.org/bot{_TELEGRAM_TOKEN}/sendMessage"
    try:
        resp = requests.post(
            url,
            json={"chat_id": _TELEGRAM_CHAT, "text": text, "parse_mode": "HTML"},
            timeout=10,
        )
        if not resp.ok:
            log.error("Telegram alert failed %s: %s", resp.status_code, resp.text)
    except Exception as exc:
        log.error("Telegram alert exception: %s", exc)


def _send_webhook(text: str, level: str):
    try:
        requests.post(
            _WEBHOOK_URL,
            json={"message": text, "level": level},
            timeout=10,
        )
    except Exception as exc:
        log.error("Webhook alert exception: %s", exc)
