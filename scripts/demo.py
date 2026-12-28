#!/usr/bin/env python3
"""Run the Hub with simulated accounts, to see and test everything without MetaTrader.

    python scripts/demo.py

It starts a Hub on its own port with its own database (data/demo.db), so your
real record in data/hub.db is never touched, then plays the part of WatcherEA
on the main account and ExecutorEA on each clone: opens, stop moves, partial
closes, closes with a profit or loss, one failure, and a position left open.

To drive a Hub that is already running instead, with real accounts waiting:

    python scripts/demo.py --hub http://127.0.0.1:5001

That writes into whatever database that Hub uses. Use it on purpose, not by
accident.
"""
import argparse
import json
import os
import random
import sys
import threading
import time
import urllib.error
import urllib.request
from datetime import datetime, timedelta, timezone
from pathlib import Path

def _utcnow():
    """Naive UTC, matching SQLite's datetime('now')."""
    return datetime.now(timezone.utc).replace(tzinfo=None)


ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

MAIN_LOGIN = "10000001"          # stand-in for the main account


def post(base, path, body, token=""):
    data = json.dumps(body).encode()
    headers = {"Content-Type": "application/json"}
    if token:
        headers["X-Hub-Token"] = token
    req = urllib.request.Request(base + path, data, headers)
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read() or b"{}")


def get(base, path, token=""):
    req = urllib.request.Request(base + path)
    if token:
        req.add_header("X-Hub-Token", token)
    with urllib.request.urlopen(req, timeout=10) as r:
        return json.loads(r.read() or b"{}")


class FakeWatcher:
    """Posts the events WatcherEA would post for the main account."""

    def __init__(self, base, token=""):
        self.base, self.token, self.seq = base, token, 0

    def send(self, **event):
        self.seq += 1
        event.setdefault("timestamp", _utcnow().strftime("%Y.%m.%d %H:%M:%S"))
        event["event_id"] = f"{MAIN_LOGIN}-{int(time.time())}-{self.seq}"
        return post(self.base, "/signal", event, self.token)

    def snapshot(self, positions=()):
        self.send(event_type="RECONCILE_BEGIN", symbol="", ticket_id="0")
        for p in positions:
            self.send(event_type="RECONCILE", order_type="MARKET", **p)
        self.send(event_type="RECONCILE_END", symbol="", ticket_id="0")


class FakeExecutor:
    """Checks in and answers commands the way ExecutorEA would."""

    def __init__(self, base, account_id, login, balance, currency, token="", dry_run=False):
        self.base, self.id, self.login = base, account_id, str(login)
        self.balance, self.equity = balance, balance
        self.currency, self.token, self.dry_run = currency, token, dry_run
        self.tickets, self.next_ticket = {}, 500000 + random.randint(0, 9999)
        self.fail_next = False

    def poll(self):
        body = {"balance": round(self.balance, 2), "equity": round(self.equity, 2),
                "account_id": self.id, "currency": self.currency,
                "login": self.login, "dry_run": self.dry_run, "ea_version": "sim"}
        return post(self.base, f"/commands/{self.id}/pending", body, self.token)

    def work(self, profit_for_close=None):
        """Fetch pending commands and answer each one. Returns how many."""
        done = 0
        for cmd in self.poll():
            done += 1
            kind, key = cmd.get("type"), str(cmd.get("position_id") or cmd.get("main_ticket"))
            result = {"status": "SUCCESS", "account_id": self.id, "clone_ticket": "",
                      "volume": 0.0, "message": ""}

            if kind in ("OPEN", "PENDING_PLACE"):
                if self.fail_next:
                    self.fail_next = False
                    result.update(status="FAILED", message=(
                        "Insufficient free margin for 3.40 lots: needs 11900.00, free 8400.00"))
                else:
                    self.next_ticket += 1
                    lots = round(max(0.01, (cmd.get("risk_amount") or 250)
                                     / max(1.0, (cmd.get("sl_pips") or 30) * 10)), 2)
                    self.tickets[key] = str(self.next_ticket)
                    result.update(clone_ticket=str(self.next_ticket), volume=lots,
                                  message=f"Opened {cmd.get('direction')} {lots:.2f} lots. "
                                          f"Ticket={self.next_ticket}")
            elif kind == "MODIFY_SLTP":
                result.update(clone_ticket=self.tickets.get(key, ""),
                              message=f"Modified SL={cmd.get('sl')} TP={cmd.get('tp')}")
            elif kind in ("CLOSE", "PARTIAL_CLOSE"):
                net = profit_for_close if profit_for_close is not None else 0.0
                self.balance += net
                self.equity = self.balance
                result.update(clone_ticket=self.tickets.get(key, ""),
                              volume=float(cmd.get("close_volume") or 0.0),
                              profit=round(net, 2), swap=0.0,
                              commission=round(-abs(net) * 0.01, 2),
                              close_price=1.0901,
                              message=("Partial close OK" if kind == "PARTIAL_CLOSE"
                                       else f"Closed position, net {net:.2f}"))
            else:
                result["message"] = f"{kind} acknowledged"

            post(self.base, f"/commands/{cmd['id']}/result", result, self.token)
        return done


def load_accounts():
    import yaml
    raw = yaml.safe_load((ROOT / "config" / "accounts.yaml").read_text()) or {}
    out = []
    for acct_id, cfg in (raw.get("accounts") or {}).items():
        if cfg.get("enabled", True):
            out.append((acct_id, cfg.get("login") or "0"))
    return out


def seed_history(days, accounts):
    """Fill a few months of closed trades so the track record has something in it."""
    from hub import database
    random.seed(11)
    symbols = ["EURUSD", "GBPUSD", "USDJPY", "GBPJPY", "AUDUSD", "XAUUSD"]
    with database.get_db() as conn:
        for day in range(days, 0, -1):
            if random.random() < 0.3:
                continue
            for _ in range(random.randint(1, 3)):
                acct = random.choice(accounts)[0]
                risk = random.choice([250.0, 500.0])
                win = random.random() < 0.45
                net = round(risk * random.uniform(1.1, 2.4), 2) if win \
                    else -round(risk * random.uniform(0.3, 1.0), 2)
                conn.execute(
                    """INSERT INTO trades (account_id, main_ticket, clone_ticket, symbol,
                       direction, volume, opened_at, closed_at, entry_price, close_price,
                       profit, swap, commission, net, risk_amount, currency, partial)
                       VALUES (?,?,?,?,?,?,datetime('now',?),datetime('now',?),?,?,?,?,?,?,?,?,0)""",
                    (acct, str(900000 + day), str(800000 + day), random.choice(symbols),
                     random.choice(["BUY", "SELL"]), round(random.uniform(0.2, 1.5), 2),
                     f"-{day} days", f"-{day} days", 1.1, 1.1,
                     net, 0.0, round(-random.uniform(2, 6), 2), net, risk, "USD"))


def play(base, accounts, token="", pause=1.2):
    """One full cycle: open, move the stop, take half off, close, leave one open."""
    watcher = FakeWatcher(base, token)
    execs = [FakeExecutor(base, acct, login, 100000.0, "USD", token) for acct, login in accounts]

    print("  check-in from", ", ".join(e.id for e in execs))
    for e in execs:
        e.work()
    watcher.snapshot()
    time.sleep(pause)

    print("  main opens EURUSD 0.20 BUY with a 30 pip stop")
    watcher.send(event_type="OPEN", symbol="EURUSD", direction="BUY", volume=0.20,
                 entry_price=1.0842, sl=1.0812, tp=1.0902,
                 ticket_id="771", position_id="551", order_type="MARKET")
    time.sleep(pause)
    for e in execs:
        e.work()

    print("  main moves the stop to break even")
    watcher.send(event_type="MODIFY_SLTP", symbol="EURUSD", direction="BUY", volume=0.20,
                 sl=1.0842, tp=1.0902, ticket_id="551", position_id="551")
    time.sleep(pause)
    for e in execs:
        e.work()

    print("  main takes half off")
    watcher.send(event_type="PARTIAL_CLOSE", symbol="EURUSD", position_id="551",
                 ticket_id="772", volume=0.20, remaining_volume=0.10,
                 close_volume=0.10, close_price=1.0881)
    time.sleep(pause)
    for e in execs:
        e.work(profit_for_close=186.40)

    print("  main closes the rest at a profit")
    watcher.send(event_type="CLOSE", symbol="EURUSD", position_id="551",
                 ticket_id="773", volume=0.10, close_volume=0.10, close_price=1.0894)
    time.sleep(pause)
    for e in execs:
        e.work(profit_for_close=204.10)

    print("  main opens GBPJPY, and one account cannot take it (margin)")
    execs[0].fail_next = True
    watcher.send(event_type="OPEN", symbol="GBPJPY", direction="SELL", volume=0.30,
                 entry_price=198.42, sl=198.92, tp=197.42,
                 ticket_id="774", position_id="552", order_type="MARKET")
    time.sleep(pause)
    for e in execs:
        e.work()
    watcher.snapshot([{"symbol": "GBPJPY", "direction": "SELL", "volume": 0.30,
                       "ticket_id": "552", "position_id": "552"}])
    for e in execs:
        e.work()


def main():
    ap = argparse.ArgumentParser(description=__doc__,
                                 formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("--hub", help="drive a Hub that is already running instead of starting one")
    ap.add_argument("--port", type=int, default=5002)
    ap.add_argument("--db", default="data/demo.db")
    ap.add_argument("--history-days", type=int, default=90,
                    help="days of closed trades to seed (own database only)")
    ap.add_argument("--token", default=os.getenv("HUB_AUTH_TOKEN", ""))
    args = ap.parse_args()

    accounts = load_accounts()
    if not accounts:
        sys.exit("No enabled accounts in config/accounts.yaml")

    if args.hub:
        base = args.hub.rstrip("/")
        print(f"Driving the Hub at {base}. These trades go into its database.")
        play(base, accounts, args.token)
        print("Done. Open the dashboard to see the result.")
        return

    os.environ.update(DB_PATH=args.db, HUB_PORT=str(args.port),
                      KILL_SWITCH_PATH="data/KILL_DEMO",
                      MAIN_ACCOUNT_LOGIN=MAIN_LOGIN)
    os.environ.setdefault("CONFIG_DIR", "config")
    os.chdir(ROOT)

    from hub import main as hub_main
    app = hub_main.create_app()
    threading.Thread(target=lambda: app.run(host="127.0.0.1", port=args.port,
                                            threaded=True, use_reloader=False),
                     daemon=True).start()
    time.sleep(2)

    base = f"http://127.0.0.1:{args.port}"
    if args.history_days:
        seed_history(args.history_days, accounts)
        print(f"Seeded {args.history_days} days of closed trades into {args.db}")

    print(f"Demo Hub on {base} (database {args.db}, your real one is untouched)")
    print("Playing a full trade cycle:")
    play(base, accounts)

    status = get(base, "/status")
    perf = get(base, "/performance")
    print("\nNow open", base)
    print("  Open positions: GBPJPY is mirrored to one account and missing on the other")
    print("  Needs attention: one failed command, waiting to be dismissed")
    print("  Activity: every step above, with the outcome per account")
    print("  Profile icon, Performance:",
          perf["periods"]["all"]["trades"], "closed trades on record")
    print("  Accounts:", ", ".join(a["id"] for a in status["accounts"]))
    print("\nLeave this running while you look. Ctrl+C stops it.")
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        print("\nStopped. Delete data/demo.db whenever you like.")


if __name__ == "__main__":
    main()
