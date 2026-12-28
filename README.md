# Trade Replicator

A self-hosted trade copier for MetaTrader 5. One **main** account is watched; every trade it makes is mirrored to any number of **clone** accounts, each sized by its own risk and its own balance rather than by the main account's lot size.

- **Hub**: a small Flask service on your machine. It receives events from the main account, turns each one into per-account commands, tracks every copied position, and serves the dashboard. SQLite, no external service, nothing leaves the machine.
- **WatcherEA**: attaches to the main account and publishes trade events. It has no trading permissions and places no orders.
- **ExecutorEA**: attaches to each clone account, polls the Hub for commands and executes them.
- **Risk sizing**: the Hub sends a risk amount and the stop distance; the Executor converts that to lots with MT5's live tick values. A 0.10-lot trade on a 100k main account becomes whatever size risks 0.5% of the clone's own balance over the same stop.
- **Inverse mode**: a clone can take the opposite side of every main trade, with SL and TP mirrored around the entry. Switchable per account while running; open positions keep the side they were opened with.
- **Safety rails**: kill switch, per-account daily-loss circuit breaker measured on the broker's trading day, a live-account arming step, a news guard around high-impact events, retry with backoff, and reconciliation that flags drift between main and clones.
- **Track record**: every close reports its realised profit, swap and commission, so the Hub keeps a real trade history: net P&L, win rate, profit factor, expectancy, average R, drawdown, by period, month and account: exportable as CSV or JSON, or printable as a one-page PDF to show someone.
- **Dashboard**: a status bar that answers "is copying working right now?", the positions mirrored at this moment with any drift flagged, per-account cards and controls, an equity curve, and one activity timeline pairing each main event with what every account did about it: including copy latency. Failed commands stay pinned until dismissed, and an Executor in dry run is labelled everywhere.

```
trade-replicator/
├── hub/                   Flask service
│   ├── main.py            routes, signal fan-out, retry and monitor threads
│   ├── database.py        SQLite schema and queries
│   ├── adapters/          mt5_adapter.py, builds each account's commands
│   ├── news_guard.py      ForexFactory calendar, TP removal around events
│   ├── reconciler.py      main vs clone position drift
│   └── dashboard.html     single-file UI
├── mql5/                  WatcherEA.mq5 · ExecutorEA.mq5
├── config/                accounts.example.yaml · instruments.yaml
├── scripts/               start-hub.bat, run-hub.command, install-autostart.ps1, demo.py
├── docs/                  security.md (threat model, VPS hardening) · windows-setup.md
├── tests/                 85 end-to-end tests, no MetaTrader needed
└── .github/workflows/     CI: tests on Windows and Linux, secret scan
```

## How it works

```
 MAIN terminal                     Hub (127.0.0.1:5001)              CLONE terminal
 ┌───────────────┐   POST /signal  ┌────────────────────┐  POST /commands/<id>/pending
 │  WatcherEA    │ ───────────────►│ idempotency        │◄──────────── ┌─────────────┐
 │  read-only    │                 │ kill switch        │              │ ExecutorEA  │
 └───────────────┘                 │ news guard         │ ────────────►│ sizes lots  │
                                   │ risk sizing        │   commands   │ places order│
                                   │ per-account rules  │              └──────┬──────┘
                                   │ SQLite + dashboard │◄────────────────────┘
                                   └────────────────────┘  POST /commands/<id>/result
```

## What is copied

| On the main account | On each clone |
|---|---|
| Market open | Same symbol, direction (or the opposite, if inverse), sized from the clone's risk and the stop distance |
| Stop-loss / take-profit change | Mirrored, re-inverted where the copy was opened inverse |
| Partial close | The same *proportion* of the clone's own position, not the same lots |
| Full close | Closed; "already closed" counts as success |
| Pending order placed, modified, cancelled or expired | Mirrored; an inverse clone's limit becomes a stop at the same level |
| Position open at Watcher startup | Sent as a snapshot, used for reconciliation only: never copied as a new trade |

## Safety rails

| Rail | What it does |
|---|---|
| Kill switch | Dashboard button, or `touch data/KILL_SWITCH`. New signals stop being executed; nothing already open is touched |
| Daily loss limit | Per account, against the day's starting **equity**, which is what a prop firm's daily rule measures and differs from balance when a position is carried overnight. Trips the account for the rest of the day, clears itself the next day |
| Concurrent risk cap | `max_concurrent_risk_pct` refuses a copy that would put more than that share of the balance at risk across open copies at once. `risk_pct` caps one trade; this caps them together |
| Broker trading day | Every daily figure is keyed on the broker's date, not the Hub machine's. Each EA reports its server's UTC offset at check-in, so the limit rolls over when the broker's day does |
| Live-account arming | An account marked **real money** copies nothing until its login is typed back in the dashboard, and the arming lapses at the end of the broker's trading day |
| Symbol pre-flight | "Check symbols" asks the Executor whether its broker offers each symbol the main account trades, before a trade depends on it |
| News guard | ±5 min around high-impact calendar events: new opens on affected pairs are blocked and clone take-profits are removed, then restored |
| Wrong-account guards | The Hub only accepts signals from the configured main login, and only serves commands to an Executor on that account's own login. Both EAs refuse to start on the wrong login |
| Netting guard | The Executor refuses to run on a netting account, where per-copy tracking cannot work |
| Margin and stop checks | A copy that would exceed free margin is skipped with a clear message; a stop inside the broker's minimum distance is widened and the lots recomputed so the risk stays what was configured |
| Reconciliation | Every 5 minutes, main positions versus clone positions; drift raises one alert, not one per pass |
| Alerts | Telegram and/or a generic webhook for circuit breakers, failed commands, drift and stale accounts |

## Quick start (Windows)

Requirements: Python 3.10+, and MetaTrader 5 installed **twice**: one terminal per account. See [docs/windows-setup.md](docs/windows-setup.md).

```bat
git clone https://github.com/RobinLefebvreZH/trade-replicator.git
cd trade-replicator
copy .env.example .env
copy config\accounts.example.yaml config\accounts.yaml
pip install --require-hashes -r requirements.txt
scripts\start-hub.bat
```

Edit `.env` (`MAIN_ACCOUNT_LOGIN`) and `config\accounts.yaml` (one block per clone, each with its `login` and `risk_pct`), then open http://127.0.0.1:5001.

On macOS, `scripts/run-hub.command` does the same thing.

## Try it without MetaTrader

```bash
python scripts/demo.py
```

It starts a second Hub on port 5002 with its own database (`data/demo.db`), seeds
a few months of closed trades, then plays the part of WatcherEA and ExecutorEA:
an open, a stop moved to break even, a partial close, a close in profit, one
account that cannot take a trade for lack of margin, and a position left open.
Your real database is untouched. Open http://127.0.0.1:5002 and every part of
the dashboard has something in it, including the track record behind the profile
icon. Ctrl+C stops it, and `data/demo.db` can be deleted afterwards.

To drive a Hub that is already running, with your real accounts attached:
`python scripts/demo.py --hub http://127.0.0.1:5001`. Those trades go into that
Hub's record, so do it on purpose.

## Quick start (the EAs)

1. In each terminal: **File → Open Data Folder**, copy `mql5\*.mq5` into `MQL5\Experts\`, open MetaEditor (F4) and compile both (F7).
2. **Tools → Options → Expert Advisors**: tick *Allow WebRequest for listed URL* and add `http://127.0.0.1:5001`. Turn on **Algo Trading**.
3. Main terminal: attach **WatcherEA**, set `InpMainLogin` to the main account's login.
4. Clone terminal: attach **ExecutorEA**, set `InpAccountID` to the key in `accounts.yaml`, `InpExpectedLogin` to that account's login, and leave `InpDryRun = true` for the first run: it logs what it would do and places nothing.
5. Place a small trade with a stop on the main account. The dashboard shows the signal, the command and the result.

| EA | Input | Meaning |
|---|---|---|
| Both | `InpHubURL` / `InpHubBaseURL` | Where the Hub listens. `127.0.0.1:5001` by default; the dashboard prints the address actually in use |
| Both | `InpHubToken` | Only needed when the Hub runs on another machine |
| WatcherEA | `InpMainLogin` | Refuse to start on any other login (0 = no check) |
| WatcherEA | `InpReconcileEveryMin` | How often the full position snapshot is re-sent |
| ExecutorEA | `InpAccountID` | Must match the key in `accounts.yaml` |
| ExecutorEA | `InpExpectedLogin` | Refuse to start on any other login (0 = no check) |
| ExecutorEA | `InpDryRun` | `true` logs commands and places nothing |
| ExecutorEA | `InpMarginBuffer` | Share of free margin one copy may use (default 0.90) |
| ExecutorEA | `InpAllowNetting` | Only for a netting account, where per-copy tracking cannot work |

Dry run and the EA version travel with every check-in, so the dashboard can say
plainly which accounts are only simulating.

## Managing accounts

The Accounts section is the editor. The main account sits first, in a red frame
with a crown: it is watched by WatcherEA and nothing is ever copied to it, so it
has no risk settings. Click it to set its login, which is written to
`MAIN_ACCOUNT_LOGIN` in `.env`.

Every other card is a clone. "Add an account" asks for a name, the MT5 login,
risk per trade, the daily loss limit, lot bounds, a symbol suffix, a cap on risk
across open copies, and the copy mode. Under "Symbol names at this broker" you
can map a symbol one to one, as `EURUSD=EURUSD.a`, which is the usual reason a
copy fails at a new broker. "Edit" changes any of those, "Remove" takes two
clicks, and "Test connection" reports whether an Executor is really checked in,
its version, its login, whether it is in dry run, and the broker day its limits
are keyed on. "Check symbols" asks that Executor whether its broker offers the
symbols the main account trades, which is the cheapest way to catch a suffix
mismatch before a trade depends on it.

An account set to **real money** carries one extra step: it copies nothing
until you type its login into the card and arm it, and the arming lapses at the
end of the broker's trading day. Demo accounts are unaffected.

Alerts, timings and the news window are editable in the app too, under the
profile icon, Settings. They are written to `.env`; the ones that are read once
at startup say so.

The Hub refuses changes that would misconfigure copying: a name that is not
usable as ExecutorEA's `InpAccountID`, a login already used by another account,
a clone that reuses the main account's login, `min_lot` above `max_lot`, or risk
outside 0.01 to 10 percent. Removing an account that still holds open copies is
refused as well, since those positions would be left untracked on the broker.
Pausing is usually what is meant, and the message says so.

Edits are written to `config/accounts.yaml`, with the previous version kept as
`config/accounts.yaml.bak`. Comments you add to that file by hand are not
preserved. The Hub reloads the file immediately, so the next signal uses the new
settings, and nothing needs restarting.

## Tested

`python tests/test_hub.py` runs 85 end-to-end tests against a real Flask test
client and a throwaway SQLite database. No MetaTrader, no network, about one
second. They cover:

| Area | What is asserted |
|---|---|
| Sizing | Risk amount from balance and stop distance, lot bounds, fallback sizing when the main trade has no stop, risk filled in when the balance was unknown at signal time |
| Idempotency | A replayed `event_id` creates no second command; a re-sent result does not double-count |
| Wrong account | Signals from a clone login are refused; an Executor on the wrong login gets nothing |
| Circuit breaker | Trips on the daily limit, measured from starting equity, and clears on the next broker day |
| Concurrent risk | A copy that would push total open risk past the cap is refused, and allowed again once a copy closes |
| Live arming | An unarmed live account receives nothing, arming needs the login typed back, arming lapses with the trading day, demo accounts are unaffected |
| Broker day | The trading day follows the EA's reported server offset, not the host clock |
| Symbol pre-flight | The check is queued, answered, stored, and surfaced as a problem on the card |
| Inverse mode | Side, SL and TP mirrored around entry; limit orders become stops |
| News guard | Opens blocked and take-profits removed inside the window, restored after |
| Retry | Retryable errors back off and retry; a cancelled command is never resurrected; non-retryable errors stop at once |
| Config editing | Add, edit, remove and validate accounts; duplicate logins refused; the main login cannot also be a clone; settings written to `.env` with bounds |
| Reporting | Performance by period, trade history, CSV and JSON export, activity with latency |
| Security | Cross-site writes refused, JSON content type required on writes, DNS rebinding refused including IPv6 literals, oversized bodies refused, constant-time token comparison, dashboard password with sign-in throttling, EA routes matched exactly, forged sessions rejected, CSV export escaped against formula injection, token refused in query strings, audit trail, rate limiting, config owner-only, non-loopback bind refused without a token |

Verified by hand as well: a live Hub driven over HTTP with two accounts, one
demo and one marked live, through arm, copy, disarm and refuse; the dashboard
screenshotted at 1280px and 390px with no console errors; and one real copy
executed end to end on two MetaQuotes demo accounts, a main BUY mirrored as a
clone SELL in inverse mode.

## Security

The Hub never holds a broker password. Both EAs run inside terminals you logged
into yourself, so the only credentials in this project are its own. A cloud
copier has to hold the keys to your accounts; this one has nothing to steal
that would let anyone log in as you.

On top of that: writes carrying a cross-site origin are refused, so no page you
visit can drive the Hub on loopback; the `Host` header is pinned, which blocks
DNS rebinding; `.env`, `accounts.yaml` and the database are owner-only; an
optional dashboard password gates every human route with a signed
`HttpOnly`, `SameSite=Strict` session; every act that moves money, risk or
access is written to an append-only audit trail; and the Hub refuses to listen
on a network address without a token and a deliberate acknowledgement that
there is no TLS.

It was then attacked on purpose, which found six holes, including one that
really worked: a cross-site write with no `Origin` header armed a live account.
All six are fixed and tested, and `docs/security.md` lists them with what each
one let through. What it does not do matters as much, and
**[docs/security.md](docs/security.md)** says so plainly: it does not protect
against someone with an account on the machine, there is no encryption on the
wire without a tunnel, and nothing here has been audited. That document also
carries the VPS hardening steps, which matter more than the application does.

## Known limitations

- **No MetaTrader in CI.** Everything above the EA boundary is tested; the MQL5
  side is exercised by hand on demo accounts. A compile error in an EA will not
  be caught by the test suite.
- **One terminal per login on macOS.** MT5 under Wine runs one login at a time,
  so the main and clone accounts have to be switched between. Windows runs two
  installations side by side.
- **Hedging accounts only.** The Executor refuses to run on a netting account,
  where one position per symbol makes per-copy tracking impossible.
- **The Hub trusts its own machine.** Anyone with an account on it can read the
  database and the config. The machine is the security boundary.
- **No TLS.** Across a network, use an SSH tunnel, a VPN or a TLS proxy. The
  Hub refuses to listen on a network address unless you say you understand that.
- **Lightly attacked, not audited.** The defences were attacked deliberately
  and six holes were found and fixed, each with a test named after it. That is
  not the same as a professional audit.
- **The news guard needs the internet.** If the ForexFactory calendar cannot be
  downloaded, the guard says so loudly and trades are not protected meanwhile.
- **Slippage is not modelled.** A copy is placed at market when the command is
  polled, usually within a second, but the fill is whatever the clone broker
  gives.
- **2FA is manual.** A person must complete any broker login prompt after a
  terminal restart; the Hub cannot do it.
- **One main account.** Several mains publishing into one Hub is not supported.

## Next steps

1. Two weeks of demo running with alerts configured, reviewing every failed command.
2. A restart test under load: kill the Hub mid-trade, confirm nothing is copied twice.
3. Set a dashboard password, and read [docs/security.md](docs/security.md)
   before anything faces a network.
4. Move the Hub to a Windows VPS with `install-autostart.ps1` so the terminals stay up.
5. First real account at the smallest risk the broker allows, marked **real money**
   so it has to be armed, left in dry run for a day before arming.
6. Symbol pre-flight against the real broker before the first armed day.
7. Settle the prop-firm question in writing before copying to a funded account.

## Before real money: checklist

- [ ] Two weeks on demo with alerts configured, reviewing every failed command.
- [ ] Clone accounts are **hedging**, not netting.
- [ ] Symbol names checked against the clone broker with **Check symbols** on the account card.
- [ ] The account marked **real money** in the editor, so it cannot copy unarmed.
- [ ] A restart test: kill the Hub mid-trade and confirm nothing is copied twice.
- [ ] `risk_pct` and `daily_loss_limit_pct` set deliberately for each account.
- [ ] At least one alert transport configured: silent failures are the dangerous kind.
- [ ] If any account is funded by a prop firm, its rules on copy trading and news trading checked in writing.
- [ ] Your broker's 2FA understood: a person must complete the login after any terminal restart.

## Commands

| Where | Command | What |
|---|---|---|
| repo root | `python tests/test_hub.py` | 85 end-to-end tests; no MetaTrader needed |
| repo root | `python scripts/demo.py` | A Hub with simulated accounts, on its own database |
| repo root | `scripts\start-hub.bat` | Start the Hub on Windows |
| repo root | `scripts/run-hub.command` | Start the Hub on macOS |
| repo root | `powershell -ExecutionPolicy Bypass -File scripts\install-autostart.ps1` | Start the Hub at boot on a VPS |
| anywhere | `curl 127.0.0.1:5001/status` | Accounts, recent signals and commands as JSON |
| anywhere | `curl 127.0.0.1:5001/positions` | What is mirrored right now, with drift |
| anywhere | `curl 127.0.0.1:5001/activity` | Main events with each account's outcome and latency |
| anywhere | `curl 127.0.0.1:5001/performance` | Track record by period, month and account |
| anywhere | `curl 127.0.0.1:5001/accounts` | Account config as stored, plus the main account |
| anywhere | `curl 127.0.0.1:5001/accounts/<id>/check` | Is an Executor really there, and in what state |
| anywhere | `curl -O 127.0.0.1:5001/export/trades.csv` | Every realised close as CSV |
| anywhere | `curl 127.0.0.1:5001/reconcile` | Compare main and clone positions now |

The Hub's port comes from `HUB_PORT` in `.env`. Whatever it is set to, the
dashboard's first setup line prints the exact address to give both EAs, so a
changed port cannot silently break them.

## Disclaimer

This software is provided as-is and has not been audited. It places real orders on whatever accounts you connect it to; a mistake in configuration costs money. Test on demo accounts first. Copying trades between accounts you do not own, or on prop-firm accounts, may breach your agreement with the broker or firm. Nothing here is financial advice.

## License

MIT
