# Windows setup

Two MetaTrader 5 terminals must run at the same time: one logged into the main
account with WatcherEA, one into each clone with ExecutorEA. One terminal cannot
be logged into two accounts, so each account needs its own installation.

## 1. Install MT5 twice

Run the broker's installer once per account and give each its own folder:

1. Launch `mt5setup.exe`, click **Settings** before installing.
2. Set the installation folder, for example `C:\MT5-Main`, and the program group
   name, for example `MT5 Main`. Install.
3. Run the installer again with `C:\MT5-Clone` and `MT5 Clone`.

Two installations of the *same* broker also work; brokers differ on whether the
installer offers the folder choice, and some ship a portable build instead. If
yours does not, add `/portable` to a shortcut's target and the terminal keeps
its data beside the executable, which has the same effect.

Log each terminal into its account and tick **Save password**, so a terminal
that reconnects does not stop and wait for input.

## 2. Install the EAs in each terminal

1. **File → Open Data Folder** → `MQL5\Experts\`.
2. Copy `mql5\WatcherEA.mq5` and `mql5\ExecutorEA.mq5` there.
3. Open MetaEditor (F4), open each file, press **Compile** (F7). Expect 0 errors.
4. **Tools → Options → Expert Advisors**: tick *Allow algorithmic trading* and
   *Allow WebRequest for listed URL*, and add `http://127.0.0.1:5001`.
5. Toolbar: turn on **Algo Trading**.
6. Drag the EA onto any chart (a 1-minute chart is fine; the EAs do not use the
   chart's symbol or timeframe), set its inputs, tick *Allow Algo Trading* on
   the Common tab.

Both EAs survive a terminal restart as long as the chart is saved in the
profile. Check the **Experts** tab after a restart for the startup line.

## 3. Hub

```bat
scripts\start-hub.bat
```

First run creates a virtual environment under `%LOCALAPPDATA%\trade-replicator`,
deliberately outside the project folder so a synced folder (OneDrive, iCloud,
Dropbox) cannot evict files from it and make Python hang.

## Running on a VPS

A VPS keeps the terminals online when your own machine sleeps, which is the
point: a clone that is offline does not copy, and the Hub queues its commands
until it comes back.

- 2 vCPU and 4 GB RAM handles the Hub plus two or three terminals comfortably.
- Register the Hub to start at boot:
  `powershell -ExecutionPolicy Bypass -File scripts\install-autostart.ps1`
- Set each terminal to start with Windows (shortcut in `shell:startup`).
- Turn off automatic reboots for updates, or schedule them when markets are closed.

### What a reboot costs you

The EAs never log in: they run inside a terminal a person has already
authenticated. Where a broker asks for a one-time code at login, that code is
needed again after a terminal restart, and no automation can supply it. Plan for
someone to be present after a reboot, or keep the machine up.

While the clone terminal is down, the Hub keeps its commands `PENDING` and
dispatches them when the Executor checks in again. Commands dispatched but never
acknowledged are re-queued after `DISPATCH_TIMEOUT_SECONDS`, and an OPEN whose
master position has since closed is dropped rather than opened late.

## Hub on one machine, terminals on another

1. In `.env`: `HUB_HOST=0.0.0.0` and a long random `HUB_AUTH_TOKEN`.
2. In each EA, point the Hub URL at the Hub's address and set `InpHubToken` to
   the same value. Add that URL to the WebRequest list.
3. Open the dashboard once as `http://<host>:5001/?token=<token>`.

Requests from the Hub's own machine never need the token. Anything else does;
put the Hub behind a VPN or an SSH tunnel rather than exposing port 5001 to the
internet.
