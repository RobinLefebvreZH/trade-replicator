"""End-to-end tests for the Hub, simulating the Watcher and Executor EAs.

Run:  python -m pytest tests -q      (or: python tests/test_hub.py)
No MetaTrader, network or real accounts needed.
"""
import os
import sys
import tempfile
import unittest
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

MAIN_LOGIN  = "10000001"      # placeholders: the suite never touches a real account
CLONE_LOGIN = "10000002"

_tmp = tempfile.mkdtemp()
_cfg = Path(_tmp) / "config"
_cfg.mkdir()
# The suite provisions its own accounts.yaml so it never depends on, or
# reveals, the installation's private config, and runs the same on CI.
_ACCOUNTS_YAML = f"""
accounts:
  clone_01:
    platform: MT5
    login: {CLONE_LOGIN}
    enabled: true
    inverse: false
    risk_pct: 1.0
    max_lot: 10.0
    min_lot: 0.01
    lot_step: 0.01
    daily_loss_limit_pct: 5.0
"""
(_cfg / "accounts.yaml").write_text(_ACCOUNTS_YAML)
(_cfg / "instruments.yaml").write_text((ROOT / "config" / "instruments.yaml").read_text())

# Settings, the main login and the dashboard password are all written into
# .env by the code under test. Without this line that is the REAL .env of
# whatever checkout the suite is run from: running the tests would rewrite the
# user's main account login, port and password. It must be set before `hub` is
# imported, and before any test runs.
os.environ["ENV_FILE"] = os.path.join(_tmp, "test.env")
os.environ["DB_PATH"] = os.path.join(_tmp, "test.db")
os.environ["CONFIG_DIR"] = str(_cfg)
os.environ["KILL_SWITCH_PATH"] = os.path.join(_tmp, "KILL")
os.environ["HUB_AUTH_TOKEN"] = "secret-test-token"
os.environ["MAIN_ACCOUNT_LOGIN"] = MAIN_LOGIN
for k in ("ALERT_TELEGRAM_TOKEN", "ALERT_WEBHOOK_URL"):
    os.environ[k] = ""

import hub as _bootstrap  # loads .env, but does not override the above
assert _bootstrap
from hub import database, main, config, news_guard  # noqa: E402

ACCT = "clone_01"
LOCAL = {"REMOTE_ADDR": "127.0.0.1"}
_seq = [0]


def eid():
    _seq[0] += 1
    return f"{MAIN_LOGIN}-1-{_seq[0]}"


class HubTest(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        database.init_db()
        config.load_all()
        cls.c = main.app.test_client()

    def setUp(self):
        with database.get_db() as conn:
            for t in ("trades", "commands", "signals", "clone_positions",
                      "account_overrides", "news_tp_backup", "daily_pnl",
                      "account_state", "equity_points"):
                conn.execute(f"DELETE FROM {t}")
        # Config is writable from the dashboard now, so restore it per test.
        (_cfg / "accounts.yaml").write_text(_ACCOUNTS_YAML)
        os.environ["MAIN_ACCOUNT_LOGIN"] = MAIN_LOGIN
        main._MAIN_LOGIN = MAIN_LOGIN
        config._runtime_overrides.clear()
        config.load_all()
        main._main_positions.clear()
        main._have_snapshot.clear()
        database._offset_cache.clear()   # a broker offset must not leak between tests
        os.environ.pop("HUB_PASSWORD_HASH", None)   # each test starts unlocked
        main._rate.clear()
        with self.c.session_transaction() as sess:
            sess.clear()
        with database.get_db() as conn:
            conn.execute("DELETE FROM symbol_checks")
        self.checkin(10000.0)

    # --- simulated EAs --------------------------------------------------
    def signal(self, **kw):
        kw.setdefault("event_id", eid())
        kw.setdefault("timestamp", "2026.09.22 12:00:00")
        r = self.c.post("/signal", json=kw, environ_base=LOCAL)
        self.assertEqual(r.status_code, 200, r.data)
        return r.get_json()

    def checkin(self, balance=10000.0, equity=None):
        r = self.c.post(f"/commands/{ACCT}/pending", environ_base=LOCAL,
                        json={"balance": balance, "equity": equity or balance,
                              "currency": "EUR", "login": CLONE_LOGIN})
        self.assertEqual(r.status_code, 200)
        return r.get_json()

    def report(self, cmd_id, status="SUCCESS", ticket="900", volume=0.0, msg="ok"):
        r = self.c.post(f"/commands/{cmd_id}/result", environ_base=LOCAL, json={
            "status": status, "clone_ticket": ticket, "account_id": ACCT,
            "volume": volume, "message": msg})
        self.assertEqual(r.status_code, 200)

    def open_main(self, pos="1001", direction="BUY", sl=1.0845, tp=1.0935, vol=1.0):
        return self.signal(event_type="OPEN", symbol="EURUSD", direction=direction,
                           volume=vol, entry_price=1.0875, sl=sl, tp=tp,
                           ticket_id="5" + pos, position_id=pos, order_type="MARKET")

    # --- tests ----------------------------------------------------------
    def test_open_sizes_from_clone_balance_and_exact_distance(self):
        self.assertEqual(self.open_main()["commands"], 1)
        cmds = self.checkin()
        self.assertEqual(len(cmds), 1)
        c = cmds[0]
        self.assertEqual(c["type"], "OPEN")
        self.assertEqual(c["direction"], "BUY")
        self.assertAlmostEqual(c["risk_amount"], 100.0)       # 1% of 10k
        self.assertAlmostEqual(c["sl_pips"], 30.0)
        self.assertAlmostEqual(c["sl_distance"], 0.003)
        self.assertEqual(c["position_id"], "1001")
        # compact JSON, which the EA's string parser relies on
        r = self.c.post(f"/commands/{ACCT}/pending", json={}, environ_base=LOCAL)
        self.assertNotIn(b'": ', r.data)

    def test_duplicate_event_not_copied_twice(self):
        body = dict(event_type="OPEN", symbol="EURUSD", direction="BUY", volume=1,
                    entry_price=1.1, sl=1.09, tp=1.12, ticket_id="1", position_id="1",
                    event_id=f"{MAIN_LOGIN}-9-9", timestamp="t")
        self.assertEqual(self.signal(**body)["status"], "ok")
        self.assertEqual(self.signal(**body)["status"], "duplicate")
        self.assertEqual(len(self.checkin()), 1)

    def test_fill_tracked_under_position_id_then_partial_and_close(self):
        self.open_main(pos="2001", vol=2.0)
        cmd = self.checkin()[0]
        self.report(cmd["id"], volume=0.33)
        rows = database.get_open_clone_positions(ACCT)
        self.assertEqual(len(rows), 1, rows)            # no orphan deal-ticket row
        self.assertEqual(rows[0]["main_ticket"], "2001")
        self.assertAlmostEqual(rows[0]["volume"], 0.33)

        # master closes half of 2.0 lots
        self.signal(event_type="PARTIAL_CLOSE", symbol="EURUSD", position_id="2001",
                    ticket_id="777", volume=2.0, remaining_volume=1.0,
                    close_volume=1.0, close_price=1.09)
        pc = self.checkin()[0]
        self.assertEqual(pc["type"], "PARTIAL_CLOSE")
        self.assertAlmostEqual(pc["close_volume"], 0.17, places=2)
        self.report(pc["id"], volume=0.16)
        self.assertAlmostEqual(database.get_clone_position(ACCT, "2001")["volume"], 0.17)

        self.signal(event_type="CLOSE", symbol="EURUSD", position_id="2001",
                    ticket_id="778", volume=1.0, close_volume=1.0)
        cl = self.checkin()[0]
        self.assertEqual(cl["type"], "CLOSE")
        self.report(cl["id"], ticket="")
        # CLOSE result carries no ticket; the row is closed via main_ticket anyway
        self.report(cl["id"], ticket="x")
        self.assertEqual(database.get_open_clone_positions(ACCT), [])

    def test_inverse_toggle_and_existing_positions_keep_their_side(self):
        r = self.c.patch(f"/accounts/{ACCT}", json={"inverse": True}, environ_base=LOCAL)
        self.assertEqual(r.status_code, 200)
        self.open_main(pos="3001", direction="BUY", sl=1.0845, tp=1.0935)
        c = self.checkin()[0]
        self.assertEqual(c["direction"], "SELL")
        self.assertAlmostEqual(c["sl"], 1.0905)
        self.assertAlmostEqual(c["tp"], 1.0815)
        self.report(c["id"], volume=0.3)

        # user flips back to same-side while 3001 is still open
        self.c.patch(f"/accounts/{ACCT}", json={"inverse": False}, environ_base=LOCAL)
        self.signal(event_type="MODIFY_SLTP", symbol="EURUSD", direction="BUY",
                    volume=1, sl=1.0860, tp=1.0935, ticket_id="3001", position_id="3001")
        m = self.checkin()[0]
        self.assertEqual(m["type"], "MODIFY_SLTP")
        self.assertAlmostEqual(m["sl"], 1.0890)   # still mirrored: SL above a SELL
        self.assertAlmostEqual(m["tp"], 1.0815)

        # a NEW trade after the flip is same-side
        self.open_main(pos="3002", direction="BUY")
        self.assertEqual(self.checkin()[0]["direction"], "BUY")

    def test_inverse_persists_across_restart(self):
        self.c.patch(f"/accounts/{ACCT}", json={"inverse": True}, environ_base=LOCAL)
        config._runtime_overrides.clear()
        config.load_all()
        self.assertTrue(config.get_account(ACCT).inverse)

    def test_inverse_pending_limit_becomes_stop(self):
        self.c.patch(f"/accounts/{ACCT}", json={"inverse": True}, environ_base=LOCAL)
        self.signal(event_type="PENDING_PLACE", symbol="EURUSD", direction="BUY",
                    volume=1, entry_price=1.08, sl=1.077, tp=1.086, order_type="LIMIT",
                    ticket_id="4001", position_id="0")
        c = self.checkin()[0]
        self.assertEqual((c["direction"], c["order_type"]), ("SELL", "STOP"))
        self.assertAlmostEqual(c["sl"], 1.083)

    def test_risk_bounds_enforced(self):
        r = self.c.patch(f"/accounts/{ACCT}", json={"risk_pct": 50}, environ_base=LOCAL)
        self.assertEqual(r.status_code, 400)

    def test_auth(self):
        remote = {"REMOTE_ADDR": "203.0.113.9"}
        self.assertEqual(self.c.get("/status", environ_base=remote).status_code, 401)
        ok = self.c.get("/status", environ_base=remote,
                        headers={"X-Hub-Token": "secret-test-token"})
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(self.c.get("/status", environ_base=LOCAL).status_code, 200)

    def test_reconcile_snapshot_replaces_old_state(self):
        main._main_positions["stale"] = {"ticket_id": "stale"}
        self.signal(event_type="RECONCILE_BEGIN", symbol="", ticket_id="1")
        self.signal(event_type="RECONCILE", symbol="EURUSD", direction="BUY", volume=1,
                    entry_price=1.1, ticket_id="6001", position_id="6001", order_type="MARKET")
        self.signal(event_type="RECONCILE", symbol="EURUSD", direction="BUY", volume=1,
                    entry_price=1.1, ticket_id="6002", position_id="0", order_type="LIMIT")
        self.signal(event_type="RECONCILE_END", symbol="", ticket_id="2")
        snap = self.c.get("/reconcile", environ_base=LOCAL).get_json()
        self.assertEqual([p["ticket_id"] for p in snap["positions"]], ["6001"])
        self.assertEqual(self.checkin(), [])   # reconcile never trades
        status = self.c.get("/status", environ_base=LOCAL).get_json()
        self.assertEqual(status["recent_signals"], [])  # hidden from the feed

    def test_non_retryable_failure_given_up_and_phantom_cleared(self):
        self.open_main(pos="7001")
        c = self.checkin()[0]
        self.report(c["id"], status="FAILED", ticket="", msg="Lot size below minimum: skipped")
        with database.get_db() as conn:
            conn.execute("UPDATE commands SET completed_at=datetime('now','-1 hour')")
        cmd = database.fetch_failed_commands()[0]
        self.assertFalse(main._is_retryable(cmd))
        database.exhaust_retries(cmd["id"], main._MAX_RETRIES)
        main._on_command_given_up(cmd)
        self.assertEqual(database.fetch_failed_commands(), [])
        self.assertEqual(database.get_open_clone_positions(ACCT), [])

    def test_retry_waits_for_backoff(self):
        self.open_main(pos="8001")
        c = self.checkin()[0]
        self.report(c["id"], status="FAILED", ticket="", msg="Open failed: 10004 Requote")
        self.assertFalse(database.failed_long_enough(c["id"], 15))
        with database.get_db() as conn:
            conn.execute("UPDATE commands SET completed_at=datetime('now','-20 seconds')")
        self.assertTrue(database.failed_long_enough(c["id"], 15))
        self.assertTrue(main._is_retryable(database.fetch_failed_commands()[0]))

    def test_no_retry_of_open_after_main_closed(self):
        main._have_snapshot.set()
        self.open_main(pos="8101")
        c = self.checkin()[0]
        self.report(c["id"], status="FAILED", ticket="", msg="Open failed: 10004 Requote")
        self.signal(event_type="CLOSE", symbol="EURUSD", position_id="8101",
                    ticket_id="1", volume=1, close_volume=1)
        self.assertFalse(main._is_retryable(database.fetch_failed_commands()[0]))

    def test_risk_filled_in_when_balance_unknown_at_signal_time(self):
        with database.get_db() as conn:
            conn.execute("DELETE FROM account_state")
        self.open_main(pos="9001")
        c = self.checkin(balance=5000.0)[0]
        self.assertAlmostEqual(c["risk_amount"], 50.0)

    def test_news_window_keeps_tp_off_when_main_modifies(self):
        self.open_main(pos="9101")
        self.report(self.checkin()[0]["id"], volume=0.3)
        with news_guard._state_lock:
            news_guard._window_active = True
            news_guard._window_currencies = {"USD"}
        try:
            self.signal(event_type="MODIFY_SLTP", symbol="EURUSD", direction="BUY",
                        volume=1, sl=1.0860, tp=1.0950, ticket_id="9101", position_id="9101")
            m = self.checkin()[0]
            self.assertEqual(m["tp"], 0)
            self.assertAlmostEqual(m["sl"], 1.0860)
            backups = database.get_active_news_tp_backups()
            self.assertAlmostEqual(backups[0]["original_tp"], 1.0950)
            # new opens blocked during the window
            self.assertEqual(self.open_main(pos="9102")["status"], "news_blocked")
        finally:
            with news_guard._state_lock:
                news_guard._window_active = False
                news_guard._window_currencies = set()

    def test_kill_switch(self):
        self.c.post("/control/kill", json={}, environ_base=LOCAL)
        try:
            self.assertEqual(self.open_main(pos="9201")["status"], "killed")
        finally:
            self.c.post("/control/resume", json={}, environ_base=LOCAL)

    def test_currency_reported(self):
        st = self.c.get("/status", environ_base=LOCAL).get_json()
        self.assertEqual(st["accounts"][0]["currency"], "EUR")

    def test_signal_from_clone_login_ignored(self):
        r = self.signal(event_type="OPEN", symbol="EURUSD", direction="SELL", volume=1,
                        entry_price=1.1, sl=1.11, ticket_id="1", position_id="1",
                        event_id=f"{CLONE_LOGIN}-1-1")
        self.assertEqual(r["status"], "wrong_account")
        self.assertEqual(self.checkin(), [])

    def test_executor_on_wrong_login_gets_nothing(self):
        self.open_main(pos="9301")
        for login in (MAIN_LOGIN, "123"):
            r = self.c.post(f"/commands/{ACCT}/pending", environ_base=LOCAL,
                            json={"balance": 1, "equity": 1, "login": login})
            self.assertEqual(r.get_json(), [])
        r = self.c.post(f"/commands/{ACCT}/pending", environ_base=LOCAL,
                        json={"balance": 1, "equity": 1, "login": CLONE_LOGIN})
        self.assertEqual(len(r.get_json()), 1)

    def test_equity_history_recorded_and_served(self):
        self.checkin(10000.0, 10120.0)
        r = self.c.get(f"/history/{ACCT}?hours=24", environ_base=LOCAL).get_json()
        self.assertEqual(len(r["points"]), 1)          # one sample per minute
        self.assertAlmostEqual(r["points"][0]["equity"], 10000.0)
        self.checkin(10000.0, 9000.0)
        self.assertEqual(len(self.c.get(f"/history/{ACCT}", environ_base=LOCAL)
                             .get_json()["points"]), 1)
        self.assertEqual(self.c.get("/history/nope", environ_base=LOCAL).status_code, 404)

    def test_news_ticker_endpoint(self):
        import datetime as dt
        soon = (dt.datetime.now(dt.timezone.utc) + dt.timedelta(minutes=45))
        with news_guard._state_lock:
            news_guard._all_events.clear()
            news_guard._all_events.extend([
                {"date": soon.isoformat(), "country": "USD", "title": "CPI m/m",
                 "impact": "High", "forecast": "0.3%", "previous": "0.2%"},
                {"date": (soon + dt.timedelta(days=9)).isoformat(), "country": "EUR",
                 "title": "Too far out", "impact": "Low"},
            ])
        try:
            events = self.c.get("/news/upcoming", environ_base=LOCAL).get_json()["events"]
            self.assertEqual([e["title"] for e in events], ["CPI m/m"])
            self.assertEqual(events[0]["currency"], "USD")
            self.assertTrue(40 <= events[0]["minutes"] <= 50)
        finally:
            with news_guard._state_lock:
                news_guard._all_events.clear()

    def test_commands_carry_the_clone_ticket(self):
        """The Executor finds its positions by ticket; comments are only a
        fallback, because live brokers may rewrite them."""
        self.open_main(pos="4101")
        self.report(self.checkin()[0]["id"], ticket="7001", volume=0.5)

        self.signal(event_type="MODIFY_SLTP", symbol="EURUSD", direction="BUY",
                    volume=1, sl=1.0850, tp=1.0930, ticket_id="4101", position_id="4101")
        mod = self.checkin()[0]
        self.assertEqual(mod["clone_ticket"], "7001")

        self.signal(event_type="PARTIAL_CLOSE", symbol="EURUSD", position_id="4101",
                    ticket_id="4102", volume=1.0, close_volume=0.5, close_price=1.09)
        self.assertEqual(self.checkin()[0]["clone_ticket"], "7001")

        self.signal(event_type="CLOSE", symbol="EURUSD", position_id="4101",
                    ticket_id="4103", volume=0.5, close_volume=0.5)
        self.assertEqual(self.checkin()[0]["clone_ticket"], "7001")

    def test_unknown_clone_ticket_is_empty_not_missing(self):
        """A CLOSE for a position the clone never opened still dispatches -
        the Executor treats 'nothing to close' as success."""
        self.signal(event_type="CLOSE", symbol="EURUSD", position_id="4201",
                    ticket_id="4202", volume=1, close_volume=1)
        cmd = self.checkin()[0]
        self.assertEqual(cmd["clone_ticket"], "")

    def test_margin_failure_is_not_retried(self):
        self.open_main(pos="4301")
        cmd = self.checkin()[0]
        self.report(cmd["id"], status="FAILED", ticket="",
                    msg="Insufficient free margin for 1.03 lots: needs 3400.00, free 900.00")
        self.assertFalse(main._is_retryable(database.fetch_failed_commands()[0]))

    def test_positions_view_shows_copies_and_drift(self):
        main._have_snapshot.set()
        self.open_main(pos="5101", vol=0.1)
        self.report(self.checkin()[0]["id"], ticket="8001", volume=0.4)
        self.open_main(pos="5102", vol=0.1)          # dispatched, not filled yet

        view = self.c.get("/positions", environ_base=LOCAL).get_json()
        rows = {r["main_ticket"]: r for r in view["positions"]}
        self.assertEqual(set(rows), {"5101", "5102"})
        self.assertEqual(rows["5101"]["copies"][0]["clone_ticket"], "8001")
        self.assertEqual(rows["5101"]["missing"], [])
        # 5102 was dispatched but never filled: pending, not drift
        self.assertEqual(rows["5102"]["copies"][0]["state"], "pending")
        self.assertEqual(rows["5101"]["copies"][0]["state"], "open")
        self.assertEqual(rows["5102"]["missing"], [])

    def test_positions_view_flags_orphans(self):
        main._have_snapshot.set()
        self.open_main(pos="5201")
        self.report(self.checkin()[0]["id"], ticket="8002", volume=0.4)
        with main._reconcile_lock:
            main._main_positions.clear()             # master closed elsewhere
        view = self.c.get("/positions", environ_base=LOCAL).get_json()
        self.assertEqual(view["positions"], [])
        self.assertEqual(view["orphans"][0]["main_ticket"], "5201")

    def test_activity_pairs_commands_with_their_signal(self):
        self.open_main(pos="5301")
        cmd = self.checkin()[0]
        self.report(cmd["id"], ticket="8003", volume=0.4)
        data = self.c.get("/activity", environ_base=LOCAL).get_json()
        top = data["items"][0]
        self.assertEqual(top["event_type"], "OPEN")
        self.assertEqual(len(top["commands"]), 1)
        self.assertEqual(top["commands"][0]["status"], "SUCCESS")
        self.assertEqual(top["commands"][0]["payload"]["symbol"], "EURUSD")
        self.assertIsNotNone(top["commands"][0]["latency_s"])

    def test_failures_stay_pinned_until_acknowledged(self):
        self.open_main(pos="5401")
        cmd = self.checkin()[0]
        self.report(cmd["id"], status="FAILED", ticket="", msg="Open failed: 10019 No money")
        data = self.c.get("/activity", environ_base=LOCAL).get_json()
        self.assertEqual([c["id"] for c in data["unacknowledged"]], [cmd["id"]])

        self.c.post(f"/commands/{cmd['id']}/ack", json={}, environ_base=LOCAL)
        data = self.c.get("/activity", environ_base=LOCAL).get_json()
        self.assertEqual(data["unacknowledged"], [])

    def test_dry_run_is_reported(self):
        self.c.post(f"/commands/{ACCT}/pending", environ_base=LOCAL,
                    json={"balance": 10000, "equity": 10000, "login": CLONE_LOGIN,
                          "dry_run": True, "ea_version": "1.40"})
        acct = self.c.get("/status", environ_base=LOCAL).get_json()["accounts"][0]
        self.assertTrue(acct["dry_run"])
        self.assertEqual(acct["ea_version"], "1.40")

    def _closed_trade(self, pos, net, risk=250.0):
        """Open on main, fill on the clone, then close it with a realised result."""
        self.open_main(pos=pos)
        self.report(self.checkin()[0]["id"], ticket="9" + pos, volume=0.5)
        self.signal(event_type="CLOSE", symbol="EURUSD", position_id=pos,
                    ticket_id="c" + pos, volume=1.0, close_volume=1.0)
        close_cmd = self.checkin()[0]
        self.c.post(f"/commands/{close_cmd['id']}/result", environ_base=LOCAL, json={
            "status": "SUCCESS", "clone_ticket": "9" + pos, "account_id": ACCT,
            "volume": 0.5, "profit": net, "swap": 0.0, "commission": 0.0,
            "close_price": 1.0901, "message": "Closed position"})

    def test_realised_trades_build_a_track_record(self):
        self._closed_trade("6101", 180.0)
        self._closed_trade("6102", -90.0)
        self._closed_trade("6103", 60.0)

        perf = self.c.get("/performance", environ_base=LOCAL).get_json()
        alltime = perf["periods"]["all"]
        self.assertEqual(alltime["trades"], 3)
        self.assertAlmostEqual(alltime["net"], 150.0)
        self.assertEqual(alltime["wins"], 2)
        self.assertAlmostEqual(alltime["win_rate"], 66.7)
        self.assertAlmostEqual(alltime["profit_factor"], round(240/90, 2))
        self.assertAlmostEqual(alltime["expectancy"], 50.0)
        self.assertEqual(alltime["best"], 180.0)
        self.assertEqual(alltime["worst"], -90.0)
        self.assertEqual(perf["accounts"][ACCT]["trades"], 3)
        self.assertEqual(perf["curve"]["points"][-1]["cum"], 150.0)

    def test_profit_factor_is_none_without_a_loss(self):
        self._closed_trade("6201", 120.0)
        alltime = self.c.get("/performance", environ_base=LOCAL).get_json()["periods"]["all"]
        self.assertIsNone(alltime["profit_factor"])   # not an infinity dressed as a number

    def test_a_close_reported_twice_is_counted_once(self):
        self._closed_trade("6301", 75.0)
        with database.get_db() as conn:
            cmd_id = conn.execute(
                "SELECT id FROM commands WHERE command_type='CLOSE' ORDER BY id DESC"
            ).fetchone()["id"]
        self.c.post(f"/commands/{cmd_id}/result", environ_base=LOCAL, json={
            "status": "SUCCESS", "clone_ticket": "96301", "account_id": ACCT,
            "volume": 0.5, "profit": 75.0, "message": "Closed position"})
        self.assertEqual(
            self.c.get("/performance", environ_base=LOCAL).get_json()["periods"]["all"]["trades"], 1)

    def test_csv_export_downloads_the_trades(self):
        self._closed_trade("6401", 42.5)
        r = self.c.get("/export/trades.csv?period=all", environ_base=LOCAL)
        self.assertEqual(r.status_code, 200)
        self.assertIn("attachment", r.headers["Content-Disposition"])
        body = r.data.decode()
        self.assertIn("closed_at,account_id,symbol", body)
        self.assertIn("42.5", body)

    def test_performance_rejects_an_unknown_account(self):
        self.assertEqual(
            self.c.get("/performance?account=nope", environ_base=LOCAL).status_code, 404)

    # ── account management ───────────────────────────────────────────
    def test_add_edit_and_remove_an_account(self):
        r = self.c.post("/accounts", environ_base=LOCAL, json={
            "id": "clone_02", "login": "10000009", "risk_pct": 0.5,
            "max_lot": 2.0, "daily_loss_limit_pct": 3.0, "inverse": True})
        self.assertEqual(r.status_code, 201, r.data)
        self.assertTrue(config.get_account("clone_02").inverse)
        self.assertIn("clone_02", [a.id for a in config.get_all_accounts()])

        r = self.c.put("/accounts/clone_02", environ_base=LOCAL, json={
            "login": "10000009", "risk_pct": 0.75, "inverse": False})
        self.assertEqual(r.status_code, 200, r.data)
        self.assertAlmostEqual(config.get_account("clone_02").risk_pct, 0.75)

        listing = self.c.get("/accounts", environ_base=LOCAL).get_json()
        self.assertIn("clone_02", listing["accounts"])
        self.assertEqual(listing["main"]["login"], MAIN_LOGIN)

        self.assertEqual(
            self.c.delete("/accounts/clone_02", json={}, environ_base=LOCAL).status_code, 200)
        self.assertIsNone(config.get_account("clone_02"))

    def test_an_account_cannot_reuse_the_main_login(self):
        r = self.c.post("/accounts", environ_base=LOCAL,
                        json={"id": "clone_bad", "login": MAIN_LOGIN})
        self.assertEqual(r.status_code, 400)
        self.assertIn("main account", r.get_json()["error"])

    def test_two_accounts_cannot_share_a_login(self):
        r = self.c.post("/accounts", environ_base=LOCAL,
                        json={"id": "clone_twin", "login": CLONE_LOGIN})
        self.assertEqual(r.status_code, 400)
        self.assertIn("already used", r.get_json()["error"])

    def test_bad_account_names_and_numbers_are_refused(self):
        for body, expect in (
            ({"id": "Clone 02", "login": "1"}, "lower-case"),
            ({"id": "clone_x", "login": "abc"}, "digits only"),
            ({"id": "clone_x", "login": "10000009", "risk_pct": 99}, "between"),
            ({"id": "clone_x", "login": "10000009", "min_lot": 5, "max_lot": 1}, "min_lot"),
        ):
            r = self.c.post("/accounts", environ_base=LOCAL, json=body)
            self.assertEqual(r.status_code, 400, body)
            self.assertIn(expect, r.get_json()["error"])

    def test_removing_an_account_with_open_copies_is_refused(self):
        self.open_main(pos="7101")
        self.report(self.checkin()[0]["id"], ticket="7777", volume=0.4)
        r = self.c.delete(f"/accounts/{ACCT}", json={}, environ_base=LOCAL)
        self.assertEqual(r.status_code, 409)
        self.assertEqual(r.get_json()["open_positions"], 1)
        self.assertIsNotNone(config.get_account(ACCT))      # still there
        # ...and can be forced once the trader has understood why
        self.assertEqual(
            self.c.delete(f"/accounts/{ACCT}?force=1", json={}, environ_base=LOCAL).status_code, 200)

    def test_main_login_can_be_set_and_is_enforced(self):
        new_main = "10000055"
        self.assertEqual(
            self.c.patch("/main-account", environ_base=LOCAL,
                         json={"login": new_main}).status_code, 200)
        self.assertEqual(config.get_main_login(), new_main)
        # the old main login may no longer publish
        r = self.signal(event_type="OPEN", symbol="EURUSD", direction="BUY", volume=1,
                        entry_price=1.1, sl=1.09, ticket_id="1", position_id="1",
                        event_id=f"{MAIN_LOGIN}-2-2")
        self.assertEqual(r["status"], "wrong_account")
        self.c.patch("/main-account", environ_base=LOCAL, json={"login": MAIN_LOGIN})

    def test_main_login_cannot_be_an_existing_clone(self):
        r = self.c.patch("/main-account", environ_base=LOCAL, json={"login": CLONE_LOGIN})
        self.assertEqual(r.status_code, 400)
        self.assertIn("cannot be both", r.get_json()["error"])

    # ── risk, health and settings ────────────────────────────────────
    def test_concurrent_risk_cap_refuses_the_next_copy(self):
        self.c.patch(f"/accounts/{ACCT}", environ_base=LOCAL,
                     json={"risk_pct": 1.0, "max_concurrent_risk_pct": 2.5})
        # Each copy risks 1% of 10,000 = 100. The cap is 250.
        for i, expect in enumerate([1, 1, 0], start=1):
            r = self.open_main(pos=f"81{i:02d}")
            self.assertEqual(r["commands"], expect, f"copy {i}")
            for cmd in self.checkin():
                self.report(cmd["id"], ticket=f"95{i:02d}", volume=0.1)
        self.assertEqual(len(database.get_open_clone_positions(ACCT)), 2)

    def test_closing_a_copy_frees_the_risk_again(self):
        self.c.patch(f"/accounts/{ACCT}", environ_base=LOCAL,
                     json={"risk_pct": 1.0, "max_concurrent_risk_pct": 1.5})
        self.open_main(pos="8201")
        self.report(self.checkin()[0]["id"], ticket="9601", volume=0.1)
        self.assertEqual(self.open_main(pos="8202")["commands"], 0)   # at the cap

        self.signal(event_type="CLOSE", symbol="EURUSD", position_id="8201",
                    ticket_id="c1", volume=1.0, close_volume=1.0)
        for cmd in self.checkin():
            self.report(cmd["id"], ticket="9601", volume=0.1)
        self.assertEqual(self.open_main(pos="8203")["commands"], 1)   # room again

    def test_daily_limit_measures_the_day_from_starting_equity(self):
        """A position carried overnight is already part of this morning's value."""
        with database.get_db() as conn:                   # start the day fresh
            conn.execute("DELETE FROM daily_pnl")
        self.checkin(balance=10000.0, equity=9500.0)      # 500 open loss at open
        pnl = database.get_daily_pnl(ACCT)
        self.assertAlmostEqual(pnl["starting_equity"], 9500.0)
        self.assertAlmostEqual(pnl["current_pnl_pct"], 0.0)

        self.checkin(balance=10000.0, equity=9405.0)      # down 1% on the day
        self.assertAlmostEqual(database.get_daily_pnl(ACCT)["current_pnl_pct"], -1.0, places=2)

    def test_connection_check_reports_what_the_hub_has_heard(self):
        r = self.c.get(f"/accounts/{ACCT}/check", environ_base=LOCAL).get_json()
        self.assertTrue(r["checked_in"])
        self.assertEqual(r["expected_login"], CLONE_LOGIN)

        self.open_main(pos="8301")
        cmd = self.checkin()[0]
        self.report(cmd["id"], status="FAILED", ticket="", msg="Open failed: 10019 No money")
        r = self.c.get(f"/accounts/{ACCT}/check", environ_base=LOCAL).get_json()
        self.assertFalse(r["ok"])
        self.assertEqual(r["health"]["failed"], 1)
        self.assertTrue(any("failed" in p for p in r["problems"]))
        self.assertEqual(
            self.c.get("/accounts/nope/check", environ_base=LOCAL).status_code, 404)

    def test_copy_health_on_the_account(self):
        self.open_main(pos="8401")
        self.report(self.checkin()[0]["id"], ticket="9701", volume=0.1)
        acct = self.c.get("/status", environ_base=LOCAL).get_json()["accounts"][0]
        self.assertEqual(acct["health"]["attempted"], 1)
        self.assertEqual(acct["health"]["filled"], 1)
        self.assertEqual(acct["health"]["rate"], 100.0)

    def test_settings_are_written_and_validated(self):
        r = self.c.patch("/settings", environ_base=LOCAL,
                         json={"NEWS_WINDOW_MINUTES": "7", "HUB_PORT": "5005"})
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.get_json()["needs_restart"], ["HUB_PORT"])
        self.assertEqual(os.environ["NEWS_WINDOW_MINUTES"], "7")
        self.assertEqual(news_guard._window().total_seconds(), 7 * 60)

        shown = self.c.get("/settings", environ_base=LOCAL).get_json()["settings"]
        self.assertEqual(shown["NEWS_WINDOW_MINUTES"]["value"], "7")
        self.assertEqual(shown["EQUITY_KEEP_DAYS"]["value"], "30")   # the default in force
        self.assertEqual(shown["ALERT_TELEGRAM_TOKEN"]["value"], "")  # secrets are not returned

        bad = self.c.patch("/settings", environ_base=LOCAL, json={"NEWS_WINDOW_MINUTES": "999"})
        self.assertEqual(bad.status_code, 400)
        self.assertIn("between", bad.get_json()["error"])
        self.assertEqual(
            self.c.patch("/settings", environ_base=LOCAL, json={"PATH": "/evil"}).status_code, 400)
        os.environ.pop("NEWS_WINDOW_MINUTES", None)

    # ── broker trading day ──────────────────────────────────────────────────
    def test_trading_day_follows_the_broker_not_the_host(self):
        """The daily limit must roll over when the broker's day does."""
        self.c.post(f"/commands/{ACCT}/pending", environ_base=LOCAL,
                    json={"balance": 10000.0, "equity": 10000.0, "login": CLONE_LOGIN,
                          "server_offset_min": 180})
        self.assertEqual(database.server_offset_minutes(ACCT), 180)

        from datetime import timedelta
        expected = (database._utcnow() + timedelta(minutes=180)).date().isoformat()
        self.assertEqual(database.trading_day(ACCT), expected)

        # A host in a different zone must not change the answer.
        database._offset_cache.clear()
        self.assertEqual(database.trading_day(ACCT), expected)

    def test_daily_row_is_keyed_on_the_broker_day(self):
        with database.get_db() as conn:
            conn.execute("DELETE FROM daily_pnl")
        self.checkin(balance=10000.0, equity=10000.0)
        row = database.get_daily_pnl(ACCT)
        self.assertIsNotNone(row)
        self.assertEqual(row["date"], database.trading_day(ACCT))

    # ── live account arming ─────────────────────────────────────────────────
    def _make_live(self):
        r = self.c.put(f"/accounts/{ACCT}", environ_base=LOCAL,
                       json={"login": CLONE_LOGIN, "live": True, "risk_pct": 1.0,
                             "platform": "MT5", "enabled": True})
        self.assertEqual(r.status_code, 200)

    def test_live_account_copies_nothing_until_armed(self):
        self._make_live()
        self.checkin()
        self.open_main(pos="7001")
        self.assertEqual(self.checkin(), [],
                         "an unarmed live account must receive no commands")

    def test_arming_needs_the_login_typed_back(self):
        self._make_live()
        bad = self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL,
                          json={"confirm_login": "12345"})
        self.assertEqual(bad.status_code, 400)
        self.assertFalse(database.armed_state(ACCT)["armed"])

        ok = self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL,
                         json={"confirm_login": CLONE_LOGIN})
        self.assertEqual(ok.status_code, 200)
        self.assertTrue(database.armed_state(ACCT)["armed"])

    def test_armed_live_account_copies_then_disarms(self):
        self._make_live()
        self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL,
                    json={"confirm_login": CLONE_LOGIN})
        self.checkin()
        self.open_main(pos="7002")
        self.assertEqual(len(self.checkin()), 1)

        self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL, json={"disarm": True})
        self.open_main(pos="7003")
        self.assertEqual(self.checkin(), [])

    def test_arming_lapses_with_the_trading_day(self):
        self._make_live()
        self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL,
                    json={"confirm_login": CLONE_LOGIN})
        with database.get_db() as conn:          # armed two days ago
            conn.execute("UPDATE account_state SET armed_at=datetime('now','-2 days') "
                         "WHERE account_id=?", (ACCT,))
        state = database.armed_state(ACCT)
        self.assertFalse(state["armed"])
        self.assertTrue(state["expired"])

    def test_demo_accounts_need_no_arming(self):
        self.checkin()
        self.open_main(pos="7004")
        self.assertEqual(len(self.checkin()), 1)

    # ── symbol pre-flight ───────────────────────────────────────────────────
    def test_preflight_asks_the_executor_and_stores_the_answer(self):
        self.checkin()
        self.open_main(pos="7005")
        for cmd in self.checkin():
            self.report(cmd["id"])

        r = self.c.post(f"/accounts/{ACCT}/preflight", environ_base=LOCAL, json={})
        self.assertEqual(r.status_code, 202)
        body = r.get_json()
        self.assertIn("EURUSD", body["symbols"])

        queued = [c for c in self.checkin() if c["type"] == "SYMBOL_CHECK"]
        self.assertEqual(len(queued), 1)
        self.assertEqual(queued[0]["symbols"], body["symbols"])

        self.c.post(f"/commands/{queued[0]['id']}/result", environ_base=LOCAL, json={
            "status": "FAILED", "account_id": ACCT, "clone_ticket": "", "volume": 0.0,
            "symbols": {"EURUSD": False}, "message": "1 of 1 symbol(s) missing"})

        check = self.c.get(f"/accounts/{ACCT}/check", environ_base=LOCAL).get_json()
        self.assertEqual(check["symbol_check"]["symbols"], {"EURUSD": False})
        self.assertTrue(any("does not offer" in p for p in check["problems"]))

    def test_preflight_without_symbols_is_refused(self):
        with database.get_db() as conn:
            conn.execute("DELETE FROM signals")
        r = self.c.post(f"/accounts/{ACCT}/preflight", environ_base=LOCAL, json={})
        self.assertEqual(r.status_code, 400)

    # ── browser-borne attacks on a loopback service ─────────────────────────
    def test_cross_site_write_is_refused(self):
        """Any page the browser loads can POST here. It must not be obeyed."""
        r = self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL,
                        json={"confirm_login": CLONE_LOGIN},
                        headers={"Sec-Fetch-Site": "cross-site"})
        self.assertEqual(r.status_code, 403)

        r = self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL,
                        json={"confirm_login": CLONE_LOGIN},
                        headers={"Origin": "https://evil.example"})
        self.assertEqual(r.status_code, 403)

    def test_same_origin_and_typed_addresses_still_work(self):
        for hdrs in ({"Sec-Fetch-Site": "same-origin"}, {"Sec-Fetch-Site": "none"}, {}):
            r = self.c.patch(f"/accounts/{ACCT}", environ_base=LOCAL,
                             json={"risk_pct": 1.0}, headers=hdrs)
            self.assertEqual(r.status_code, 200, hdrs)

    def test_the_executor_is_not_mistaken_for_a_browser(self):
        """MQL5 WebRequest sends no Origin and no Sec-Fetch-Site."""
        r = self.c.post(f"/commands/{ACCT}/pending", environ_base=LOCAL,
                        json={"balance": 10000.0, "equity": 10000.0,
                              "login": CLONE_LOGIN})
        self.assertEqual(r.status_code, 200)

    def test_reads_are_not_blocked_cross_site(self):
        """A GET changes nothing, and the browser cannot read the reply anyway."""
        r = self.c.get("/status", environ_base=LOCAL,
                       headers={"Sec-Fetch-Site": "cross-site"})
        self.assertEqual(r.status_code, 200)

    def test_dns_rebinding_host_is_refused(self):
        r = self.c.get("/status", environ_base=LOCAL,
                       headers={"Host": "rebind.evil.example"})
        self.assertEqual(r.status_code, 400)
        self.assertIn("host", r.get_json()["error"])

    def test_allowed_hosts_can_be_named(self):
        main._ALLOWED_HOSTS.add("hub.lan")
        try:
            r = self.c.get("/status", environ_base=LOCAL, headers={"Host": "hub.lan"})
            self.assertEqual(r.status_code, 200)
        finally:
            main._ALLOWED_HOSTS.discard("hub.lan")

    def test_oversized_body_is_refused(self):
        r = self.c.post("/signal", environ_base=LOCAL,
                        data=b"x" * (main._MAX_BODY + 1),
                        content_type="application/json")
        self.assertEqual(r.status_code, 413)

    def test_token_comparison_is_constant_time(self):
        import inspect
        src = inspect.getsource(main._check_request)
        self.assertIn("compare_digest", src)
        self.assertNotIn('supplied != _AUTH_TOKEN', src)

    def test_a_non_loopback_bind_without_a_token_is_refused(self):
        token, hosts = main._AUTH_TOKEN, set(main._ALLOWED_HOSTS)
        try:
            main._AUTH_TOKEN = ""
            main._ALLOWED_HOSTS.clear()
            with self.assertRaises(SystemExit):
                main._refuse_unsafe_bind("0.0.0.0")
            main._refuse_unsafe_bind("127.0.0.1")      # loopback is always fine
        finally:
            main._AUTH_TOKEN = token
            main._ALLOWED_HOSTS.clear()
            main._ALLOWED_HOSTS.update(hosts)

    def test_written_config_is_owner_only(self):
        import stat
        self.c.post("/accounts", environ_base=LOCAL,
                    json={"id": "perm_check", "login": "10000999", "platform": "MT5",
                          "risk_pct": 1.0})
        mode = stat.S_IMODE(os.stat(_cfg / "accounts.yaml").st_mode)
        self.assertEqual(mode & 0o077, 0, f"group/other can read: {oct(mode)}")
        self.c.delete("/accounts/perm_check", environ_base=LOCAL, json={"confirm": True})

    # ── dashboard password ──────────────────────────────────────────────────
    def _set_password(self, pw="a-long-test-password"):
        r = self.c.post("/auth/password", environ_base=LOCAL, json={"password": pw})
        self.assertEqual(r.status_code, 200, r.data)
        with self.c.session_transaction() as sess:
            sess.clear()                      # setting one signs you in; start clean

    def test_without_a_password_nothing_changes(self):
        self.assertEqual(self.c.get("/status", environ_base=LOCAL).status_code, 200)
        st = self.c.get("/auth/status", environ_base=LOCAL).get_json()
        self.assertFalse(st["password_set"])

    def test_a_password_locks_the_dashboard(self):
        self._set_password()
        self.assertEqual(self.c.get("/status", environ_base=LOCAL).status_code, 401)
        r = self.c.get("/", environ_base=LOCAL)
        self.assertEqual(r.status_code, 200)
        self.assertIn(b"Sign in", r.data)      # the login page, not the dashboard

    def test_signing_in_and_out(self):
        self._set_password()
        bad = self.c.post("/auth/login", environ_base=LOCAL, json={"password": "wrong-one-here"})
        self.assertEqual(bad.status_code, 401)
        self.assertEqual(self.c.get("/status", environ_base=LOCAL).status_code, 401)

        ok = self.c.post("/auth/login", environ_base=LOCAL,
                         json={"password": "a-long-test-password"})
        self.assertEqual(ok.status_code, 200)
        self.assertEqual(self.c.get("/status", environ_base=LOCAL).status_code, 200)

        self.c.post("/auth/logout", environ_base=LOCAL)
        self.assertEqual(self.c.get("/status", environ_base=LOCAL).status_code, 401)

    def test_the_eas_are_never_locked_out(self):
        """A dashboard password must not stop the copier from working."""
        self._set_password()
        self.assertEqual(
            self.c.post(f"/commands/{ACCT}/pending", environ_base=LOCAL,
                        json={"balance": 10000.0, "equity": 10000.0,
                              "login": CLONE_LOGIN}).status_code, 200)
        self.assertEqual(
            self.c.post("/signal", environ_base=LOCAL, json={
                "event_type": "CLOSE", "symbol": "EURUSD", "ticket_id": "9", 
                "event_id": eid(), "timestamp": "2026.09.22 12:00:00"}).status_code, 200)

    def test_changing_a_password_needs_the_old_one(self):
        self._set_password()
        r = self.c.post("/auth/password", environ_base=LOCAL,
                        json={"password": "another-long-password"})
        self.assertEqual(r.status_code, 403)
        r = self.c.post("/auth/password", environ_base=LOCAL,
                        json={"password": "another-long-password",
                              "current": "a-long-test-password"})
        self.assertEqual(r.status_code, 200)

    def test_short_passwords_are_refused(self):
        r = self.c.post("/auth/password", environ_base=LOCAL, json={"password": "short"})
        self.assertEqual(r.status_code, 400)

    def test_the_first_password_cannot_be_set_remotely(self):
        r = self.c.post("/auth/password", json={"password": "a-long-test-password"},
                        environ_base={"REMOTE_ADDR": "10.0.0.9"},
                        headers={"X-Hub-Token": os.environ["HUB_AUTH_TOKEN"]})
        self.assertEqual(r.status_code, 403)

    def test_the_hash_is_salted_and_never_the_password(self):
        stored = main._hash_password("a-long-test-password")
        self.assertTrue(stored.startswith("scrypt$"))
        self.assertNotIn("a-long-test-password", stored)
        self.assertNotEqual(stored, main._hash_password("a-long-test-password"))

    # ── audit trail ─────────────────────────────────────────────────────────
    def test_acts_that_matter_are_recorded(self):
        self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL,
                    json={"confirm_login": CLONE_LOGIN})
        self.c.post("/control/kill", environ_base=LOCAL, json={})
        self.c.post("/control/resume", environ_base=LOCAL, json={})
        actions = [e["action"] for e in database.get_audit(20)]
        for expected in ("ARMED for live copying", "kill switch on", "kill switch off"):
            self.assertIn(expected, actions)
        entry = database.get_audit(20)[0]
        self.assertTrue(entry["at"])
        self.assertEqual(entry["address"], "127.0.0.1")

    def test_the_audit_trail_is_readable_through_the_api(self):
        self.c.post("/control/kill", environ_base=LOCAL, json={})
        self.c.post("/control/resume", environ_base=LOCAL, json={})
        r = self.c.get("/audit?limit=5", environ_base=LOCAL)
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.get_json()["entries"])

    # ── rate limiting ───────────────────────────────────────────────────────
    def test_a_flood_is_cut_off(self):
        original = main._RATE_LIMIT
        main._RATE_LIMIT = 5
        main._rate.clear()               # setUp's check-in already used a slot
        try:
            codes = [self.c.get("/status", environ_base=LOCAL).status_code
                     for _ in range(8)]
            self.assertIn(429, codes)
            self.assertEqual(codes[:5], [200] * 5)
        finally:
            main._RATE_LIMIT = original
            main._rate.clear()

    # ── found by attacking it, kept so they cannot come back ────────────────
    def test_a_write_must_declare_json(self):
        """The defence that does not depend on the browser volunteering a header.

        A cross-origin form post or no-cors fetch cannot set this content type
        without a preflight the Hub never answers, so this is what actually
        stops a page you visit from arming an account. Found by sending the
        arm request as a form with no Origin: it used to succeed.
        """
        r = self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL,
                        data='{"confirm_login": "%s"}' % CLONE_LOGIN,
                        content_type="application/x-www-form-urlencoded")
        self.assertEqual(r.status_code, 415)
        self.assertFalse(database.armed_state(ACCT)["armed"])

        r = self.c.post(f"/accounts/{ACCT}/arm", environ_base=LOCAL, data="{}",
                        content_type="text/plain")
        self.assertEqual(r.status_code, 415)

    def test_the_sign_in_form_may_still_post_as_a_form(self):
        self._set_password()
        r = self.c.post("/auth/login", environ_base=LOCAL,
                        data={"password": "a-long-test-password"})
        self.assertIn(r.status_code, (200, 302))

    def test_human_endpoints_under_commands_are_not_ea_endpoints(self):
        """/commands/ was a prefix, which quietly exempted two human actions."""
        self._set_password()
        for path in ("/commands/ack-all", "/commands/7/ack"):
            r = self.c.post(path, environ_base=LOCAL, json={})
            self.assertEqual(r.status_code, 401, path)
        # and the EA's own routes are still open
        self.assertTrue(main._is_ea_path("/signal"))
        self.assertTrue(main._is_ea_path(f"/commands/{ACCT}/pending"))
        self.assertTrue(main._is_ea_path("/commands/42/result"))
        self.assertFalse(main._is_ea_path("/commands/ack-all"))
        self.assertFalse(main._is_ea_path("/commands/42/ack"))

    def test_ipv6_loopback_is_this_machine_too(self):
        """Host: [::1]:5001 was refused, which broke the Hub over IPv6."""
        for host in ("[::1]:5001", "[::1]", "127.0.0.1:5001", "localhost"):
            r = self.c.get("/auth/status", environ_base=LOCAL, headers={"Host": host})
            self.assertEqual(r.status_code, 200, host)
        r = self.c.get("/auth/status", environ_base=LOCAL,
                       headers={"Host": "127.0.0.1.evil.example"})
        self.assertEqual(r.status_code, 400)

    def test_guessing_the_password_is_throttled(self):
        self._set_password()
        codes = [self.c.post("/auth/login", environ_base=LOCAL,
                             json={"password": f"guess-{i}"}).status_code
                 for i in range(13)]
        self.assertEqual(codes[0], 401)
        self.assertIn(429, codes)
        # Even the right password waits: an attacker cannot outrun the lockout.
        r = self.c.post("/auth/login", environ_base=LOCAL,
                        json={"password": "a-long-test-password"})
        self.assertEqual(r.status_code, 429)
        main._auth_failures.clear()

    def test_a_token_in_the_url_only_opens_the_page(self):
        """A token in a query string ends up in history and referrers."""
        token = os.environ["HUB_AUTH_TOKEN"]
        remote = {"REMOTE_ADDR": "10.0.0.9"}
        self.assertEqual(
            self.c.get(f"/status?token={token}", environ_base=remote).status_code, 401)
        self.assertEqual(
            self.c.get("/status", environ_base=remote,
                       headers={"X-Hub-Token": token}).status_code, 200)
        self.assertEqual(
            self.c.get(f"/?token={token}", environ_base=remote).status_code, 200)

    def test_exported_csv_cannot_run_in_excel(self):
        """Symbols and tickets come from the broker, and this file is opened
        in Excel and shown to people."""
        self.assertEqual(main._csv_safe("=cmd|'/C calc'!A1"), "'=cmd|'/C calc'!A1")
        for hostile in ("@SUM(1+1)", "+1", "-2+3", "\t=1"):
            self.assertTrue(main._csv_safe(hostile).startswith("'"), hostile)
        self.assertEqual(main._csv_safe("EURUSD"), "EURUSD")
        self.assertEqual(main._csv_safe(1.5), 1.5)
        self.assertIsNone(main._csv_safe(None))

    def test_a_forged_session_cookie_is_rejected(self):
        self._set_password()
        r = self.c.get("/status", environ_base=LOCAL,
                       headers={"Cookie": "tr_session=eyJzaWduZWRfaW4iOnRydWV9"})
        self.assertEqual(r.status_code, 401)

    def test_a_close_without_a_ticket_is_still_recorded(self):
        """Found by a hundred-trade load run: no trade was ever recorded.

        The Executor reported every close with an empty clone_ticket, and the
        whole bookkeeping block was gated on that field being set. The result
        was an empty trade history and clone positions that stayed OPEN for
        ever, which also fed the drift report and the concurrent-risk cap.
        """
        self.checkin()
        self.open_main(pos="6100")
        for cmd in self.checkin():
            self.report(cmd["id"], ticket="770", volume=1.0)
        self.assertEqual(len(database.get_open_clone_positions(ACCT)), 1)

        self.signal(event_type="CLOSE", symbol="EURUSD", ticket_id="6100",
                    position_id="6100", close_price=1.0935)
        for cmd in self.checkin():
            # exactly what DoClose does when the broker already took it out
            self.c.post(f"/commands/{cmd['id']}/result", environ_base=LOCAL, json={
                "status": "SUCCESS", "clone_ticket": "", "account_id": ACCT,
                "volume": 0.0, "profit": 120.0, "swap": -1.0, "commission": -2.0,
                "close_price": 1.0935, "message": "Already closed"})

        self.assertEqual(database.get_open_clone_positions(ACCT), [],
                         "the copy must not stay open")
        trades = database.get_trades(ACCT, "all")
        self.assertEqual(len(trades), 1, "the trade must reach the record")
        self.assertAlmostEqual(trades[0]["net"], 117.0, places=2)

    def test_the_suite_never_writes_the_real_env_file(self):
        """Found on a live machine: running these tests rewrote the user's
        .env, replacing the real main account login with the placeholder
        below, setting a dashboard password nobody knew, and changing the
        port. ENV_FILE must point somewhere disposable before `hub` loads."""
        self.assertNotEqual(config._env_path().resolve(), (ROOT / ".env").resolve())
        self.assertTrue(str(config._env_path()).startswith(_tmp))
        self.c.patch("/settings", environ_base=LOCAL, json={"NEWS_WINDOW_MINUTES": "6"})
        self.assertIn("NEWS_WINDOW_MINUTES", config._env_path().read_text())
        os.environ.pop("NEWS_WINDOW_MINUTES", None)

    def test_a_trailing_slash_does_not_lock_the_eas_out(self):
        """Cost an hour on a live machine: InpHubURL ended in /signal/ , the
        path missed the EA exemption, the dashboard password answered 401, and
        the Watcher retried until it gave up and declared the clones out of
        sync. The two spellings are the same endpoint."""
        for path in ("/signal/", "/commands/%s/pending/" % ACCT, "/commands/1/result/"):
            self.assertTrue(main._is_ea_path(path), path)
        self._set_password()
        r = self.c.post(f"/commands/{ACCT}/pending/", environ_base=LOCAL,
                        json={"balance": 10000.0, "equity": 10000.0, "login": CLONE_LOGIN})
        self.assertEqual(r.status_code, 200, "must reach the handler, not just pass auth")
        r = self.c.post("/signal/", environ_base=LOCAL, json={
            "event_type": "CLOSE", "symbol": "EURUSD", "ticket_id": "1",
            "event_id": eid(), "timestamp": "2026.12.29 10:00:00"})
        self.assertEqual(r.status_code, 200)
        # and it still does not let a human endpoint through
        self.assertEqual(self.c.post("/commands/ack-all/", environ_base=LOCAL,
                                     json={}).status_code, 401)

    def test_dashboard_served(self):
        r = self.c.get("/", environ_base=LOCAL)
        self.assertEqual(r.status_code, 200)
        self.assertIn(b"Copy mode", r.data)
        self.assertIn(b"Performance", r.data)   # profile drawer
        self.assertIn(b"Arm for today", r.data)  # live-account guard


if __name__ == "__main__":
    unittest.main(verbosity=2)
